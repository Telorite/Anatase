//! Actual receipt-aware plain-text storage transaction. The current caller
//! is the independently admitted initial synthetic owner, using genuine
//! Telorite response observations. No generic inbox, production startup,
//! request permission or wire ACK comes from this storage interface.
use super::*;

/// Private retained response facts. The actual adapter derives them from the
/// validated observed response and the independently expected request cursor,
/// never numerical IDs or current inbox rows. A later multi-update owner must
/// retain the request-time cursor separately from its advancing current one.
struct OrderedPlainTextObservation<'a> {
    request_identity: &'a CursorIdentity,
    request_offset: i64,
    request_serial: i64,
    request_checkpoint: [u8; 32],
    ordered_ids: &'a [UpdateId],
    ordinal: usize,
    update: &'a Update,
    received_at: i64,
}

#[derive(Debug, PartialEq, Eq)]
enum Position {
    Fresh,
    EquivalentReplay,
}
#[cfg(unix)]
fn require_initial_observation_descriptor(
    request: teloxide::update_listeners::DurablePollRequest,
    ordinal: usize,
    count: usize,
) -> Result<()> {
    ensure!(
        request.offset == 0
            && !request.final_ack
            && request.timeout == Some(0)
            && ordinal == 0
            && count == 1,
        "actual initial mock observation descriptor mismatch"
    );
    Ok(())
}

impl<'a> OrderedPlainTextObservation<'a> {
    /// A genuine Telorite response object is privately constructed by its
    /// polling stream, not by this storage caller. Current genesis lane is
    /// intentionally one response/one ordinal. The caller has separately
    /// checked this exact descriptor against the request permit ledger.
    #[cfg(unix)]
    fn initial(
        expected: &ExpectedCursor<'a>,
        observation: &'a teloxide::update_listeners::DurablePollObservation,
        received_at: i64,
    ) -> Result<Self> {
        let request = observation.request();
        require_initial_observation_descriptor(
            request,
            observation.ordinal(),
            observation.ordered_update_ids().len(),
        )?;
        Ok(Self {
            request_identity: expected.identity,
            request_offset: request.offset,
            request_serial: 0,
            request_checkpoint: expected.checkpoint_sha256,
            ordered_ids: observation.ordered_update_ids(),
            ordinal: observation.ordinal(),
            update: observation.update(),
            received_at,
        })
    }

    /// One genuine singleton response from the exact pre-request v4
    /// checkpoint. No numeric ordering or reconstructed batch authority.
    #[cfg(unix)]
    fn retained_singleton(
        expected: &ExpectedCursor<'a>,
        request_offset: i64,
        request_serial: i64,
        observation: &'a teloxide::update_listeners::DurablePollObservation,
        received_at: i64,
    ) -> Result<Self> {
        let request = observation.request();
        ensure!(
            request.offset == request_offset
                && !request.final_ack
                && request.timeout == Some(0)
                && observation.ordinal() == 0
                && observation.ordered_update_ids().len() == 1,
            "actual retained synthetic singleton descriptor mismatch"
        );
        Ok(Self {
            request_identity: expected.identity,
            request_offset,
            request_serial,
            request_checkpoint: expected.checkpoint_sha256,
            ordered_ids: observation.ordered_update_ids(),
            ordinal: observation.ordinal(),
            update: observation.update(),
            received_at,
        })
    }

    fn current_position(
        &self,
        current: &CursorState,
        expected: &ExpectedCursor<'_>,
        now: i64,
    ) -> Result<Position> {
        current.require_current(expected, now)?;
        ensure!(
            self.request_identity == expected.identity
                && (0..=MAX_OFFSET).contains(&self.request_offset)
                && self.request_serial >= 0
                && (1..=100).contains(&self.ordered_ids.len())
                && self.ordered_ids.windows(2).all(|w| w[0].0 < w[1].0)
                && self
                    .ordered_ids
                    .first()
                    .is_some_and(|id| i64::from(id.0) >= self.request_offset)
                && self.ordered_ids.get(self.ordinal) == Some(&self.update.id)
                && self.received_at >= expected.not_before
                && self.received_at <= now
                && now
                    .checked_sub(self.received_at)
                    .is_some_and(|age| age < MAX_POSITIVE_AGE_SECS),
            "actual retained plain text response/order mismatch"
        );
        let prior_offset = if self.ordinal == 0 {
            self.request_offset
        } else {
            self.ordered_ids[self.ordinal - 1].as_offset()
        };
        let prior_serial = self
            .request_serial
            .checked_add(i64::try_from(self.ordinal)?)
            .context("retained response serial overflow")?;
        if current.next_offset == prior_offset && current.serial == prior_serial {
            if self.ordinal == 0 {
                ensure!(
                    self.request_checkpoint == current.digest()?,
                    "actual first retained request checkpoint mismatch"
                );
            }
            ensure!(
                current.observed_at.is_none_or(|t| self.received_at >= t),
                "actual retained observation regressed"
            );
            return Ok(Position::Fresh);
        }
        // Only re-observe the immediately latest committed ordinal, using
        // the independently pinned current checkpoint and exact marked row.
        if current.next_offset == self.update.id.as_offset()
            && current.serial
                == prior_serial
                    .checked_add(1)
                    .context("retained replay serial overflow")?
            && current.observed_at == Some(self.received_at)
        {
            return Ok(Position::EquivalentReplay);
        }
        anyhow::bail!("actual retained response prior cursor/ordinal differs")
    }
}

/// Storage effect only, not ACK or permission to execute a handler.
#[derive(Debug)]
struct StoredPlainText {
    preadmission: Preadmission,
    cursor_advance: Option<CursorAdvance>,
}

/// Caller owns one actual receipt-aware same-owner immediate transaction,
/// current verified immutable actual schema/guards/profile, delivery gate,
/// and independent retained response order. Roll back on any Err. No commits
/// or supplied/fabricated Preadmission; affected-row counts are the sole
/// source of InsertedPending. For this initial mock lane one outstanding
/// pending receipt is allowed until real terminal processing is qualified.
#[cfg(test)]
async fn preadmit_plain_text_on(
    tx: &Transaction<'_>,
    expected: &ExpectedCursor<'_>,
    now: i64,
    observation: &OrderedPlainTextObservation<'_>,
) -> Result<StoredPlainText> {
    preadmit_plain_text_inner(tx, expected, now, observation, true).await
}
async fn preadmit_plain_text_inner(
    tx: &Transaction<'_>,
    expected: &ExpectedCursor<'_>,
    now: i64,
    observation: &OrderedPlainTextObservation<'_>,
    publish_cursor: bool,
) -> Result<StoredPlainText> {
    let current = read_on(tx).await?;
    let position = observation.current_position(&current, expected, now)?;
    let update = observation.update;
    let UpdateKind::Message(msg) = &update.kind else {
        anyhow::bail!("actual plain text requires message")
    };
    ensure!(
        msg.chat.id.0 == current.identity.chat
            && !msg.chat.is_private()
            && msg.text().is_some_and(|text| !text.trim().is_empty()),
        "actual plain text scope/substance mismatch"
    );
    // Exact existing standalone human first-text predicate; URL effects,
    // commands, replies, media, forwards, edits remain unqualified here.
    crate::db::telegram::TursoArchiveRepository::require_first_text_shape(msg, false)?;
    let (canonical, payload) = crate::db::inbox::canonical_inbox_update(update)?;
    let bot = current.identity.bot;
    let id = i64::from(update.id.0);
    // Composite key lookup FIRST: the actual guard rejects any existing-key
    // INSERT even if an old generic ON CONFLICT would have made it a no-op.
    let mut inbox=tx.query("SELECT kind,payload,status,attempts FROM telegram_update_inbox WHERE bot_id=? AND update_id=?",(bot,id)).await?;
    let existing = if let Some(row) = inbox.next().await? {
        let saved = serde_json::from_str::<serde_json::Value>(&row.get::<String>(1)?)?;
        ensure!(
            row.get::<String>(0)? == "message" && saved == canonical,
            "actual plain text conflicting canonical inbox payload"
        );
        let status = row.get::<String>(2)?;
        let attempts = row.get::<i64>(3)?;
        ensure!(
            inbox.next().await?.is_none(),
            "actual plain text duplicate inbox identity"
        );
        Some((status, attempts))
    } else {
        None
    };
    drop(inbox);
    let mut receipt = tx
        .query(
            "SELECT phase FROM telegram_ingress_receipt WHERE bot_id=? AND update_id=?",
            (bot, id),
        )
        .await?;
    let marker = if let Some(row) = receipt.next().await? {
        let phase = row.get::<String>(0)?;
        ensure!(
            receipt.next().await?.is_none(),
            "actual plain text duplicate receipt identity"
        );
        Some(phase)
    } else {
        None
    };
    drop(receipt);
    if existing.is_some() || marker.is_some() {
        let (status, attempts) = existing.context("actual plain text orphan receipt")?;
        let phase = marker.context("actual plain text unmarked legacy row is not adopted")?;
        ensure!(
            position == Position::EquivalentReplay,
            "actual plain text existing receipt ahead of retained checkpoint"
        );
        let outcome = match (status.as_str(), attempts, phase.as_str()) {
            ("pending", 0, "admitted") => Preadmission::ExistingPending,
            ("done", n, "applied") if n >= 0 => Preadmission::ExistingTerminal,
            _ => anyhow::bail!("actual plain text unresolved/unsupported receipt phase"),
        };
        ensure!(
            compare_preadmitted_on(
                tx,
                expected,
                now,
                observation.received_at,
                update,
                "message",
                outcome
            )
            .await?
            .is_none(),
            "actual plain text replay cannot advance cursor"
        );
        return Ok(StoredPlainText {
            preadmission: outcome,
            cursor_advance: None,
        });
    }
    ensure!(
        position == Position::Fresh,
        "actual plain text retained replay receipt missing"
    );
    // Initial mock lane only: no distinct pending logical identity until
    // terminal path exists, no full-history scan or synthetic legacy.max.
    let mut pending=tx.query("SELECT 1 FROM telegram_update_inbox INDEXED BY telegram_update_inbox_pending_idx WHERE bot_id=? AND status='pending' LIMIT 1",(bot,)).await?;
    ensure!(
        pending.next().await?.is_none(),
        "actual initial plain text requires prior pending resolution"
    );
    drop(pending);
    crate::db::telegram::TursoArchiveRepository::require_first_text_absent_on(
        tx,
        current.identity.chat,
        msg.id.0,
    )
    .await?;
    let received = crate::db::turso_time::canonical_pg_timestamp(
        chrono::DateTime::from_timestamp(observation.received_at, 0)
            .context("invalid actual receive time")?,
    )?;
    let admitted = crate::db::turso_time::canonical_pg_timestamp(
        chrono::DateTime::from_timestamp(now, 0).context("invalid actual admission time")?,
    )?;
    ensure!(tx.execute("INSERT INTO telegram_update_inbox(bot_id,update_id,kind,payload,received_at,status,attempts) VALUES(?,?,'message',?,?,'pending',0)",(bot,id,payload,received)).await?==1,"actual plain text inbox insertion lost");
    ensure!(tx.execute("INSERT INTO telegram_ingress_receipt(bot_id,update_id,profile_digest,route,mode,scope_chat,inbox_bot,inbox_update,first_claimed,claim_serial,claim_open,phase,admitted_at) VALUES(?,?,?,'message','inbox',?,?,?,0,0,0,'admitted',?)",(bot,id,current.identity.profile_digest.to_vec(),current.identity.chat,bot,id,admitted)).await?==1,"actual plain text marker insertion lost");
    // This outcome is justified only by both affected-row counts above,
    // in the same held immediate transaction. No later reconstruction.
    let outcome = Preadmission::InsertedPending;
    let advance = compare_preadmitted_on(
        tx,
        expected,
        now,
        observation.received_at,
        update,
        "message",
        outcome,
    )
    .await?
    .context("fresh actual text must propose cursor advance")?;
    ensure!(
        advance.old_checkpoint_sha256 == expected.checkpoint_sha256
            && advance.old_offset == current.next_offset
            && advance.old_serial == current.serial,
        "actual plain text cursor proposal predecessor mismatch"
    );
    if publish_cursor {
        apply_cursor_on(tx, &current, &advance).await?;
    }
    Ok(StoredPlainText {
        preadmission: outcome,
        cursor_advance: Some(advance),
    })
}

async fn apply_cursor_on(
    tx: &Transaction<'_>,
    current: &CursorState,
    advance: &CursorAdvance,
) -> Result<()> {
    ensure!(
        read_on(tx).await? == *current && current.digest()? == advance.old_checkpoint_sha256,
        "actual cursor predecessor changed before CAS"
    );
    let identity = &current.identity;
    ensure!(tx.execute("UPDATE telegram_ingress_owner SET cursor_next_offset=?,cursor_serial=?,cursor_observed_at=? WHERE bot_id=? AND scope_chat=? AND generation=? AND profile_digest=? AND source_binding_digest=? AND cursor_domain=? AND cursor_epoch=? AND cursor_freeze=? AND cursor_next_offset=? AND cursor_serial=? AND cursor_observed_at IS ?",turso::params![advance.next_offset,advance.next_serial,advance.observed_at,identity.bot,identity.chat,identity.generation,identity.profile_digest.to_vec(),identity.source_binding_digest.to_vec(),identity.domain.to_vec(),identity.epoch.as_str(),identity.freeze.to_vec(),advance.old_offset,advance.old_serial,current.observed_at]).await?==1,"actual plain text cursor CAS lost");
    let next = read_on(tx).await?;
    ensure!(
        next.identity == current.identity
            && next.next_offset == advance.next_offset
            && next.serial == advance.next_serial
            && next.observed_at == Some(advance.observed_at)
            && next.digest()? == advance.next_checkpoint_sha256,
        "actual plain text cursor CAS readback mismatch"
    );
    Ok(())
}

/// Readback facts produced under the actual held transaction. They are
/// deliberately not a committed receipt and cannot escape to the owner.
#[cfg(unix)]
enum RetainedProofOwner {
    MockV3(std::sync::Weak<crate::db::MockRuntimeAdmission>),
    SyntheticV4(std::sync::Weak<crate::db::ActualSyntheticRuntimeOwner>),
}
#[cfg(unix)]
struct PlainTextProof {
    retained_owner: RetainedProofOwner,
    index_receipt_sha256: String,
    identity: CursorIdentity,
    predecessor_control_sha256: String,
    previous_revision: crate::features::search_turso::native_revision::RevisionToken,
    previous_personal_epoch: i64,
    terminal_digest_sha256: [u8; 32],
    advance: CursorAdvance,
    source: crate::db::ActualFull66RevisionSource,
    update: Update,
    completed: String,
    revision: crate::features::search_turso::native_revision::RevisionToken,
    personal_epoch: i64,
    personal_effect: crate::db::personal_words::ActualMockPersonalEffect,
}
/// Opaque proof of conclusive same-held-transaction commit; no request
/// permit and no retained admission/DB capability. The only constructor is
/// the successful commit below; precommit readback cannot produce this type.
#[cfg(unix)]
pub(in crate::db::native_import_origin) struct CommittedPlainText(PlainTextProof);
#[cfg(unix)]
impl CommittedPlainText {
    pub(in crate::db::native_import_origin) fn cursor_advance(&self) -> &CursorAdvance {
        &self.0.advance
    }
    /// Same live retained owner field, not reopened DB path or clone.
    /// Weak avoids a cycle because the admission retains this proof.
    pub(in crate::db::native_import_origin) fn same_retained_db(
        &self,
        db: &turso::Database,
    ) -> bool {
        match &self.0.retained_owner {
            RetainedProofOwner::MockV3(owner) => owner
                .upgrade()
                .is_some_and(|owner| std::ptr::eq(owner.db(), db)),
            RetainedProofOwner::SyntheticV4(owner) => owner
                .upgrade()
                .is_some_and(|owner| std::ptr::eq(owner.db(), db)),
        }
    }
    pub(in crate::db::native_import_origin) fn require_retained_index(
        &self,
        path: &std::path::Path,
    ) -> Result<()> {
        match &self.0.retained_owner {
            RetainedProofOwner::MockV3(owner) => owner
                .upgrade()
                .context("actual committed owner no longer retained")?
                .require_retained_index(path),
            RetainedProofOwner::SyntheticV4(owner) => owner
                .upgrade()
                .context("actual committed owner no longer retained")?
                .require_retained_index(path),
        }
    }
    pub(in crate::db::native_import_origin) fn owner_receipt_sha256(&self) -> &str {
        &self.0.source.owner_receipt_sha256
    }
    pub(in crate::db::native_import_origin) fn index_receipt_sha256(&self) -> &str {
        &self.0.index_receipt_sha256
    }
    pub(in crate::db::native_import_origin) fn identity(&self) -> &CursorIdentity {
        &self.0.identity
    }
    pub(in crate::db::native_import_origin) fn predecessor_control_sha256(&self) -> &str {
        &self.0.predecessor_control_sha256
    }
    pub(in crate::db::native_import_origin) fn previous_revision(
        &self,
    ) -> &crate::features::search_turso::native_revision::RevisionToken {
        &self.0.previous_revision
    }
    pub(in crate::db::native_import_origin) fn revision(
        &self,
    ) -> &crate::features::search_turso::native_revision::RevisionToken {
        &self.0.revision
    }
    pub(in crate::db::native_import_origin) fn previous_personal_epoch(&self) -> i64 {
        self.0.previous_personal_epoch
    }
    pub(in crate::db::native_import_origin) fn personal_epoch(&self) -> i64 {
        self.0.personal_epoch
    }
    pub(in crate::db::native_import_origin) fn update_id(&self) -> u32 {
        self.0.update.id.0
    }
    pub(in crate::db::native_import_origin) fn matches_update(
        &self,
        update: &Update,
    ) -> Result<bool> {
        Ok(serde_json::to_value(&self.0.update)? == serde_json::to_value(update)?)
    }
    pub(in crate::db::native_import_origin) fn terminal_digest_sha256(&self) -> [u8; 32] {
        self.0.terminal_digest_sha256
    }
    pub(in crate::db::native_import_origin) fn effect_receipt_summary(
        &self,
    ) -> Result<serde_json::Value> {
        self.0.effect_receipt_summary()
    }
    pub(in crate::db::native_import_origin) async fn verify_committed_on(
        &self,
        conn: &turso::Connection,
    ) -> Result<()> {
        self.0.verify_on(conn).await
    }
}
#[cfg(unix)]
impl PlainTextProof {
    fn effect_receipt_summary(&self) -> Result<serde_json::Value> {
        Ok(serde_json::json!({
            "old_cursor_sha256":self.advance.old_checkpoint_sha256.iter().map(|b|format!("{b:02x}")).collect::<String>(),
            "old_offset":self.advance.old_offset,
            "old_serial":self.advance.old_serial,
            "next_cursor_sha256":self.advance.next_checkpoint_sha256.iter().map(|b|format!("{b:02x}")).collect::<String>(),
            "next_offset":self.advance.next_offset,
            "next_serial":self.advance.next_serial,
            "observed_at":self.advance.observed_at,
            "completion_timestamp_sha256":super::super::sha(self.completed.as_bytes()),
            "revision":self.revision,
            "personal_epoch":self.personal_epoch
        }))
    }
    async fn verify_on(&self, conn: &turso::Connection) -> Result<()> {
        verify_immutable_genesis_owner_on(conn, &self.source.owner).await?;
        let current = read_on(conn).await?;
        ensure!(
            current.identity == self.identity
                && current.digest()? == self.advance.next_checkpoint_sha256,
            "actual committed cursor differs"
        );
        verify_terminal_on(conn, &current.identity, &self.update, &self.completed).await?;
        ensure!(
            terminal_digest_sha256(&current.identity, &self.update, &self.completed)?
                == self.terminal_digest_sha256,
            "actual terminal digest differs"
        );
        crate::db::telegram::TursoArchiveRepository::verify_actual_mock_first_text_on(
            conn,
            &self.update,
        )
        .await?;
        self.personal_effect.verify_on(conn).await?;
        self.source.verify_cold_schema_on(conn).await?;
        ensure!(
            crate::db::personal_words::require_actual_shared_personal_epoch(
                conn,
                current.identity.chat,
                &self.source.personal_binding
            )
            .await?
                == self.personal_epoch,
            "actual committed personal epoch differs"
        );
        crate::features::search_turso::native_revision::verify_actual_mock_committed_revision_on(
            conn,
            &self.revision,
        )
        .await?;
        Ok(())
    }
}

/// Digest of the exact scoped canonical payload and terminal state already
/// checked by verify_terminal_on, not an independently supplied receipt.
/// The tuple has fixed order and binds the whole owner identity (including
/// source/profile/epoch), claim state, completion and inbox terminal state.
fn terminal_digest_sha256(
    id: &CursorIdentity,
    update: &Update,
    completed: &str,
) -> Result<[u8; 32]> {
    let (_, payload) = crate::db::inbox::canonical_inbox_update(update)?;
    let mut hash = Sha256::new();
    hash.update(b"anatase-actual-terminal-plain-text-v1");
    hash.update(serde_json::to_vec(&(
        id,
        update.id.0,
        payload,
        completed,
        (
            "message",
            "inbox",
            "applied",
            1_i64,
            id.generation,
            1_i64,
            0_i64,
        ),
        ("message", "done", 0_i64, Option::<String>::None),
    ))?);
    Ok(hash.finalize().into())
}

async fn verify_terminal_on(
    conn: &turso::Connection,
    id: &CursorIdentity,
    update: &Update,
    completed: &str,
) -> Result<()> {
    let mut rows=conn.query("SELECT r.profile_digest,r.scope_chat,r.route,r.mode,r.phase,r.first_claimed,r.claim_generation,r.claim_serial,r.claim_open,r.completed_at,i.kind,i.payload,i.status,i.attempts,i.processed_at,i.last_error FROM telegram_ingress_receipt r JOIN telegram_update_inbox i ON i.bot_id=r.inbox_bot AND i.update_id=r.inbox_update WHERE r.bot_id=? AND r.update_id=? AND r.inbox_bot=r.bot_id AND r.inbox_update=r.update_id", (id.bot,i64::from(update.id.0))).await?;
    let row = rows
        .next()
        .await?
        .context("actual terminal receipt missing")?;
    ensure!(
        blob32(row.get_value(0)?)? == id.profile_digest
            && row.get::<i64>(1)? == id.chat
            && row.get::<String>(2)? == "message"
            && row.get::<String>(3)? == "inbox"
            && row.get::<String>(4)? == "applied"
            && row.get::<i64>(5)? == 1
            && row.get::<i64>(6)? == id.generation
            && row.get::<i64>(7)? == 1
            && row.get::<i64>(8)? == 0
            && row.get::<String>(9)? == completed
            && row.get::<String>(10)? == "message"
            && serde_json::from_str::<serde_json::Value>(&row.get::<String>(11)?)?
                == serde_json::to_value(update)?
            && row.get::<String>(12)? == "done"
            && row.get::<i64>(13)? == 0
            && row.get::<String>(14)? == completed
            && matches!(row.get_value(15)?, Value::Null)
            && rows.next().await?.is_none(),
        "actual terminal receipt differs"
    );
    Ok(())
}

/// The actual receipt inbox binds the existing retained owner and its real
/// archive/personal/revision repositories. It deliberately is not an
/// InboxStore::Turso and exposes no generic record/done/failure/replay/prune
/// API. A future runtime state can bind this receipt path only after a real
/// repeated owner checkpoint contract is independently qualified.
#[cfg(unix)]
enum ActualReceiptOwner {
    MockV3(std::sync::Arc<crate::db::MockRuntimeAdmission>),
    SyntheticV4(std::sync::Arc<crate::db::ActualSyntheticRuntimeOwner>),
}
#[cfg(unix)]
impl ActualReceiptOwner {
    fn db(&self) -> &turso::Database {
        match self {
            Self::MockV3(owner) => owner.db(),
            Self::SyntheticV4(owner) => owner.db(),
        }
    }
    fn weak(&self) -> RetainedProofOwner {
        match self {
            Self::MockV3(owner) => RetainedProofOwner::MockV3(std::sync::Arc::downgrade(owner)),
            Self::SyntheticV4(owner) => {
                RetainedProofOwner::SyntheticV4(std::sync::Arc::downgrade(owner))
            }
        }
    }
    fn index_receipt_sha256(&self) -> &str {
        match self {
            Self::MockV3(owner) => owner.index_receipt_sha256(),
            Self::SyntheticV4(owner) => owner.index_receipt_sha256(),
        }
    }
    fn revalidate_for_commit(&self) -> Result<()> {
        match self {
            Self::MockV3(owner) => owner.revalidate(),
            Self::SyntheticV4(owner) => owner.require_observed_transition(),
        }
    }
}
#[cfg(unix)]
struct ActualReceiptInbox {
    owner: ActualReceiptOwner,
    source: crate::db::ActualFull66RevisionSource,
    personal: crate::db::personal_words::Activation,
    revision: std::sync::Arc<crate::features::search_turso::native_revision::RevisionGate>,
}

/// The preceding cursor and personal epoch are independent owner facts, not
/// regenerated from the observed database. Only the initial controller
/// currently supplies these. Later sequential owners need an externally
/// retained current checkpoint and writer gate, not a local reset.
#[cfg(unix)]
struct PlainTextPredecessor<'a> {
    cursor: ExpectedCursor<'a>,
    control_sha256: &'a str,
    personal_epoch: i64,
    expected_revision: Option<&'a crate::features::search_turso::native_revision::RevisionToken>,
}

#[cfg(unix)]
impl ActualReceiptInbox {
    async fn open_initial(
        admission: std::sync::Arc<crate::db::MockRuntimeAdmission>,
    ) -> Result<Self> {
        use super::super::MockPlainStage as Stage;
        use crate::features::search_turso::native_revision::RevisionGate;
        let source = admission.revision_source().context(Stage::Activation)?;
        let personal = crate::db::personal_words::Activation::from_actual_mock(admission.clone())
            .await
            .context(Stage::Activation)?;
        let revision = std::sync::Arc::new(
            RevisionGate::open_actual_mock_owner(admission.clone())
                .await
                .context(Stage::Revision)?,
        );
        Ok(Self {
            owner: ActualReceiptOwner::MockV3(admission),
            source,
            personal,
            revision,
        })
    }

    async fn open_v4(
        admission: std::sync::Arc<crate::db::ActualSyntheticRuntimeOwner>,
    ) -> Result<Self> {
        use super::super::MockPlainStage as Stage;
        use crate::features::search_turso::native_revision::RevisionGate;
        let source = admission.revision_source().context(Stage::Activation)?;
        let personal = crate::db::personal_words::Activation::from_actual_v4(admission.clone())
            .await
            .context(Stage::Activation)?;
        let revision = std::sync::Arc::new(
            RevisionGate::open_actual_v4_owner(admission.clone())
                .await
                .context(Stage::Revision)?,
        );
        Ok(Self {
            owner: ActualReceiptOwner::SyntheticV4(admission),
            source,
            personal,
            revision,
        })
    }

    async fn commit_initial_observation(
        &self,
        config: &crate::config::Config,
        observed: &teloxide::update_listeners::DurablePollObservation,
        received_at: i64,
        now: i64,
    ) -> Result<()> {
        use super::super::MockPlainStage as Stage;
        // Independent, one-use retained owner still controls the entire
        // write lifetime. Unknown/failed commit poisons via guard drop.
        let ActualReceiptOwner::MockV3(admission) = &self.owner else {
            anyhow::bail!("actual initial observation requires v3 mock owner")
        };
        let guard = admission
            .begin_plain_text_effect()
            .await
            .context(Stage::HeldReceipt)?;
        let predecessor = PlainTextPredecessor {
            cursor: guard.expected_cursor(),
            control_sha256: admission.control_state_sha256(),
            personal_epoch: 0,
            expected_revision: None,
        };
        let observation =
            OrderedPlainTextObservation::initial(&predecessor.cursor, observed, received_at)
                .context(Stage::Observation)?;
        let committed = self
            .write_held(&predecessor, &observation, config, now)
            .await?;
        guard
            .finish_committed_plain_text(committed)
            .await
            .context(Stage::Readback)
    }

    /// Shared actual repository effect transaction: admit/claim, real archive,
    /// terminalize, and CAS cursor LAST. Only this method commits and constructs
    /// CommittedPlainText. A postcommit owner must separately qualify that
    /// proof before a request permit; this method cannot ACK or serve.
    async fn write_held(
        &self,
        predecessor: &PlainTextPredecessor<'_>,
        observation: &OrderedPlainTextObservation<'_>,
        config: &crate::config::Config,
        now: i64,
    ) -> Result<CommittedPlainText> {
        use super::super::MockPlainStage as Stage;
        let update = observation.update;
        // Refuse the wrong operation phase before any receipt/inbox write,
        // not only at the final commit boundary.
        self.owner
            .revalidate_for_commit()
            .context(Stage::HeldReceipt)?;
        let mut conn = self.owner.db().connect().context(Stage::HeldReceipt)?;
        crate::db::telegram::enable_archive_fk(&conn)
            .await
            .context(Stage::HeldReceipt)?;
        let tx = conn
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
            .await
            .context(Stage::HeldReceipt)?;
        let proof = async {
        let prior = read_on(&tx).await.context(Stage::HeldReceipt)?;
        prior.require_current(&predecessor.cursor, now).context(Stage::HeldReceipt)?;
        let previous_revision = match &self.owner {
            ActualReceiptOwner::MockV3(_) => self.revision.require_actual_mock_initial_revision_on(&tx).await,
            ActualReceiptOwner::SyntheticV4(_) => self.revision.require_actual_v4_revision_on(&tx).await,
        }.context(Stage::HeldReceipt)?;
        ensure!(predecessor.expected_revision.is_none_or(|expected| expected == &previous_revision),
            "actual retained predecessor revision differs");
        let personal_before = crate::db::personal_words::require_actual_shared_personal_epoch(&tx, prior.identity.chat, &self.source.personal_binding).await.context(Stage::HeldReceipt)?;
        ensure!(personal_before == predecessor.personal_epoch, "actual plain text independently expected personal epoch differs");
        let stored = preadmit_plain_text_inner(&tx, &predecessor.cursor, now, observation, false).await.context(Stage::HeldReceipt)?;
        ensure!(stored.preadmission == Preadmission::InsertedPending, "mock effect requires genuine same-tx new pending receipt");
        let advance = stored.cursor_advance.context("mock effect missing proposed cursor")?;
        let id = i64::from(update.id.0);
        let bot = prior.identity.bot;
        ensure!(tx.execute("UPDATE telegram_ingress_receipt SET first_claimed=1,claim_generation=?,claim_serial=1,claim_open=1,phase='claimed' WHERE bot_id=? AND update_id=? AND phase='admitted' AND claim_serial=0", (prior.identity.generation,bot,id)).await? == 1, "actual mock initial claim CAS lost");
        let personal_effect = match &self.owner {
            ActualReceiptOwner::MockV3(admission) =>
                crate::db::telegram::TursoArchiveRepository::apply_actual_mock_first_text_on(admission.clone(), self.personal.clone(), self.revision.clone(), &tx, update, config).await,
            ActualReceiptOwner::SyntheticV4(admission) =>
                crate::db::telegram::TursoArchiveRepository::apply_actual_v4_first_text_on(admission.clone(), self.personal.clone(), self.revision.clone(), &tx, update, config).await,
        }.context(Stage::HeldArchive)?;
        let completed = crate::db::turso_time::canonical_pg_timestamp(chrono::DateTime::from_timestamp(now,0).context("invalid mock completion timestamp")?)?;
        ensure!(tx.execute("UPDATE telegram_update_inbox SET status='done',processed_at=?,last_error=NULL WHERE bot_id=? AND update_id=? AND status='pending' AND attempts=0", (completed.as_str(),bot,id)).await? == 1, "actual mock inbox terminal CAS lost");
        ensure!(tx.execute("UPDATE telegram_ingress_receipt SET claim_open=0,phase='applied',completed_at=? WHERE bot_id=? AND update_id=? AND phase='claimed' AND claim_generation=? AND claim_serial=1 AND claim_open=1", (completed.as_str(),bot,id,prior.identity.generation)).await? == 1, "actual mock terminal receipt CAS lost");
        verify_terminal_on(&tx, &prior.identity, update, &completed).await.context(Stage::HeldClosure)?;
        let token = match &self.owner {
            ActualReceiptOwner::MockV3(_) => self.revision.actual_mock_effect_revision_on(&tx).await,
            ActualReceiptOwner::SyntheticV4(_) => self.revision.actual_v4_effect_revision_on(&tx).await,
        }.context(Stage::HeldClosure)?;
        let personal_epoch = crate::db::personal_words::require_actual_shared_personal_epoch(&tx, prior.identity.chat, &self.source.personal_binding).await.context(Stage::HeldClosure)?;
        ensure!(personal_epoch == predecessor.personal_epoch.checked_add(1).context("actual personal epoch overflow")?, "actual archive must advance independently expected shared epoch exactly once");
        apply_cursor_on(&tx, &prior, &advance).await.context(Stage::HeldClosure)?;
        ensure!(token.advances_exact_epoch(&previous_revision), "actual revision lineage did not strictly advance");
        let terminal_digest_sha256 = terminal_digest_sha256(&prior.identity, update, &completed)?;
        let proof = PlainTextProof { retained_owner: self.owner.weak(), index_receipt_sha256: self.owner.index_receipt_sha256().to_owned(), identity: prior.identity.clone(), predecessor_control_sha256: predecessor.control_sha256.to_owned(), previous_revision, previous_personal_epoch: personal_before, terminal_digest_sha256, advance, source: self.source.clone(), update: update.clone(), completed, revision: token, personal_epoch, personal_effect };
        proof.verify_on(&tx).await.context(Stage::Readback)?;
        self.owner.revalidate_for_commit()?;
        Ok::<_, anyhow::Error>(proof)
    }.await;
        let proof = match proof {
            Ok(proof) => proof,
            Err(error) => {
                tx.rollback().await.context(Stage::HeldClosure)?;
                return Err(anyhow::Error::new(Stage::from_error(
                    &error,
                    Stage::HeldClosure,
                )));
            }
        };
        tx.commit().await.context(Stage::Commit)?;
        drop(conn);
        Ok(CommittedPlainText(proof))
    }
}

/// Current actual initial synthetic caller. It must pass the genuine
/// retained response object after the checked request descriptor; no raw
/// update/ordered-ID reconstruction is accepted at this entry.
#[cfg(unix)]
pub(in crate::db::native_import_origin) async fn apply_mock_plain_text(
    admission: std::sync::Arc<crate::db::MockRuntimeAdmission>,
    config: &crate::config::Config,
    observation: &teloxide::update_listeners::DurablePollObservation,
    received_at: i64,
) -> Result<()> {
    let now = chrono::Utc::now().timestamp();
    ActualReceiptInbox::open_initial(admission)
        .await?
        .commit_initial_observation(config, observation, received_at, now)
        .await
}

/// Two distinct authored singleton updates only. No arbitrary user input or
/// real endpoint can enter this provisional synthetic repeated-owner lane.
#[cfg(unix)]
pub(in crate::db::native_import_origin) fn authored_v4_plain_update(
    serial: i64,
) -> Result<serde_json::Value> {
    let (id, message, text) = match serial {
        0 => (990003_u32, 900001_i32, "синтетический архив проверка"),
        1 => (990017_u32, 900002_i32, "синтетический архив продолжение"),
        _ => anyhow::bail!("synthetic repeated effect budget exhausted"),
    };
    Ok(
        serde_json::json!({"update_id":id,"message":{"message_id":message,"date":1767225600,
        "chat":{"id":-1004242_i64,"type":"supergroup","title":"synthetic archive fixture"},
        "from":{"id":7105,"is_bot":false,"first_name":"synthetic archive fixture"},"text":text}}),
    )
}

/// Actual same-process repeated v4 effect. The request snapshot belongs to
/// this exact owner, genuine observation descriptor/ordinal is checked, and
/// only a terminal held commit followed by exact control CAS can move Ready.
#[cfg(unix)]
pub(crate) async fn apply_v4_plain_text(
    admission: std::sync::Arc<crate::db::ActualSyntheticRuntimeOwner>,
    request: super::super::staging_reservation::actual_prepare_entry::runtime_checkpoint::RetainedSyntheticRequest,
    config: &crate::config::Config,
    observed: &teloxide::update_listeners::DurablePollObservation,
    received_at: i64,
) -> Result<super::super::staging_reservation::actual_prepare_entry::runtime_checkpoint::ActualCommittedDispatch>{
    use super::super::MockPlainStage as Stage;
    let guard = admission
        .begin_synthetic_effect(request, observed)
        .context(Stage::Observation)?;
    let expected: Update = serde_json::from_value(authored_v4_plain_update(guard.serial())?)?;
    ensure!(
        serde_json::to_value(&expected)? == serde_json::to_value(observed.update())?,
        "synthetic repeated effect payload differs from authored fixture"
    );
    let inbox = ActualReceiptInbox::open_v4(admission).await?;
    let held = guard.current_before_write().context(Stage::HeldReceipt)?;
    let predecessor = PlainTextPredecessor {
        cursor: guard.expected_cursor()?,
        control_sha256: guard.control_sha256(),
        personal_epoch: guard.personal_epoch(),
        expected_revision: Some(guard.expected_revision()),
    };
    let observation = OrderedPlainTextObservation::retained_singleton(
        &predecessor.cursor,
        guard.offset(),
        guard.serial(),
        observed,
        received_at,
    )
    .context(Stage::Observation)?;
    let committed = inbox
        .write_held(
            &predecessor,
            &observation,
            config,
            chrono::Utc::now().timestamp(),
        )
        .await?;
    guard.finish(held, committed).await.context(Stage::Readback)
}

/// Independent actual two-effect readback of both marked terminal/archive
/// rows, not just the latest rolling checkpoint. Exact authored synthetic scope only.
#[cfg(unix)]
pub(in crate::db::native_import_origin) async fn verify_v4_terminal_digests_on(
    conn: &turso::Connection,
    identity: &CursorIdentity,
) -> Result<[[u8; 32]; 2]> {
    let mut digests = [[0; 32]; 2];
    for serial in 0..2 {
        let update: Update = serde_json::from_value(authored_v4_plain_update(serial)?)?;
        let completed = {
            let mut rows = conn.query(
                "SELECT completed_at FROM telegram_ingress_receipt WHERE bot_id=? AND update_id=?",
                (identity.bot, i64::from(update.id.0)),
            ).await?;
            let row = rows
                .next()
                .await?
                .context("synthetic terminal row absent")?;
            let completed: String = row.get(0)?;
            ensure!(
                rows.next().await?.is_none(),
                "synthetic duplicate terminal row"
            );
            completed
        };
        verify_terminal_on(conn, identity, &update, &completed).await?;
        digests[usize::try_from(serial)?] = terminal_digest_sha256(identity, &update, &completed)?;
        crate::db::telegram::TursoArchiveRepository::verify_actual_mock_first_text_on(
            conn, &update,
        )
        .await?;
    }
    let mut rows = conn.query("SELECT COUNT(*) FROM telegram_ingress_receipt WHERE bot_id=? AND scope_chat=? AND route='message' AND phase='applied'",
        (identity.bot, identity.chat)).await?;
    let row = rows
        .next()
        .await?
        .context("synthetic terminal count absent")?;
    ensure!(
        row.get::<i64>(0)? == 2 && rows.next().await?.is_none(),
        "synthetic terminal count differs"
    );
    Ok(digests)
}

#[cfg(all(test, unix))]
pub(in crate::db::native_import_origin) async fn verify_v4_test_effects_on(
    conn: &turso::Connection,
    identity: &CursorIdentity,
) -> Result<()> {
    verify_v4_terminal_digests_on(conn, identity).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use turso::transaction::TransactionBehavior;

    fn message(id: u32, chat: i64, message: i32, text: &str) -> Result<Update> {
        Ok(serde_json::from_value(
            serde_json::json!({"update_id":id,"message":{"message_id":message,"date":1767225600,"chat":{"id":chat,"type":"supergroup","title":"fixture"},"from":{"id":2,"is_bot":false,"first_name":"fixture"},"text":text}}),
        )?)
    }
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
    fn expect<'a>(id: &'a CursorIdentity, digest: [u8; 32]) -> ExpectedCursor<'a> {
        ExpectedCursor {
            identity: id,
            checkpoint_sha256: digest,
            not_before: 100,
            expires_at: 1000,
        }
    }
    fn observation<'a>(
        id: &'a CursorIdentity,
        initial_digest: [u8; 32],
        ids: &'a [UpdateId],
        ordinal: usize,
        update: &'a Update,
    ) -> OrderedPlainTextObservation<'a> {
        OrderedPlainTextObservation {
            request_identity: id,
            request_offset: 0,
            request_serial: 0,
            request_checkpoint: initial_digest,
            ordered_ids: ids,
            ordinal,
            update,
            received_at: 101,
        }
    }
    async fn number(conn: &turso::Connection, sql: &str) -> Result<i64> {
        let mut rows = conn.query(sql, ()).await?;
        let n = rows
            .next()
            .await?
            .context("fixture count missing")?
            .get(0)?;
        ensure!(rows.next().await?.is_none(), "fixture duplicate count");
        Ok(n)
    }

    #[cfg(unix)]
    #[test]
    fn actual_initial_descriptor_refuses_final_positive_or_reconstructed_batch() -> Result<()> {
        use teloxide::update_listeners::DurablePollRequest;
        let initial = DurablePollRequest {
            offset: 0,
            final_ack: false,
            timeout: Some(0),
        };
        require_initial_observation_descriptor(initial, 0, 1)?;
        assert!(
            require_initial_observation_descriptor(
                DurablePollRequest {
                    final_ack: true,
                    ..initial
                },
                0,
                1
            )
            .is_err()
        );
        assert!(
            require_initial_observation_descriptor(
                DurablePollRequest {
                    offset: 8,
                    ..initial
                },
                0,
                1
            )
            .is_err()
        );
        assert!(
            require_initial_observation_descriptor(
                DurablePollRequest {
                    timeout: None,
                    ..initial
                },
                0,
                1
            )
            .is_err()
        );
        assert!(require_initial_observation_descriptor(initial, 1, 2).is_err());
        assert!(require_initial_observation_descriptor(initial, 0, 2).is_err());
        assert!(require_initial_observation_descriptor(initial, 0, 0).is_err());
        Ok(())
    }

    #[test]
    fn actual_terminal_digest_binds_scope_payload_id_and_completion() -> Result<()> {
        let id = identity();
        let update = message(7, -100, 1, "hello")?;
        let completed = "2026-01-01 00:00:00+00";
        let digest = terminal_digest_sha256(&id, &update, completed)?;
        assert_eq!(digest, terminal_digest_sha256(&id, &update, completed)?);
        let mut foreign = id.clone();
        foreign.profile_digest[0] ^= 1;
        assert_ne!(
            digest,
            terminal_digest_sha256(&foreign, &update, completed)?
        );
        assert_ne!(
            digest,
            terminal_digest_sha256(&id, &message(8, -100, 1, "hello")?, completed)?
        );
        assert_ne!(
            digest,
            terminal_digest_sha256(&id, &message(7, -100, 1, "other")?, completed)?
        );
        assert_ne!(
            digest,
            terminal_digest_sha256(&id, &update, "2026-01-01 00:00:01+00")?
        );
        Ok(())
    }

    #[tokio::test]
    async fn actual_plain_text_held_receipt_cursor_requires_retained_order_and_rolls_back()
    -> Result<()> {
        let db = turso::Builder::new_local(":memory:").build().await?;
        let mut conn = db.connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        super::super::super::actual_receipt_schema::create_reference_schema(&conn).await?;
        for ddl in [
            // Scratch reference uses the exact production archive table and
            // receipt schema, not a stand-in table or actual full66 proof.
            crate::db::telegram::NATIVE_MESSAGES_DDL,
            "CREATE INDEX telegram_update_inbox_pending_idx ON telegram_update_inbox(bot_id,update_id) WHERE status = 'pending'",
            include_str!("../../features/stats/native_topword_schema.sql"),
            include_str!("../../features/stats/native_topword_page_batch.sql"),
            include_str!("../../features/stats/native_topword_pages.sql"),
        ] {
            conn.execute(ddl, ()).await?;
        }
        let legacy = message(5, -100, 1, "historical")?;
        let (_, legacy_payload) = crate::db::inbox::canonical_inbox_update(&legacy)?;
        conn.execute("INSERT INTO telegram_update_inbox VALUES(1,5,'message',?,'done',0,NULL,'fixture','fixture')",(legacy_payload,)).await?;
        conn.execute("INSERT INTO telegram_update_inbox VALUES(1,?,'message','opaque','dead',0,NULL,'fixture','fixture')",(MAX_OFFSET-1,)).await?;
        let id = identity();
        let initial = CursorState {
            identity: id.clone(),
            next_offset: 0,
            serial: 0,
            observed_at: None,
        };
        let initial_digest = initial.digest()?;
        let initial_expected = expect(&id, initial_digest);
        {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .await?;
            super::super::super::actual_legacy_guard::prepare(&tx).await?;
            let facts = GenesisOwnerFacts {
                identity: id.clone(),
                legacy_count: 2,
                legacy_digest: [6; 32],
                started_at: chrono::DateTime::from_timestamp(100, 0).unwrap(),
                expected_cursor_sha256: initial_digest,
            };
            insert_discovery_owner_on(&tx, &facts).await?;
            tx.commit().await?;
        }
        // Explicit retained response fixture, not a reconstruction from the
        // database or numerical gap; no real Telegram observation/authority.
        let ids = [UpdateId(7), UpdateId(11)];
        let first = message(7, -100, 77, "plain fixture")?;
        let later = message(11, -100, 78, "next fixture")?;
        let first_observed = observation(&id, initial_digest, &ids, 0, &first);
        let later_observed = observation(&id, initial_digest, &ids, 1, &later);
        {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .await?;
            assert!(
                preadmit_plain_text_on(&tx, &initial_expected, 102, &later_observed)
                    .await
                    .is_err()
            );
            let wrong_order = [UpdateId(11), UpdateId(7)];
            assert!(
                preadmit_plain_text_on(
                    &tx,
                    &initial_expected,
                    102,
                    &observation(&id, initial_digest, &wrong_order, 1, &first)
                )
                .await
                .is_err()
            );
            let wrong_checkpoint = observation(&id, [0; 32], &ids, 0, &first);
            assert!(
                preadmit_plain_text_on(&tx, &initial_expected, 102, &wrong_checkpoint)
                    .await
                    .is_err()
            );
            let foreign = message(7, -101, 77, "plain fixture")?;
            let command = message(7, -100, 77, "/me")?;
            let blank = message(7, -100, 77, "   ")?;
            let mut url_wire = serde_json::to_value(message(7, -100, 77, "https://example.com")?)?;
            url_wire["message"]["entities"] =
                serde_json::json!([{"type":"url","offset":0,"length":19}]);
            let url: Update = serde_json::from_value(url_wire)?;
            let mut reply_wire = serde_json::to_value(&first)?;
            reply_wire["message"]["reply_to_message"] =
                serde_json::to_value(message(1, -100, 1, "prior fixture")?)?["message"].clone();
            let reply: Update = serde_json::from_value(reply_wire)?;
            let media: Update = serde_json::from_value(
                serde_json::json!({"update_id":7,"message":{"message_id":77,"date":1767225600,"chat":{"id":-100,"type":"supergroup","title":"fixture"},"from":{"id":2,"is_bot":false,"first_name":"fixture"},"photo":[{"file_id":"fixture","file_unique_id":"fixture-unique","width":1,"height":1}],"caption":"fixture"}}),
            )?;
            let mut edited_wire = serde_json::to_value(&first)?;
            let original = edited_wire
                .as_object_mut()
                .unwrap()
                .remove("message")
                .unwrap();
            edited_wire["edited_message"] = original;
            edited_wire["edited_message"]["edit_date"] = serde_json::json!(1767225601);
            let edited: Update = serde_json::from_value(edited_wire)?;
            for update in [&foreign, &command, &blank, &url, &reply, &media, &edited] {
                assert!(
                    preadmit_plain_text_on(
                        &tx,
                        &initial_expected,
                        102,
                        &observation(&id, initial_digest, &ids, 0, update)
                    )
                    .await
                    .is_err()
                );
            }
            let legacy_ids = [UpdateId(5)];
            assert!(
                preadmit_plain_text_on(
                    &tx,
                    &initial_expected,
                    102,
                    &observation(&id, initial_digest, &legacy_ids, 0, &legacy)
                )
                .await
                .is_err()
            );
            assert_eq!(
                number(&tx, "SELECT count(*) FROM telegram_update_inbox").await?,
                2
            );
            assert_eq!(
                number(&tx, "SELECT count(*) FROM telegram_ingress_receipt").await?,
                0
            );
            assert_eq!(read_on(&tx).await?, initial);
            tx.rollback().await?;
        }
        // Orphan unmarked pending cannot be adopted even with exact payload.
        {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .await?;
            tx.execute("INSERT INTO telegram_update_inbox VALUES(1,7,'message',?,'pending',0,NULL,'fixture',NULL)",(crate::db::inbox::canonical_inbox_update(&first)?.1,)).await?;
            assert!(
                preadmit_plain_text_on(&tx, &initial_expected, 102, &first_observed)
                    .await
                    .is_err()
            );
            assert_eq!(
                number(&tx, "SELECT count(*) FROM telegram_ingress_receipt").await?,
                0
            );
            assert_eq!(read_on(&tx).await?, initial);
            tx.rollback().await?;
        }
        // A prior archived logical message ID is not a new text effect.
        {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .await?;
            tx.execute("INSERT INTO telegram_messages(chat_id,message_id,is_automatic_forward,raw_json,has_photo,has_video,has_document,has_audio,has_voice,has_sticker,has_animation,has_links,is_forwarded,created_at,updated_at,edit_count) VALUES(-100,77,0,'{}',0,0,0,0,0,0,0,0,0,'2026-01-01 00:00:00+00:00','2026-01-01 00:00:00+00:00',0)",()).await?;
            assert!(
                preadmit_plain_text_on(&tx, &initial_expected, 102, &first_observed)
                    .await
                    .is_err()
            );
            assert_eq!(
                number(&tx, "SELECT count(*) FROM telegram_ingress_receipt").await?,
                0
            );
            tx.rollback().await?;
        }
        // Actual terminal composition must defer the cursor while real
        // archive effects and terminal receipt are still absent. A claimed
        // but incomplete row is not a terminal proof and rollback restores
        // both receipt and discovery cursor.
        {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .await?;
            let stored =
                preadmit_plain_text_inner(&tx, &initial_expected, 102, &first_observed, false)
                    .await?;
            assert_eq!(stored.preadmission, Preadmission::InsertedPending);
            let advance = stored.cursor_advance.context("missing deferred advance")?;
            assert_eq!(advance.old_checkpoint_sha256, initial_digest);
            assert_eq!(read_on(&tx).await?, initial);
            assert_eq!(tx.execute("UPDATE telegram_ingress_receipt SET first_claimed=1,claim_generation=1,claim_serial=1,claim_open=1,phase='claimed' WHERE bot_id=1 AND update_id=7 AND phase='admitted'",()).await?,1);
            assert!(
                verify_terminal_on(&tx, &id, &first, "incomplete")
                    .await
                    .is_err()
            );
            assert_eq!(read_on(&tx).await?, initial);
            tx.rollback().await?;
            assert_eq!(read_on(&conn).await?, initial);
            assert_eq!(
                number(&conn, "SELECT count(*) FROM telegram_ingress_receipt").await?,
                0
            );
        }
        let next_digest;
        {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .await?;
            let stored =
                preadmit_plain_text_on(&tx, &initial_expected, 102, &first_observed).await?;
            assert_eq!(stored.preadmission, Preadmission::InsertedPending);
            let advanced = stored.cursor_advance.context("missing cursor advance")?;
            assert_eq!(
                (
                    advanced.old_offset,
                    advanced.next_offset,
                    advanced.old_serial,
                    advanced.next_serial
                ),
                (0, 8, 0, 1)
            );
            next_digest = advanced.next_checkpoint_sha256;
            assert_eq!(read_on(&tx).await?.digest()?, next_digest);
            assert_eq!(
                number(&tx, "SELECT count(*) FROM telegram_ingress_receipt").await?,
                1
            );
            // A cancellation/error before conclusive commit loses neither
            // historical keys nor advances the actual stored cursor.
            tx.rollback().await?;
        }
        assert_eq!(read_on(&conn).await?, initial);
        assert_eq!(
            number(&conn, "SELECT count(*) FROM telegram_update_inbox").await?,
            2
        );
        assert_eq!(
            number(&conn, "SELECT count(*) FROM telegram_ingress_receipt").await?,
            0
        );
        {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .await?;
            let stored =
                preadmit_plain_text_on(&tx, &initial_expected, 103, &first_observed).await?;
            assert_eq!(
                stored
                    .cursor_advance
                    .context("missing committed cursor proposal")?
                    .next_checkpoint_sha256,
                next_digest
            );
            tx.commit().await?;
        }
        let current_expected = expect(&id, next_digest);
        {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .await?;
            let replay =
                preadmit_plain_text_on(&tx, &current_expected, 104, &first_observed).await?;
            assert_eq!(replay.preadmission, Preadmission::ExistingPending);
            assert!(replay.cursor_advance.is_none());
            let conflict = message(7, -100, 77, "different text")?;
            assert!(
                preadmit_plain_text_on(
                    &tx,
                    &current_expected,
                    104,
                    &observation(&id, initial_digest, &ids, 0, &conflict)
                )
                .await
                .is_err()
            );
            assert!(
                preadmit_plain_text_on(&tx, &initial_expected, 104, &first_observed)
                    .await
                    .is_err()
            );
            // This mock initial lane deliberately waits for the real terminal
            // path; it cannot skip this prefix by accepting the next ordinal.
            assert!(
                preadmit_plain_text_on(&tx, &current_expected, 104, &later_observed)
                    .await
                    .is_err()
            );
            assert_eq!(read_on(&tx).await?.digest()?, next_digest);
            assert_eq!(
                number(&tx, "SELECT count(*) FROM telegram_ingress_receipt").await?,
                1
            );
            assert_eq!(
                number(&tx, "SELECT count(*) FROM telegram_messages").await?,
                0
            );
            assert_eq!(
                number(
                    &tx,
                    "SELECT count(*) FROM telegram_update_inbox WHERE status IN ('done','dead')"
                )
                .await?,
                2
            );
            tx.rollback().await?;
        }
        Ok(())
    }
}
