//! Narrow actual initial mock intake transaction. No production constructor
//! for the ordered observation exists until the exact Telorite observed
//! response/guarded adapter and independent request-time cursor are linked.
//! No handler effect, terminal resolution, request permit or wire ACK here.
use super::*;

/// Private retained response facts. A future adapter must derive these only
/// from the actually received validated response, exact request-time pinned
/// cursor and its retained ordinal; never reconstruct from numeric IDs or
/// current inbox rows. Until then only the isolated test creates it.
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
impl OrderedPlainTextObservation<'_> {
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

/// Conclusive same-transaction plain-text commit; no wire permit and no
/// retained admission/DB capability (avoids a controller reference cycle).
#[cfg(unix)]
pub(in crate::db::native_import_origin) struct CommittedPlainText {
    advance: CursorAdvance,
    source: crate::db::ActualFull66RevisionSource,
    update: Update,
    completed: String,
    revision: crate::features::search_turso::native_revision::RevisionToken,
    personal_epoch: i64,
    personal_effect: crate::db::personal_words::ActualMockPersonalEffect,
}
#[cfg(unix)]
impl CommittedPlainText {
    pub(in crate::db::native_import_origin) fn cursor_advance(&self) -> &CursorAdvance {
        &self.advance
    }
    pub(in crate::db::native_import_origin) fn effect_receipt_summary(
        &self,
    ) -> Result<serde_json::Value> {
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
    pub(in crate::db::native_import_origin) async fn verify_committed_on(
        &self,
        conn: &turso::Connection,
    ) -> Result<()> {
        verify_immutable_genesis_owner_on(conn, &self.source.owner).await?;
        let current = read_on(conn).await?;
        ensure!(
            current.digest()? == self.advance.next_checkpoint_sha256,
            "actual committed cursor differs"
        );
        verify_terminal_on(conn, &current.identity, &self.update, &self.completed).await?;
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

/// Explicit initial mock lane. The caller must pass the retained actual
/// synthetic observation from the independently controlled fixture (not a
/// reconstructed inbox row). No production observer or request permit.
#[cfg(unix)]
pub(in crate::db::native_import_origin) async fn apply_mock_plain_text(
    admission: std::sync::Arc<crate::db::MockRuntimeAdmission>,
    config: &crate::config::Config,
    update: &Update,
    ordered_ids: &[UpdateId],
    received_at: i64,
) -> Result<()> {
    use super::super::MockPlainStage as Stage;
    use crate::features::search_turso::native_revision::RevisionGate;
    let now = chrono::Utc::now().timestamp();
    let source = admission.revision_source().context(Stage::Activation)?;
    let personal = crate::db::personal_words::Activation::from_actual_mock(admission.clone())
        .await
        .context(Stage::Activation)?;
    let revision = std::sync::Arc::new(
        RevisionGate::open_actual_mock_owner(admission.clone())
            .await
            .context(Stage::Revision)?,
    );
    let guard = admission
        .begin_plain_text_effect()
        .await
        .context(Stage::HeldReceipt)?;
    let expected = guard.expected_cursor();
    let observation = OrderedPlainTextObservation {
        request_identity: expected.identity,
        request_offset: 0,
        request_serial: 0,
        request_checkpoint: expected.checkpoint_sha256,
        ordered_ids,
        ordinal: 0,
        update,
        received_at,
    };
    let mut conn = admission.db().connect().context(Stage::HeldReceipt)?;
    conn.execute("PRAGMA foreign_keys=ON", ())
        .await
        .context(Stage::HeldReceipt)?;
    let tx = conn
        .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
        .await
        .context(Stage::HeldReceipt)?;
    let proof = async {
        let prior = read_on(&tx).await.context(Stage::HeldReceipt)?;
        let stored = preadmit_plain_text_inner(&tx, &expected, now, &observation, false).await.context(Stage::HeldReceipt)?;
        ensure!(stored.preadmission == Preadmission::InsertedPending, "mock effect requires genuine same-tx new pending receipt");
        let advance = stored.cursor_advance.context("mock effect missing proposed cursor")?;
        let id = i64::from(update.id.0);
        let bot = prior.identity.bot;
        ensure!(tx.execute("UPDATE telegram_ingress_receipt SET first_claimed=1,claim_generation=?,claim_serial=1,claim_open=1,phase='claimed' WHERE bot_id=? AND update_id=? AND phase='admitted' AND claim_serial=0", (prior.identity.generation,bot,id)).await? == 1, "actual mock initial claim CAS lost");
        let personal_effect = crate::db::telegram::TursoArchiveRepository::apply_actual_mock_first_text_on(admission.clone(), personal, revision.clone(), &tx, update, config).await.context(Stage::HeldArchive)?;
        let completed = crate::db::turso_time::canonical_pg_timestamp(chrono::DateTime::from_timestamp(now,0).context("invalid mock completion timestamp")?)?;
        ensure!(tx.execute("UPDATE telegram_update_inbox SET status='done',processed_at=?,last_error=NULL WHERE bot_id=? AND update_id=? AND status='pending' AND attempts=0", (completed.as_str(),bot,id)).await? == 1, "actual mock inbox terminal CAS lost");
        ensure!(tx.execute("UPDATE telegram_ingress_receipt SET claim_open=0,phase='applied',completed_at=? WHERE bot_id=? AND update_id=? AND phase='claimed' AND claim_generation=? AND claim_serial=1 AND claim_open=1", (completed.as_str(),bot,id,prior.identity.generation)).await? == 1, "actual mock terminal receipt CAS lost");
        verify_terminal_on(&tx, &prior.identity, update, &completed).await.context(Stage::HeldClosure)?;
        let token = revision.actual_mock_effect_revision_on(&tx).await.context(Stage::HeldClosure)?;
        let personal_epoch = crate::db::personal_words::require_actual_shared_personal_epoch(&tx, prior.identity.chat, &source.personal_binding).await.context(Stage::HeldClosure)?;
        ensure!(personal_epoch == 1, "actual mock first archive must advance shared epoch exactly once");
        apply_cursor_on(&tx, &prior, &advance).await.context(Stage::HeldClosure)?;
        let proof = CommittedPlainText { advance, source, update: update.clone(), completed, revision: token, personal_epoch, personal_effect };
        proof.verify_committed_on(&tx).await.context(Stage::Readback)?;
        admission.revalidate()?;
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
    guard
        .finish_committed_plain_text(proof)
        .await
        .context(Stage::Readback)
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
