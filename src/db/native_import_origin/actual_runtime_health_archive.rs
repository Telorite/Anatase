//! Closed authored synthetic confirmation from the real HealthArchive lane.
//! One local send observation, no real network, generic transport, update
//! receipt, replay, serving or restart/adoption authority. A canceled or
//! indeterminate send, queue write, stage commit or control CAS poisons this
//! retained owner; never retry the external effect.
use super::*;
use crate::{
    config::Config,
    db::{
        personal_words::{
            Activation, ActualHealthPersonalEffect, require_actual_shared_personal_epoch,
        },
        telegram::{TursoArchiveRepository, enable_archive_fk},
        turso_time::{canonical_pg_timestamp, parse_canonical_timestamp},
    },
    features::search_turso::native_revision::{
        RevisionGate, verify_actual_mock_committed_revision_on,
    },
    telegram::archive::ActualHealthConfirmation,
};
use chrono::Utc;
use std::sync::Arc;
use teloxide::types::Message;
use turso::{Connection, Value, transaction::TransactionBehavior};

const BOT: i64 = 123456;
const CHAT: i64 = -1004242;
const MESSAGE: i32 = 900003;
const USERNAME: &str = "synthetic_health_bot";
const FIRST: &str = "Synthetic Health Bot";
const TEXT: &str = "synthetic health archive confirmation";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct HealthArchivePin {
    message_id: i32,
    wire_date: i64,
    message_sha256: String,
    identity_allocator_sha256: String,
    archive_row_id: i64,
    prior_control_sha256: String,
}
impl HealthArchivePin {
    pub(super) fn validate(&self, current: &RuntimeCheckpoint) -> Result<()> {
        ensure!(
            self.message_id == MESSAGE
                && self.archive_row_id > 0
                && current.cursor.serial == 2
                && current.profile_refresh.is_some()
                && current.poll_prune.is_some()
                && current.worker.as_ref().is_some_and(|p| p.is_ready())
                && current
                    .membership
                    .as_ref()
                    .and_then(|p| p.completed_row_digest())
                    .is_some()
                && current.context.not_before <= self.wire_date
                && self.wire_date <= current.published_at
                && valid_sha(&self.message_sha256)
                && valid_sha(&self.identity_allocator_sha256)
                && valid_sha(&self.prior_control_sha256),
            "actual health checkpoint invalid"
        );
        Ok(())
    }
}
pub(super) fn validate_successor(
    prior: &RuntimeCheckpoint,
    next: &RuntimeCheckpoint,
    control: &str,
) -> Result<()> {
    let health = next
        .health_archive
        .as_ref()
        .context("missing actual health successor")?;
    ensure!(
        prior.health_archive.is_none()
            && health.prior_control_sha256 == control
            && health.wire_date >= prior.published_at
            && next.phase == prior.phase
            && next.cursor == prior.cursor
            && next.previous_cursor_sha256 == prior.previous_cursor_sha256
            && next.terminal_count == prior.terminal_count
            && next.latest_terminal == prior.latest_terminal
            && next.terminal_chain_sha256 == prior.terminal_chain_sha256
            && next.worker == prior.worker
            && next.membership == prior.membership
            && next.profile_refresh == prior.profile_refresh
            && next.poll_prune == prior.poll_prune
            && next.poll_answer == prior.poll_answer
            && prior.poll_answer.is_none()
            && next.personal_epoch
                == prior
                    .personal_epoch
                    .checked_add(1)
                    .context("actual health personal epoch exhausted")?
            && next.revision.advances_exact_epoch(&prior.revision)
            && next.revision.revision()
                == prior
                    .revision
                    .revision()
                    .checked_add(2)
                    .context("actual health revision exhausted")?
            && next.staging != prior.staging
            && prior.refreshed_index.is_some()
            && prior.refreshed_index == index_refresh::stale(&prior.refreshed_index)
            && next.refreshed_index == prior.refreshed_index,
        "actual health successor changed unrelated state"
    );
    Ok(())
}

#[derive(Serialize)]
enum Cell<'a> {
    Null,
    Integer(i64),
    Real(u64),
    Text(&'a str),
    Blob(&'a [u8]),
}
fn cells(row: &[Value]) -> Vec<Cell<'_>> {
    row.iter()
        .map(|value| match value {
            Value::Null => Cell::Null,
            Value::Integer(v) => Cell::Integer(*v),
            Value::Real(v) => Cell::Real(v.to_bits()),
            Value::Text(v) => Cell::Text(v),
            Value::Blob(v) => Cell::Blob(v),
        })
        .collect()
}
async fn bag(conn: &Connection, sql: &str, limit: usize) -> Result<Vec<Vec<Value>>> {
    let mut rows = conn.query(sql, ()).await?;
    let mut result = vec![];
    while let Some(row) = rows.next().await? {
        ensure!(
            result.len() < limit,
            "actual health identity/allocator bag bound exceeded"
        );
        result.push(
            (0..row.column_count())
                .map(|i| row.get_value(i))
                .collect::<std::result::Result<Vec<_>, _>>()?,
        );
    }
    Ok(result)
}
#[derive(Clone, Debug, PartialEq)]
struct IdentityAllocator {
    profiles: Vec<Vec<Value>>,
    aliases: Vec<Vec<Value>>,
    observations: Vec<Vec<Value>>,
    sequences: Vec<Vec<Value>>,
}
fn integer(v: i64) -> Value {
    Value::Integer(v)
}
fn text(s: &str) -> Value {
    Value::Text(s.to_owned())
}
impl IdentityAllocator {
    async fn read(conn: &Connection) -> Result<Self> {
        let profiles = bag(
            conn,
            "SELECT * FROM telegram_user_profiles ORDER BY telegram_user_id LIMIT 129",
            128,
        )
        .await?;
        let aliases=bag(conn,"SELECT username_normalized,telegram_peer_id,peer_type,source,observed_at,is_active FROM telegram_username_aliases ORDER BY username_normalized,telegram_peer_id,peer_type,source LIMIT 257",256).await?;
        let observations=bag(conn,"SELECT * FROM telegram_profile_identity_observations ORDER BY observation_id LIMIT 257",256).await?;
        let sequences = bag(
            conn,
            "SELECT name,seq FROM sqlite_sequence ORDER BY name LIMIT 65",
            64,
        )
        .await?;
        ensure!(
            profiles.iter().all(|r| r.len() == 37)
                && aliases.iter().all(|r| r.len() == 6)
                && observations.iter().all(|r| r.len() == 8)
                && sequences.iter().all(|r| r.len() == 2),
            "actual health identity/allocator layout differs"
        );
        Ok(Self {
            profiles,
            aliases,
            observations,
            sequences,
        })
    }
    fn sequence_index(&self) -> Result<usize> {
        let mut found = self
            .sequences
            .iter()
            .enumerate()
            .filter(|(_, r)| r[0] == text("telegram_messages"));
        let (index, _) = found.next().context("missing actual archive allocator")?;
        ensure!(found.next().is_none(), "duplicate actual archive allocator");
        Ok(index)
    }
    fn archive_seq(&self) -> Result<i64> {
        let Value::Integer(seq) = self.sequences[self.sequence_index()?][1] else {
            anyhow::bail!("invalid actual archive sequence")
        };
        Ok(seq)
    }
    async fn require_before(&self, conn: &Connection, installed_floor: i64) -> Result<()> {
        ensure!(
            !self.profiles.iter().any(|r| r[0] == integer(BOT))
                && !self.aliases.iter().any(|r| r[1] == integer(BOT))
                && !self.observations.iter().any(|r| r[0] == integer(BOT)),
            "authored health bot identity not pristine"
        );
        let mut rows=conn.query("SELECT coalesce(max(id),0),sum(CASE WHEN chat_id=-1004242 AND message_id=900003 THEN 1 ELSE 0 END) FROM telegram_messages",()).await?;
        let row = rows
            .next()
            .await?
            .context("missing actual archive census")?;
        let seq = self.archive_seq()?;
        ensure!(
            seq >= installed_floor
                && seq >= row.get::<i64>(0)?
                && seq < i64::MAX
                && row.get::<i64>(1)? == 0
                && rows.next().await?.is_none(),
            "actual health archive ID predecessor differs"
        );
        Ok(())
    }
    fn expected(&self, stamp: &str) -> Result<Self> {
        let mut out = self.clone();
        let mut profile = vec![Value::Null; 37];
        profile[0] = integer(BOT);
        profile[1] = text(USERNAME);
        profile[2] = text(FIRST);
        profile[4] = integer(1);
        profile[5] = integer(0);
        profile[7] = text(stamp);
        profile[8] = text(stamp);
        profile[31] = integer(0);
        profile[35] = integer(0);
        out.profiles.push(profile);
        out.profiles.sort_by_key(|r| match r[0] {
            Value::Integer(id) => id,
            _ => i64::MIN,
        });
        out.aliases.push(vec![
            text(USERNAME),
            integer(BOT),
            text("bot"),
            text("user_update"),
            text(stamp),
            integer(1),
        ]);
        fn key(r: &[Value]) -> (&str, i64, &str, &str) {
            let t = |i: usize| {
                if let Value::Text(s) = &r[i] {
                    s.as_str()
                } else {
                    ""
                }
            };
            let id = if let Value::Integer(n) = r[1] {
                n
            } else {
                i64::MIN
            };
            (t(0), id, t(2), t(3))
        }
        out.aliases.sort_by(|a, b| key(a).cmp(&key(b)));
        let index = out.sequence_index()?;
        out.sequences[index][1] = integer(
            self.archive_seq()?
                .checked_add(1)
                .context("actual health archive allocator exhausted")?,
        );
        Ok(out)
    }
    fn digest(&self) -> Result<String> {
        Ok(sha(&serde_json::to_vec(&[
            self.profiles.iter().map(|r| cells(r)).collect::<Vec<_>>(),
            self.aliases.iter().map(|r| cells(r)).collect::<Vec<_>>(),
            self.observations
                .iter()
                .map(|r| cells(r))
                .collect::<Vec<_>>(),
            self.sequences.iter().map(|r| cells(r)).collect::<Vec<_>>(),
        ])?))
    }
}
async fn archive_id_clock(conn: &Connection) -> Result<(i64, String)> {
    let mut rows = conn
        .query(
            "SELECT id,updated_at FROM telegram_messages WHERE chat_id=?1 AND message_id=?2",
            turso::params![CHAT, i64::from(MESSAGE)],
        )
        .await?;
    let row = rows
        .next()
        .await?
        .context("missing confirmed health archive row")?;
    let result = (row.get(0)?, row.get(1)?);
    ensure!(
        rows.next().await?.is_none(),
        "duplicate actual health archive row"
    );
    Ok(result)
}
fn expected_message(date: i64) -> Result<Message> {
    Ok(serde_json::from_value(
        serde_json::json!({"message_id":MESSAGE,"date":date,
        "chat":{"id":CHAT,"type":"supergroup","title":"synthetic archive fixture"},
        "from":{"id":BOT,"is_bot":true,"first_name":FIRST,"username":USERNAME},"text":TEXT}),
    )?)
}

#[must_use]
pub(crate) struct ActualHealthArchiveRequest {
    owner: Arc<InitializedRuntimeOwner>,
    current: Arc<PublishedCurrent>,
    expected: Message,
    active: bool,
}
impl Drop for ActualHealthArchiveRequest {
    fn drop(&mut self) {
        if self.active {
            self.owner.poison();
        }
    }
}
impl ActualHealthArchiveRequest {
    pub(crate) fn require_matching_confirmation(&self, message: &Message) -> Result<()> {
        ensure!(
            self.active && message == &self.expected,
            "actual health wire response differs"
        );
        self.check_awaiting()
    }
    fn check_awaiting(&self) -> Result<()> {
        let phase = self
            .owner
            .phase
            .lock()
            .map_err(|_| anyhow::anyhow!("actual health phase poisoned"))?;
        ensure!(
            matches!(&*phase,RuntimeOwnerPhase::AwaitingHealthArchive(pin) if Arc::ptr_eq(pin,&self.current)),
            "actual health pre-send reservation changed"
        );
        drop(phase);
        self.owner.read_current(&self.current, true)?;
        Ok(())
    }
}
struct Run {
    owner: Arc<InitializedRuntimeOwner>,
    current: Arc<PublishedCurrent>,
    finished: bool,
}
impl Drop for Run {
    fn drop(&mut self) {
        if !self.finished {
            self.owner.poison();
        }
    }
}
struct Effect {
    personal: ActualHealthPersonalEffect,
    identities: IdentityAllocator,
    id: i64,
    stamp: String,
    revision: RevisionToken,
    epoch: i64,
}
impl InitializedRuntimeOwner {
    pub(crate) async fn prepare_actual_health_archive(
        self: &Arc<Self>,
        config: &Config,
        wire_date: i64,
    ) -> Result<ActualHealthArchiveRequest> {
        let (bot, chat) = self.verify_state_binding(config)?;
        ensure!(
            (bot, chat) == (BOT, CHAT),
            "actual health owner scope differs"
        );
        let expected = expected_message(wire_date)?;
        let current = {
            let mut phase = self
                .phase
                .lock()
                .map_err(|_| anyhow::anyhow!("actual health phase poisoned"))?;
            let RuntimeOwnerPhase::Ready(pin) = &*phase else {
                anyhow::bail!("actual health requires idle owner")
            };
            ensure!(
                pin.record.health_archive.is_none()
                    && pin.record.poll_prune.is_some()
                    && pin.record.profile_refresh.is_some()
                    && pin.record.cursor.serial == 2
                    && pin.record.refreshed_index.is_some()
                    && pin.record.refreshed_index
                        == index_refresh::stale(&pin.record.refreshed_index)
                    && pin.record.published_at <= wire_date,
                "actual health one-effect budget or prerequisites differ"
            );
            let now = self.sample_time()?;
            ensure!(
                wire_date <= now && now - wire_date <= 10,
                "actual health independent wire clock differs"
            );
            let pin = pin.clone();
            *phase = RuntimeOwnerPhase::AwaitingHealthArchive(pin.clone());
            pin
        };
        // Build the expected typed message before a wire attempt. Any
        // subsequent cancellation or mismatch permanently poisons this owner.
        let request = ActualHealthArchiveRequest {
            owner: self.clone(),
            current,
            expected,
            active: true,
        };
        request.check_awaiting()?;
        let mut conn = self.db().connect()?;
        enable_archive_fk(&conn).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        let before = async {
            self.verify_predecessor_on(&tx, &request.current).await?;
            verify_actual_mock_committed_revision_on(&tx, &request.current.record.revision).await?;
            let facts = IdentityAllocator::read(&tx).await?;
            facts
                .require_before(&tx, self.storage.reserved.evidence.floors.message)
                .await
        }
        .await;
        match before {
            Ok(()) => tx.commit().await?,
            Err(error) => {
                tx.rollback().await?;
                return Err(error);
            }
        }
        drop(conn);
        request.check_awaiting()?;
        Ok(request)
    }
    pub(crate) fn require_health_archive_transition(&self) -> Result<()> {
        let current = {
            let phase = self
                .phase
                .lock()
                .map_err(|_| anyhow::anyhow!("actual health phase poisoned"))?;
            let RuntimeOwnerPhase::InFlightHealthArchive(pin) = &*phase else {
                anyhow::bail!("actual health transition not held")
            };
            pin.clone()
        };
        let checked = self.read_current(&current, false);
        if checked.is_err() {
            self.poison();
        }
        checked?;
        let phase = self
            .phase
            .lock()
            .map_err(|_| anyhow::anyhow!("actual health phase poisoned"))?;
        ensure!(
            matches!(&*phase,RuntimeOwnerPhase::InFlightHealthArchive(pin) if Arc::ptr_eq(pin,&current)),
            "actual health transition changed"
        );
        Ok(())
    }
    pub(crate) fn health_archive_identity(&self) -> Result<(i64, i64)> {
        self.require_health_archive_transition()?;
        let id = self.storage.checked.cursor_identity();
        ensure!(
            (id.bot, id.chat) == (BOT, CHAT),
            "actual health retained identity differs"
        );
        Ok((id.bot, id.chat))
    }
    /// Only the opaque confirmation constructed in the real HealthArchive
    /// local send path can reach this held writer; no naked Message entry.
    pub(crate) async fn commit_actual_health_confirmation(
        self: &Arc<Self>,
        confirmation: ActualHealthConfirmation,
        config: &Config,
    ) -> Result<()> {
        let (mut request, message) = confirmation.into_parts();
        ensure!(
            Arc::ptr_eq(self, &request.owner),
            "actual health queue owner differs"
        );
        request.require_matching_confirmation(&message)?;
        require_retained_plain_text_archive_config(&self.storage, config)?;
        {
            let mut phase = self
                .phase
                .lock()
                .map_err(|_| anyhow::anyhow!("actual health phase poisoned"))?;
            ensure!(
                matches!(&*phase,RuntimeOwnerPhase::AwaitingHealthArchive(pin) if Arc::ptr_eq(pin,&request.current)),
                "actual health reservation no longer current"
            );
            *phase = RuntimeOwnerPhase::InFlightHealthArchive(request.current.clone());
        }
        let mut run = Run {
            owner: self.clone(),
            current: request.current.clone(),
            finished: false,
        };
        request.active = false;
        drop(request);
        #[cfg(test)]
        {
            assert!(self.require_observed_transition().is_err());
            assert!(self.require_worker_transition().is_err());
            assert!(
                self.require_membership_transition(crate::db::ActualMembershipOperation::Profile)
                    .is_err()
            );
            assert!(
                self.require_profile_transition(crate::db::ActualProfileOperation::Finish)
                    .is_err()
            );
            assert!(self.begin_actual_health_read().is_err());
        }
        let effect = run.effect(&message, config).await?;
        run.publish(effect, &message).await?;
        run.finished = true;
        Ok(())
    }
}
impl Run {
    async fn verify_common(
        &self,
        tx: &turso::transaction::Transaction<'_>,
        epoch: i64,
        revision: &RevisionToken,
    ) -> Result<()> {
        let source = self.owner.retained_source()?;
        source.verify_cold_schema_on(tx).await?;
        actual_cursor::verify_immutable_and_current_owner_on(
            tx,
            &source.owner,
            &self.owner.expected_cursor(&self.current)?,
            self.owner.sample_time()?,
        )
        .await?;
        ensure!(
            require_actual_shared_personal_epoch(
                tx,
                source.scope_chat(),
                source.personal_context().2
            )
            .await?
                == epoch,
            "actual health personal epoch differs"
        );
        verify_actual_mock_committed_revision_on(tx, revision).await?;
        gemma_worker::verify_terminal_prefix(tx, &self.current.record).await?;
        gemma_worker::verify_ready_pin_on(tx, &self.current.record).await?;
        membership_worker::verify_member_pin_on(tx, &self.current.record).await?;
        let mut rows = tx
            .query("SELECT count(*) FROM telegram_poll_inbox", ())
            .await?;
        ensure!(
            rows.next()
                .await?
                .context("missing poll expiry census")?
                .get::<i64>(0)?
                == 0,
            "actual health changed prior expiry closure"
        );
        Ok(())
    }
    async fn effect(&self, message: &Message, config: &Config) -> Result<Effect> {
        self.owner.read_current(&self.current, true)?;
        self.owner.require_health_archive_transition()?;
        let revision = Arc::new(RevisionGate::open_actual_v4_owner(self.owner.clone()).await?);
        let activation = Activation::from_actual_v4(self.owner.clone()).await?;
        let mut conn = self.owner.db().connect()?;
        enable_archive_fk(&conn).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        let result = async {
            self.verify_common(
                &tx,
                self.current.record.personal_epoch,
                &self.current.record.revision,
            )
            .await?;
            let before = IdentityAllocator::read(&tx).await?;
            before
                .require_before(&tx, self.owner.storage.reserved.evidence.floors.message)
                .await?;
            let clock_before = canonical_pg_timestamp(Utc::now())?;
            let personal = TursoArchiveRepository::apply_actual_v4_confirmed_health_on(
                self.owner.clone(),
                activation,
                revision.clone(),
                &tx,
                message,
                config,
            )
            .await?;
            let clock_after = canonical_pg_timestamp(Utc::now())?;
            let (id, stamp) = archive_id_clock(&tx).await?;
            ensure!(
                parse_canonical_timestamp(&stamp).is_some()
                    && clock_before <= stamp
                    && stamp <= clock_after
                    && id
                        == before
                            .archive_seq()?
                            .checked_add(1)
                            .context("actual health ID exhausted")?,
                "actual health identity/allocator clock differs"
            );
            let identities = before.expected(&stamp)?;
            ensure!(
                IdentityAllocator::read(&tx).await? == identities,
                "actual health bot profile, alias or allocator differs"
            );
            let next = revision.actual_v4_effect_revision_on(&tx).await?;
            ensure!(
                next.revision()
                    == self
                        .current
                        .record
                        .revision
                        .revision()
                        .checked_add(2)
                        .context("actual health revision exhausted")?,
                "actual health must add one profile and one archive revision"
            );
            let epoch = self
                .current
                .record
                .personal_epoch
                .checked_add(1)
                .context("actual health personal epoch exhausted")?;
            self.verify_common(&tx, epoch, &next).await?;
            personal.verify_on(&tx).await?;
            self.owner.require_health_archive_transition()?;
            Ok::<_, anyhow::Error>(Effect {
                personal,
                identities,
                id,
                stamp,
                revision: next,
                epoch,
            })
        }
        .await;
        let result = match result {
            Ok(result) => {
                tx.commit().await?;
                result
            }
            Err(error) => {
                tx.rollback().await?;
                return Err(error);
            }
        };
        drop(conn);
        Ok(result)
    }
    async fn publish(&self, effect: Effect, message: &Message) -> Result<()> {
        self.owner.require_health_archive_transition()?;
        let HeldRuntimeCurrent { owner, prior } = self.owner.read_current(&self.current, false)?;
        ensure!(
            std::ptr::eq(owner, &self.owner.storage)
                && prior.expected.state_sha256 == self.current.sha256,
            "actual health held storage differs"
        );
        let storage = HeldRuntimeCheckpointStorage::from_owner(owner);
        let stage = &owner.reserved.reservation.staging_target;
        let after = PhysicalPin::inspect(stage)?;
        ensure!(
            after.root_identity_sha256 == prior.record.staging.root_identity_sha256
                && after.main_identity_sha256 == prior.record.staging.main_identity_sha256
                && after != prior.record.staging,
            "actual health stage physical transition differs"
        );
        let mut conn = owner.db.connect()?;
        enable_archive_fk(&conn).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        let readback = async {
            self.verify_common(&tx, effect.epoch, &effect.revision)
                .await?;
            effect.personal.verify_on(&tx).await?;
            TursoArchiveRepository::verify_actual_v4_confirmed_health_on(&tx, message).await?;
            ensure!(
                IdentityAllocator::read(&tx).await? == effect.identities
                    && archive_id_clock(&tx).await? == (effect.id, effect.stamp.clone()),
                "actual health committed identity, allocator or row differs"
            );
            Ok::<_, anyhow::Error>(())
        }
        .await;
        match readback {
            Ok(()) => tx.commit().await?,
            Err(error) => {
                tx.rollback().await?;
                return Err(error);
            }
        }
        drop(conn);
        self.owner.require_health_archive_transition()?;
        ensure!(
            PhysicalPin::inspect(stage)? == after,
            "actual health committed readback changed physical files"
        );
        let mut next = prior.record.clone();
        next.health_archive = Some(HealthArchivePin {
            message_id: MESSAGE,
            wire_date: crate::telegram::entities::timestamp_to_chrono(message.date).timestamp(),
            message_sha256: sha(&serde_json::to_vec(
                &crate::telegram::entities::serialize_stored_message(message)?,
            )?),
            identity_allocator_sha256: effect.identities.digest()?,
            archive_row_id: effect.id,
            prior_control_sha256: prior.expected.state_sha256.into(),
        });
        next.previous_control_sha256 = prior.expected.state_sha256.into();
        next.previous_control_identity_sha256 = inode_pin(prior.expected.state_identity);
        next.personal_epoch = effect.epoch;
        next.revision = effect.revision;
        next.staging = after.clone();
        next.published_at = self.owner.sample_time()?;
        let published_at = next.published_at;
        let context = next.context.clone();
        let index = next.index.clone();
        let published = Arc::new(atomic_publish(
            &owner.control,
            &owner.rollout,
            storage.control_root(),
            storage.protected(),
            prior,
            next,
            || {
                storage.check_roots(&context)?;
                storage.check_index_membership()?;
                index_refresh::check_retained_indexes(&self.owner, &self.current)?;
                ensure!(
                    PhysicalPin::inspect(stage)? == after
                        && PhysicalPin::inspect(storage.index_path())? == index,
                    "actual health physical pin changed"
                );
                Ok(())
            },
            || {
                let now = self.owner.sample_time()?;
                ensure!(now >= published_at, "actual health clock moved backwards");
                Ok(now)
            },
            || Ok(()),
        )?);
        self.owner.read_current(&published, true)?;
        let mut phase = self
            .owner
            .phase
            .lock()
            .map_err(|_| anyhow::anyhow!("actual health phase poisoned"))?;
        ensure!(
            matches!(&*phase,RuntimeOwnerPhase::InFlightHealthArchive(pin) if Arc::ptr_eq(pin,&self.current)),
            "actual health phase changed after publication"
        );
        *phase = RuntimeOwnerPhase::Ready(published);
        Ok(())
    }
}
