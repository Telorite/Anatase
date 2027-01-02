//! Authored synthetic first-ranked startup member only. Same real Telegram
//! request helper, two existing native reducers, separately checkpointed
//! profile and snapshot. No ordinary startup authorization or real network.
use super::*;
use crate::{
    config::Config,
    db::telegram::TursoMembershipRepository,
    features::search_turso::native_revision::{
        RevisionGate, verify_actual_mock_committed_revision_on,
    },
};
use chrono::{DateTime, Utc};
use std::{sync::Arc, time::Duration};
use teloxide::{
    Bot,
    prelude::RequesterExt,
    types::{ChatMember, ParseMode},
};
use turso::{Connection, Value, transaction::TransactionBehavior};
const USER: i64 = 7001;
const USERNAME: &str = "synthetic_member_refresh";
const FIRST: &str = "Synthetic Member";
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ActualMembershipOperation {
    Select,
    Profile,
    Snapshot,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct MemberPin {
    count: u8,
    transition: String,
    user: i64,
    observed_sha256: String,
    row_sha256: String,
    chain_sha256: String,
}
impl MemberPin {
    pub(super) fn completed_row_digest(&self) -> Option<&str> {
        (self.count == 2 && self.transition == "member_snapshot")
            .then_some(self.row_sha256.as_str())
    }

    pub(super) fn validate(&self, current: &RuntimeCheckpoint) -> Result<()> {
        ensure!(
            current.cursor.serial == 2
                && current
                    .worker
                    .as_ref()
                    .is_some_and(|p| p.is_ready() && p.validate(2).is_ok())
                && self.user == USER
                && matches!(
                    (self.count, self.transition.as_str()),
                    (1, "member_profile") | (2, "member_snapshot")
                )
                && [&self.observed_sha256, &self.row_sha256, &self.chain_sha256]
                    .into_iter()
                    .all(|v| valid_sha(v)),
            "invalid actual synthetic membership checkpoint"
        );
        Ok(())
    }
}
fn chain(
    prior: &RuntimeCheckpoint,
    control: &str,
    next: &MemberPin,
    revision: &RevisionToken,
) -> Result<String> {
    Ok(sha(&serde_json::to_vec(&(
        "anatase-actual-synthetic-member-v1",
        control,
        prior.membership.as_ref().map(|m| &m.chain_sha256),
        next.count,
        &next.transition,
        next.user,
        &next.observed_sha256,
        &next.row_sha256,
        revision,
    ))?))
}
pub(super) fn validate_successor(
    prior: &RuntimeCheckpoint,
    next: &RuntimeCheckpoint,
    control: &str,
) -> Result<()> {
    let pin = next
        .membership
        .as_ref()
        .context("missing actual member checkpoint")?;
    let revision_ok = match prior.membership.as_ref() {
        None => {
            pin.count == 1
                && pin.transition == "member_profile"
                && next.revision.advances_exact_epoch(&prior.revision)
                && next.revision.revision()
                    == prior
                        .revision
                        .revision()
                        .checked_add(1)
                        .context("member revision exhausted")?
        }
        Some(p) => {
            p.count == 1
                && p.transition == "member_profile"
                && pin.count == 2
                && pin.transition == "member_snapshot"
                && p.observed_sha256 == pin.observed_sha256
                && next.revision == prior.revision
        }
    };
    ensure!(
        revision_ok
            && next.cursor == prior.cursor
            && next.previous_cursor_sha256 == prior.previous_cursor_sha256
            && next.phase == prior.phase
            && next.personal_epoch == prior.personal_epoch
            && next.terminal_count == prior.terminal_count
            && next.latest_terminal == prior.latest_terminal
            && next.terminal_chain_sha256 == prior.terminal_chain_sha256
            && next.worker == prior.worker
            && pin.chain_sha256 == chain(prior, control, pin, &next.revision)?,
        "actual membership checkpoint changed unrelated state"
    );
    Ok(())
}
fn text(v: &str) -> Value {
    Value::Text(v.to_owned())
}
fn parsed(v: &Value) -> Result<DateTime<Utc>> {
    let Value::Text(v) = v else {
        anyhow::bail!("member timestamp type invalid")
    };
    crate::db::turso_time::parse_canonical_timestamp(v).context("member timestamp invalid")
}
async fn single(
    conn: &Connection,
    sql: &str,
    params: impl turso::IntoParams,
) -> Result<Vec<Value>> {
    let mut rows = conn.query(sql, params).await?;
    let r = rows.next().await?.context("member proof row missing")?;
    let values = (0..r.column_count())
        .map(|i| r.get_value(i))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    ensure!(rows.next().await?.is_none(), "member proof row duplicated");
    Ok(values)
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct Alias(String, String, String, String, i64);
#[derive(Debug, PartialEq)]
struct Rows {
    profile: Vec<Value>,
    aliases: Vec<Alias>,
    snapshot: Vec<Value>,
    user: Vec<Value>,
    events: Vec<Vec<Value>>,
}
#[derive(Serialize)]
enum Cell<'a> {
    Null,
    Integer(i64),
    Real(u64),
    Text(&'a str),
    Blob(&'a [u8]),
}
fn cells(v: &[Value]) -> Vec<Cell<'_>> {
    v.iter()
        .map(|v| match v {
            Value::Null => Cell::Null,
            Value::Integer(v) => Cell::Integer(*v),
            Value::Real(v) => Cell::Real(v.to_bits()),
            Value::Text(v) => Cell::Text(v),
            Value::Blob(v) => Cell::Blob(v),
        })
        .collect()
}
impl Rows {
    async fn read(conn: &Connection, chat: i64) -> Result<Self> {
        let profile = single(
            conn,
            "SELECT * FROM telegram_user_profiles WHERE telegram_user_id=?",
            (USER,),
        )
        .await?;
        let snapshot = single(
            conn,
            "SELECT * FROM telegram_chat_member_snapshots WHERE chat_id=? AND telegram_user_id=?",
            (chat, USER),
        )
        .await?;
        let user = single(
            conn,
            "SELECT * FROM telegram_chat_users WHERE chat_id=? AND telegram_user_id=?",
            (chat, USER),
        )
        .await?;
        let mut aliases = Vec::new();
        let mut rs=conn.query("SELECT username_normalized,peer_type,source,observed_at,is_active FROM telegram_username_aliases WHERE telegram_peer_id=? AND peer_type IN ('user','bot') ORDER BY username_normalized,peer_type,source",(USER,)).await?;
        while let Some(r) = rs.next().await? {
            aliases.push(Alias(r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?));
        }
        drop(rs);
        let mut events = Vec::new();
        let mut rs = conn
            .query(
                "SELECT * FROM telegram_chat_member_events WHERE chat_id=? ORDER BY id",
                (chat,),
            )
            .await?;
        while let Some(row) = rs.next().await? {
            ensure!(events.len() < 256, "authored member event bag too large");
            events.push(
                (0..row.column_count())
                    .map(|i| row.get_value(i))
                    .collect::<std::result::Result<Vec<_>, _>>()?,
            );
        }
        drop(rs);
        ensure!(
            profile.len() == 37 && snapshot.len() == 7 && user.len() == 34,
            "member proof schema width differs"
        );
        Ok(Self {
            profile,
            aliases,
            snapshot,
            user,
            events,
        })
    }
    fn sha(&self) -> Result<String> {
        Ok(sha(&serde_json::to_vec(&(
            cells(&self.profile),
            &self.aliases,
            cells(&self.snapshot),
            cells(&self.user),
            self.events.iter().map(|row| cells(row)).collect::<Vec<_>>(),
        ))?))
    }
    fn require_profile(&self, old: &Self, observed: DateTime<Utc>, m: &ChatMember) -> Result<()> {
        let clock = crate::db::turso_time::canonical_pg_timestamp(observed)?;
        ensure!(
            old.profile[0] == Value::Integer(USER)
                && old.profile[1] == text("fixturehuman")
                && old.profile[4] == Value::Integer(0)
                && parsed(&old.profile[7])? <= observed
                && parsed(&old.profile[8])? <= observed,
            "authored startup profile predecessor differs"
        );
        let mut expected = old.profile.clone();
        expected[1] = text(USERNAME);
        expected[2] = text(FIRST);
        expected[3] = Value::Null;
        expected[4] = Value::Integer(0);
        expected[5] = Value::Integer(i64::from(m.user.is_premium));
        expected[6] = text("ru");
        expected[7] = text(&clock);
        expected[8] = text(&clock);
        let mut aliases = old.aliases.clone();
        ensure!(
            !aliases
                .iter()
                .any(|a| a.0 == USERNAME && a.1 == "user" && a.2 == "user_update"),
            "unexpected prior authored refreshed alias"
        );
        for a in &mut aliases {
            a.4 = 0;
        }
        aliases.push(Alias(
            USERNAME.into(),
            "user".into(),
            "user_update".into(),
            clock,
            1,
        ));
        aliases.sort_by(|a, b| (&a.0, &a.1, &a.2).cmp(&(&b.0, &b.1, &b.2)));
        ensure!(
            self.profile == expected
                && self.aliases == aliases
                && self.snapshot == old.snapshot
                && self.user == old.user
                && self.events == old.events,
            "actual startup profile reducer changed unrelated cells"
        );
        Ok(())
    }
    fn require_snapshot(
        &self,
        old: &Self,
        observed: DateTime<Utc>,
        m: &ChatMember,
        now: i64,
    ) -> Result<()> {
        let stamp = crate::db::turso_time::canonical_pg_timestamp(observed)?;
        let mut expected = old.snapshot.clone();
        ensure!(
            old.snapshot[2] == text("member") && parsed(&old.snapshot[6])? <= observed,
            "authored member snapshot predecessor differs"
        );
        expected[2] = text("member");
        expected[3] = Value::Integer(0);
        expected[4] = Value::Integer(1);
        expected[5] = self.snapshot[5].clone();
        expected[6] = text(&stamp);
        let Value::Text(raw) = &self.snapshot[5] else {
            anyhow::bail!("invalid member snapshot JSON")
        };
        ensure!(
            serde_json::from_str::<serde_json::Value>(raw)? == serde_json::to_value(m)?,
            "actual member snapshot response differs"
        );
        let mut user = old.user.clone();
        user[12] = text("member");
        user[13] = Value::Integer(0);
        user[14] = Value::Integer(1);
        user[15] = text(&stamp);
        ensure!(
            old.user[15] == Value::Null || parsed(&old.user[15])? <= observed,
            "unexpected newer member evidence"
        );
        user[22] = self.user[22].clone();
        let written = parsed(&user[22])?;
        ensure!(
            written >= observed && written.timestamp() <= now,
            "actual member snapshot timestamp differs"
        );
        if old.user[32] == Value::Null || parsed(&old.user[32])? > observed {
            user[32] = text(&stamp);
        }
        if old.user[33] == Value::Null || parsed(&old.user[33])? < observed {
            user[33] = text(&stamp);
        }
        ensure!(
            self.snapshot == expected
                && self.user == user
                && self.profile == old.profile
                && self.aliases == old.aliases
                && self.events == old.events,
            "actual member snapshot reducer changed unrelated cells"
        );
        Ok(())
    }
}
fn response() -> serde_json::Value {
    serde_json::json!({"status":"member","user":{"id":USER,"is_bot":false,"first_name":FIRST,"username":USERNAME,"language_code":"ru"}})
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
impl InitializedRuntimeOwner {
    pub(crate) fn require_membership_transition(
        &self,
        op: ActualMembershipOperation,
    ) -> Result<()> {
        let current = {
            let phase = self
                .phase
                .lock()
                .map_err(|_| anyhow::anyhow!("member owner state poisoned"))?;
            let RuntimeOwnerPhase::InFlightMembership(actual, pin) = &*phase else {
                anyhow::bail!("actual membership operation not held")
            };
            ensure!(*actual == op, "actual membership operation differs");
            pin.clone()
        };
        let checked = self.read_current(&current, op == ActualMembershipOperation::Select);
        if checked.is_err() {
            self.poison();
        }
        checked?;
        let phase = self
            .phase
            .lock()
            .map_err(|_| anyhow::anyhow!("member owner state poisoned"))?;
        ensure!(
            matches!(&*phase,RuntimeOwnerPhase::InFlightMembership(actual,pin) if *actual==op&&Arc::ptr_eq(pin,&current)),
            "actual membership operation changed"
        );
        Ok(())
    }
    pub(crate) fn membership_floor(&self) -> Result<(i64, i64)> {
        self.revalidate_inflight()?;
        let phase = self
            .phase
            .lock()
            .map_err(|_| anyhow::anyhow!("member owner state poisoned"))?;
        ensure!(
            matches!(&*phase, RuntimeOwnerPhase::InFlightMembership(..)),
            "membership floor outside actual operation"
        );
        Ok((
            self.storage.checked.cursor_identity().chat,
            self.storage.reserved.evidence.floors.member,
        ))
    }
    pub(crate) async fn process_actual_synthetic_startup_member(
        self: &Arc<Self>,
        config: &Config,
        port: u16,
    ) -> Result<()> {
        self.verify_state_binding(config)?;
        ensure!(port > 0, "missing fixed loopback fixture port");
        let current = {
            let mut phase = self
                .phase
                .lock()
                .map_err(|_| anyhow::anyhow!("member owner state poisoned"))?;
            let RuntimeOwnerPhase::Ready(pin) = &*phase else {
                anyhow::bail!("actual startup requires idle owner")
            };
            ensure!(
                pin.record.cursor.serial == 2
                    && pin.record.membership.is_none()
                    && pin.record.worker.as_ref().is_some_and(|pin| pin.is_ready()),
                "authored membership operation budget exhausted"
            );
            let pin = pin.clone();
            *phase = RuntimeOwnerPhase::InFlightMembership(
                ActualMembershipOperation::Select,
                pin.clone(),
            );
            pin
        };
        let mut run = Run {
            owner: self.clone(),
            current,
            finished: false,
        };
        run.select(config).await?;
        // Only positive loopback socket in a checked isolated network, no
        // caller-controlled URL/token/proxy, no fallback to actual Telegram.
        self.read_current(&run.current, true)?;
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(3))
            .timeout(Duration::from_secs(5))
            .build()?;
        let bot = Bot::with_client("123456:offline", client)
            .set_api_url(format!("http://127.0.0.1:{port}/").parse()?)
            .parse_mode(ParseMode::Html);
        let member = crate::db::telegram::fetch_chat_member_snapshot(
            &bot,
            self.storage.checked.cursor_identity().chat,
            USER,
        )
        .await?;
        let expected: ChatMember = serde_json::from_value(response())?;
        ensure!(
            serde_json::to_value(&member)? == serde_json::to_value(&expected)?,
            "actual authored ranked member response differs"
        );
        let observed = DateTime::from_timestamp_micros(Utc::now().timestamp_micros())
            .context("invalid member observed time")?;
        let observation_sha = sha(&serde_json::to_vec(&(
            USER,
            &member,
            crate::db::turso_time::canonical_pg_timestamp(observed)?,
        ))?);
        self.read_current(&run.current, true)?;
        run.start_phase(ActualMembershipOperation::Profile)?;
        let profile = run
            .effect(
                config,
                &member,
                observed,
                &observation_sha,
                ActualMembershipOperation::Profile,
                None,
            )
            .await?;
        // Separate durable profile publication precedes snapshot exactly as
        // the original startup path. An abandoned observation poisons owner.
        self.read_current(&run.current, true)?;
        #[cfg(test)]
        {
            assert!(self.prepare_synthetic_observation().await.is_err());
            assert!(self.begin_actual_health_read().is_err());
            assert!(self.require_observed_transition().is_err());
        }
        run.start_phase(ActualMembershipOperation::Snapshot)?;
        run.effect(
            config,
            &member,
            observed,
            &observation_sha,
            ActualMembershipOperation::Snapshot,
            Some(&profile),
        )
        .await?;
        run.finished = true;
        Ok(())
    }
}
impl Run {
    async fn select(&mut self, config: &Config) -> Result<()> {
        self.owner
            .require_membership_transition(ActualMembershipOperation::Select)?;
        #[cfg(test)]
        {
            assert!(
                self.owner
                    .require_membership_transition(ActualMembershipOperation::Profile)
                    .is_err()
            );
            assert!(
                self.owner
                    .require_membership_transition(ActualMembershipOperation::Snapshot)
                    .is_err()
            );
            assert!(self.owner.require_worker_transition().is_err());
        }
        let revision = Arc::new(RevisionGate::open_actual_v4_owner(self.owner.clone()).await?);
        let mut conn = self.owner.db().connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        let selected = async {
            self.owner.verify_predecessor_on(&tx, &self.current).await?;
            revision.require_actual_v4_revision_on(&tx).await?;
            gemma_worker::verify_terminal_prefix(&tx, &self.current.record).await?;
            gemma_worker::verify_ready_pin_on(&tx, &self.current.record).await?;
            let users = TursoMembershipRepository::actual_v4_startup_author_ids_on(
                self.owner.clone(),
                revision,
                &tx,
                config,
            )
            .await?;
            ensure!(
                users.first() == Some(&USER)
                    && users.len() <= 250
                    && users.windows(2).all(|w| w[0] < w[1]),
                "actual ranked startup first authored user differs"
            );
            Ok::<_, anyhow::Error>(())
        }
        .await;
        match selected {
            Ok(()) => tx.commit().await?,
            Err(error) => {
                tx.rollback().await?;
                return Err(error);
            }
        }
        drop(conn);
        self.owner
            .require_membership_transition(ActualMembershipOperation::Select)?;
        let mut phase = self
            .owner
            .phase
            .lock()
            .map_err(|_| anyhow::anyhow!("member owner state poisoned"))?;
        ensure!(
            matches!(&*phase,RuntimeOwnerPhase::InFlightMembership(ActualMembershipOperation::Select,p) if Arc::ptr_eq(p,&self.current)),
            "actual member selection changed"
        );
        *phase = RuntimeOwnerPhase::AwaitingMemberObservation(self.current.clone());
        Ok(())
    }
    fn start_phase(&self, op: ActualMembershipOperation) -> Result<()> {
        let mut phase = self
            .owner
            .phase
            .lock()
            .map_err(|_| anyhow::anyhow!("member owner state poisoned"))?;
        let valid = match (&*phase, op) {
            (
                RuntimeOwnerPhase::AwaitingMemberObservation(p),
                ActualMembershipOperation::Profile,
            )
            | (RuntimeOwnerPhase::AwaitingMemberSnapshot(p), ActualMembershipOperation::Snapshot) => {
                Arc::ptr_eq(p, &self.current)
            }
            _ => false,
        };
        ensure!(valid, "actual retained member observation changed");
        *phase = RuntimeOwnerPhase::InFlightMembership(op, self.current.clone());
        Ok(())
    }
    async fn effect(
        &mut self,
        config: &Config,
        member: &ChatMember,
        observed: DateTime<Utc>,
        observation_sha: &str,
        op: ActualMembershipOperation,
        profile: Option<&Rows>,
    ) -> Result<Rows> {
        self.owner.require_membership_transition(op)?;
        #[cfg(test)]
        {
            assert!(self.owner.require_observed_transition().is_err());
            assert!(self.owner.require_worker_transition().is_err());
            assert!(
                self.owner
                    .require_membership_transition(ActualMembershipOperation::Select)
                    .is_err()
            );
        }
        let held = self.owner.read_current(&self.current, true)?;
        let chat = self.owner.storage.checked.cursor_identity().chat;
        let revision = Arc::new(RevisionGate::open_actual_v4_owner(self.owner.clone()).await?);
        let mut conn = self.owner.db().connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        let effect = async {
            self.owner.verify_predecessor_on(&tx, &self.current).await?;
            gemma_worker::verify_terminal_prefix(&tx, &self.current.record).await?;
            gemma_worker::verify_ready_pin_on(&tx, &self.current.record).await?;
            let before = Rows::read(&tx, chat).await?;
            let token = match op {
                ActualMembershipOperation::Profile => {
                    ensure!(profile.is_none(), "unexpected retained profile");
                    TursoMembershipRepository::observe_actual_v4_ranked_profile_on(
                        self.owner.clone(),
                        revision.clone(),
                        &tx,
                        USER,
                        member,
                        observed,
                        config,
                    )
                    .await?;
                    revision.actual_v4_effect_revision_on(&tx).await?
                }
                ActualMembershipOperation::Snapshot => {
                    ensure!(
                        profile == Some(&before),
                        "retained actual profile changed before snapshot"
                    );
                    TursoMembershipRepository::save_actual_v4_ranked_member_on(
                        self.owner.clone(),
                        revision.clone(),
                        &tx,
                        USER,
                        member,
                        observed,
                        config,
                    )
                    .await?;
                    verify_actual_mock_committed_revision_on(&tx, &self.current.record.revision)
                        .await?;
                    self.current.record.revision.clone()
                }
                ActualMembershipOperation::Select => {
                    anyhow::bail!("read-only member selection cannot mutate")
                }
            };
            let after = Rows::read(&tx, chat).await?;
            match op {
                ActualMembershipOperation::Profile => {
                    after.require_profile(&before, observed, member)?;
                    ensure!(
                        token.revision()
                            == self
                                .current
                                .record
                                .revision
                                .revision()
                                .checked_add(1)
                                .context("member revision exhausted")?,
                        "actual profile revision delta differs"
                    );
                }
                ActualMembershipOperation::Snapshot => {
                    after.require_snapshot(&before, observed, member, self.owner.sample_time()?)?
                }
                _ => anyhow::bail!("selection cannot mutate"),
            }
            self.owner.verify_predecessor_on(&tx, &self.current).await?;
            gemma_worker::verify_terminal_prefix(&tx, &self.current.record).await?;
            gemma_worker::verify_ready_pin_on(&tx, &self.current.record).await?;
            self.owner.require_membership_transition(op)?;
            Ok::<_, anyhow::Error>((after, token))
        }
        .await;
        let (after, token) = match effect {
            Ok(effect) => {
                tx.commit().await?;
                effect
            }
            Err(error) => {
                tx.rollback().await?;
                return Err(error);
            }
        };
        drop(conn);
        let next = Arc::new(
            self.publish(held, &after, token, observation_sha, op)
                .await?,
        );
        self.owner.read_current(&next, true)?;
        {
            let mut phase = self
                .owner
                .phase
                .lock()
                .map_err(|_| anyhow::anyhow!("member owner state poisoned"))?;
            ensure!(
                matches!(&*phase,RuntimeOwnerPhase::InFlightMembership(actual,p) if *actual==op&&Arc::ptr_eq(p,&self.current)),
                "actual member phase changed after publication"
            );
            *phase = if op == ActualMembershipOperation::Profile {
                RuntimeOwnerPhase::AwaitingMemberSnapshot(next.clone())
            } else {
                RuntimeOwnerPhase::Ready(next.clone())
            };
        }
        self.current = next;
        Ok(after)
    }
    async fn publish(
        &self,
        held: HeldRuntimeCurrent<'_, '_>,
        row: &Rows,
        revision: RevisionToken,
        observation_sha: &str,
        op: ActualMembershipOperation,
    ) -> Result<PublishedCurrent> {
        let HeldRuntimeCurrent { owner, prior } = held;
        ensure!(
            std::ptr::eq(owner, &self.owner.storage)
                && prior.expected.state_sha256 == self.current.sha256,
            "actual member held storage differs"
        );
        self.owner.require_membership_transition(op)?;
        let storage = HeldRuntimeCheckpointStorage::from_owner(owner);
        let ctx = &prior.record.context;
        storage.check_roots(ctx)?;
        let stage_path = &owner.reserved.reservation.staging_target;
        let after = PhysicalPin::inspect(stage_path)?;
        ensure!(
            after.root_identity_sha256 == prior.record.staging.root_identity_sha256
                && after.main_identity_sha256 == prior.record.staging.main_identity_sha256
                && after != prior.record.staging,
            "actual member physical transition differs"
        );
        let chat = owner.checked.cursor_identity().chat;
        let mut conn = owner.db.connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        let check = async {
            self.owner.verify_predecessor_on(&tx, &self.current).await?;
            verify_actual_mock_committed_revision_on(&tx, &revision).await?;
            ensure!(
                &Rows::read(&tx, chat).await? == row,
                "actual committed member readback differs"
            );
            gemma_worker::verify_terminal_prefix(&tx, &self.current.record).await?;
            gemma_worker::verify_ready_pin_on(&tx, &self.current.record).await?;
            Ok::<_, anyhow::Error>(())
        }
        .await;
        match check {
            Ok(()) => tx.commit().await?,
            Err(error) => {
                tx.rollback().await?;
                return Err(error);
            }
        }
        drop(conn);
        self.owner.require_membership_transition(op)?;
        let (count, transition) = match op {
            ActualMembershipOperation::Profile => (1, "member_profile"),
            ActualMembershipOperation::Snapshot => (2, "member_snapshot"),
            _ => anyhow::bail!("selection checkpoint refused"),
        };
        let mut next = prior.record.clone();
        let mut pin = MemberPin {
            count,
            transition: transition.into(),
            user: USER,
            observed_sha256: observation_sha.into(),
            row_sha256: row.sha()?,
            chain_sha256: String::new(),
        };
        pin.chain_sha256 = chain(&prior.record, prior.expected.state_sha256, &pin, &revision)?;
        next.membership = Some(pin);
        next.previous_control_sha256 = prior.expected.state_sha256.into();
        next.previous_control_identity_sha256 = inode_pin(prior.expected.state_identity);
        next.revision = revision;
        next.staging = after.clone();
        next.refreshed_index = index_refresh::stale(&prior.record.refreshed_index);
        next.published_at = self.owner.sample_time()?;
        let published_at = next.published_at;
        let index = next.index.clone();
        let context = ctx.clone();
        atomic_publish(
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
                    PhysicalPin::inspect(stage_path)? == after
                        && PhysicalPin::inspect(storage.index_path())? == index,
                    "actual committed member physical pin changed"
                );
                Ok(())
            },
            || {
                let now = self.owner.sample_time()?;
                ensure!(now >= published_at, "actual member clock moved backwards");
                Ok(now)
            },
            || Ok(()),
        )
    }
}

/// The prior receipt's exact full digest and its immutable membership
/// subset. Used by the separately typed profile successor, not a way to
/// adopt unrelated current profile changes or rewrite the old receipt.
pub(super) async fn member_digests_on(conn: &Connection, chat: i64) -> Result<(String, String)> {
    let rows = Rows::read(conn, chat).await?;
    let subset = sha(&serde_json::to_vec(&(
        cells(&rows.snapshot),
        cells(&rows.user),
        rows.events.iter().map(|r| cells(r)).collect::<Vec<_>>(),
    ))?);
    Ok((rows.sha()?, subset))
}
/// Verify exact published actual member/profile/snapshot proof when present.
pub(super) async fn verify_member_pin_on(
    conn: &Connection,
    current: &RuntimeCheckpoint,
) -> Result<()> {
    if let Some(member) = &current.membership {
        let expected = member
            .completed_row_digest()
            .context("missing completed member proof")?;
        if current.profile_refresh.is_some() {
            profile_worker::verify_profile_pin_on(conn, current).await?;
        } else {
            ensure!(
                Rows::read(conn, current.context.binding.chat)
                    .await?
                    .sha()?
                    == expected,
                "actual current published member proof differs"
            );
        }
    }
    Ok(())
}
