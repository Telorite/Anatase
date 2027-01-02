//! Actual authored local profile recovery and refresh. Reuses the existing
//! scoped due-page/token/reducer and bounded queue; no public startup, live
//! Telegram credentials, generic worker registration or profile route.
use super::*;
use crate::{
    config::Config,
    db::telegram::{
        UserProfileDetails,
        profile_refresh_native::{self as repo, ActualV4RefreshToken},
    },
    features::{
        search_turso::native_revision::{RevisionGate, verify_actual_mock_committed_revision_on},
        user_profiles::{enrichment, service},
    },
};
use chrono::{DateTime, Utc};
use std::{sync::Arc, time::Duration};
use teloxide::Bot;
use turso::{Connection, Value, transaction::TransactionBehavior};
const USER: i64 = 7001;
const USERNAME: &str = "synthetic_profile_refresh";
const ALIAS: &str = "synthetic_profile_alias";
const FIRST: &str = "Synthetic Enriched";
const BIO: &str = "authored profile refresh bio";
const FAILED: &str = "synthetic_profile_fetch_failed";
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ActualProfileOperation {
    Select,
    Finish,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ProfileRefreshPin {
    user: i64,
    outcome: String,
    row_sha256: String,
    allocator_sha256: String,
    old_member_row_sha256: String,
    member_subset_sha256: String,
    observation_id: Option<i64>,
    first_candidate: i64,
    prior_control_sha256: String,
}
impl ProfileRefreshPin {
    pub(super) fn validate(&self, current: &RuntimeCheckpoint) -> Result<()> {
        ensure!(
            self.user == USER
                && self.first_candidate > 0
                && current.cursor.serial == 2
                && current.worker.as_ref().is_some_and(|w| w.is_ready())
                && current
                    .membership
                    .as_ref()
                    .and_then(|m| m.completed_row_digest())
                    == Some(self.old_member_row_sha256.as_str())
                && [
                    &self.row_sha256,
                    &self.allocator_sha256,
                    &self.old_member_row_sha256,
                    &self.member_subset_sha256,
                    &self.prior_control_sha256
                ]
                .into_iter()
                .all(|v| valid_sha(v))
                && match self.outcome.as_str() {
                    "profile_ready" => self.observation_id == Some(self.first_candidate),
                    "profile_failed" => self.observation_id.is_none(),
                    _ => false,
                },
            "actual profile checkpoint invalid"
        );
        Ok(())
    }
}
pub(super) fn validate_successor(
    prior: &RuntimeCheckpoint,
    next: &RuntimeCheckpoint,
    control: &str,
) -> Result<()> {
    let pin = next
        .profile_refresh
        .as_ref()
        .context("missing actual profile successor")?;
    ensure!(
        prior.profile_refresh.is_none()
            && pin.prior_control_sha256 == control
            && prior
                .membership
                .as_ref()
                .and_then(|m| m.completed_row_digest())
                == Some(pin.old_member_row_sha256.as_str())
            && next.phase == prior.phase
            && next.cursor == prior.cursor
            && next.previous_cursor_sha256 == prior.previous_cursor_sha256
            && next.personal_epoch == prior.personal_epoch
            && next.terminal_count == prior.terminal_count
            && next.latest_terminal == prior.latest_terminal
            && next.terminal_chain_sha256 == prior.terminal_chain_sha256
            && next.worker == prior.worker
            && next.membership == prior.membership
            && next.revision.advances_exact_epoch(&prior.revision)
            && next.revision.revision()
                == prior
                    .revision
                    .revision()
                    .checked_add(1)
                    .context("profile revision exhausted")?,
        "actual profile successor changed unrelated state"
    );
    Ok(())
}
fn text(v: &str) -> Value {
    Value::Text(v.into())
}
fn number(v: i64) -> Value {
    Value::Integer(v)
}
fn stamp(v: DateTime<Utc>) -> Result<String> {
    crate::db::turso_time::canonical_pg_timestamp(v)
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
async fn bag(
    conn: &Connection,
    sql: &str,
    params: impl turso::IntoParams,
    max: usize,
) -> Result<Vec<Vec<Value>>> {
    let mut rows = conn.query(sql, params).await?;
    let mut result = Vec::new();
    while let Some(r) = rows.next().await? {
        ensure!(
            result.len() < max,
            "authored profile proof bag exceeds bound"
        );
        result.push(
            (0..r.column_count())
                .map(|i| r.get_value(i))
                .collect::<std::result::Result<Vec<_>, _>>()?,
        );
    }
    Ok(result)
}
#[derive(Debug, PartialEq)]
struct Facts {
    profile: Vec<Value>,
    aliases: Vec<Vec<Value>>,
    observations: Vec<Vec<Value>>,
}
impl Facts {
    async fn read(conn: &Connection) -> Result<Self> {
        let mut profiles = bag(
            conn,
            "SELECT * FROM telegram_user_profiles WHERE telegram_user_id=?",
            (USER,),
            1,
        )
        .await?;
        let profile = profiles.pop().context("missing actual profile")?;
        ensure!(profile.len() == 37, "actual profile row layout differs");
        let aliases=bag(conn,"SELECT username_normalized,peer_type,source,observed_at,is_active FROM telegram_username_aliases WHERE telegram_peer_id=? AND peer_type IN ('user','bot') ORDER BY username_normalized,peer_type,source",(USER,),256).await?;
        let observations = bag(
            conn,
            "SELECT * FROM telegram_profile_identity_observations ORDER BY observation_id",
            (),
            256,
        )
        .await?;
        ensure!(
            aliases.iter().all(|r| r.len() == 5) && observations.iter().all(|r| r.len() == 8),
            "actual profile proof row shapes differ"
        );
        Ok(Self {
            profile,
            aliases,
            observations,
        })
    }
    fn sha(&self) -> Result<String> {
        Ok(sha(&serde_json::to_vec(&(
            cells(&self.profile),
            self.aliases.iter().map(|r| cells(r)).collect::<Vec<_>>(),
            self.observations
                .iter()
                .map(|r| cells(r))
                .collect::<Vec<_>>(),
        ))?))
    }
    fn require_before(&self, floor: i64) -> Result<()> {
        ensure!(
            self.profile[0] == number(USER)
                && self.profile[1] == text("synthetic_member_refresh")
                && self.profile[4] == number(0)
                && self.profile[22] == Value::Null
                && self.profile[33] == Value::Null
                && self.observations.len() == 3
                && self
                    .observations
                    .last()
                    .is_some_and(|r| r[7] == number(floor - 1)),
            "authored profile due predecessor differs"
        );
        Ok(())
    }
    fn expected_success(
        before: &Self,
        details: &UserProfileDetails,
        now: DateTime<Utc>,
        floor: i64,
    ) -> Result<Self> {
        let clock = stamp(now)?;
        let mut p = before.profile.clone();
        ensure!(
            details.telegram_user_id == USER
                && details.chat_fetched
                && details.photos_fetched
                && details.username.as_deref() == Some(USERNAME)
                && details.first_name.as_deref() == Some(FIRST)
                && details.last_name.is_none()
                && details.bio.as_deref() == Some(BIO)
                && details
                    .active_usernames
                    .as_deref()
                    .is_some_and(|v| v == [ALIAS.to_owned()])
                && details.profile_photo_count == Some(0)
                && details.profile_photo_file_id.is_none()
                && details.profile_photo_file_unique_id.is_none()
                && details.personal_channel_message_count == Some(0)
                && details.personal_channel_raw_json.as_ref() == Some(&serde_json::json!([]))
                && !details.personal_channel_has_adult_links
                && details.personal_channel_fetch_error.is_none()
                && details.profile_refresh_error.is_none(),
            "actual local profile response differs from authored success"
        );
        let channel = stamp(
            details
                .personal_channel_refreshed_at
                .context("missing typed personal channel refresh")?,
        )?;
        p[1] = text(USERNAME);
        p[2] = text(FIRST);
        p[8] = text(&clock);
        p[9] = text(BIO);
        for cell in &mut p[10..18] {
            *cell = Value::Null;
        }
        p[18] = number(0);
        p[19] = Value::Null;
        p[20] = Value::Null;
        p[21] = text(&serde_json::to_string(&details.raw_json)?);
        p[22] = text(&clock);
        p[23] = Value::Null;
        for cell in &mut p[24..31] {
            *cell = Value::Null;
        }
        p[27] = number(0);
        p[31] = number(0);
        p[32] = text("[]");
        p[33] = text(&channel);
        p[34] = Value::Null;
        p[35] = number(0);
        p[36] = Value::Null;
        let mut aliases = before.aliases.clone();
        for r in &mut aliases {
            if r[1] == text("user") {
                r[4] = number(0);
            }
        }
        for name in [ALIAS, USERNAME] {
            ensure!(
                !aliases.iter().any(|r| r[0] == text(name)
                    && r[1] == text("user")
                    && r[2] == text("profile_refresh")),
                "unexpected authored prior refresh alias"
            );
            aliases.push(vec![
                text(name),
                text("user"),
                text("profile_refresh"),
                text(&clock),
                number(1),
            ]);
        }
        fn key(r: &[Value]) -> (&str, &str, &str) {
            fn s(v: &Value) -> &str {
                if let Value::Text(s) = v { s } else { "" }
            }
            (s(&r[0]), s(&r[1]), s(&r[2]))
        }
        aliases.sort_by(|a, b| key(a).cmp(&key(b)));
        let (snapshot, username, display, photo) = repo::actual_profile_observation_fields(details);
        let optional = |v: Option<String>| v.map(Value::Text).unwrap_or(Value::Null);
        let mut observations = before.observations.clone();
        ensure!(
            !observations
                .iter()
                .any(|r| r[0] == number(USER) && r[1] == text(&snapshot)),
            "authored refresh observation already exists"
        );
        observations.push(vec![
            number(USER),
            text(&snapshot),
            optional(username),
            optional(display),
            optional(photo),
            text(&clock),
            text(&clock),
            number(floor),
        ]);
        Ok(Self {
            profile: p,
            aliases,
            observations,
        })
    }
    fn require_failure(&self, before: &Self, now: DateTime<Utc>) -> Result<()> {
        let Value::Integer(failed) = before.profile[35] else {
            anyhow::bail!("invalid actual profile failure counter")
        };
        let failed = i32::try_from(failed)?;
        ensure!(failed >= 0, "invalid negative failure count");
        let mut p = before.profile.clone();
        p[23] = text(FAILED);
        p[35] = number(i64::from(
            failed
                .checked_add(1)
                .context("actual profile failure exhausted")?,
        ));
        p[36] = text(&repo::actual_profile_retry_at(now, failed)?);
        p[8] = text(&stamp(now)?);
        ensure!(
            self.profile == p
                && self.aliases == before.aliases
                && self.observations == before.observations,
            "actual failed profile retry or unrelated rows differ"
        );
        Ok(())
    }
}
async fn allocator(conn: &Connection, floor: i64, allocated: bool) -> Result<String> {
    let rows=bag(conn,"SELECT value,is_called,start,inc,min,max,cycle FROM __turso_internal_seq_anatase_profile_observation_ids",(),1).await?;
    ensure!(
        rows == [vec![
            number(floor),
            number(i64::from(allocated)),
            number(floor),
            number(1),
            number(1),
            number(i64::MAX),
            number(0)
        ]],
        "actual committed named observation allocator differs"
    );
    Ok(sha(&serde_json::to_vec(&cells(&rows[0]))?))
}
pub(super) async fn verify_profile_pin_on(
    conn: &Connection,
    current: &RuntimeCheckpoint,
) -> Result<()> {
    let pin = current
        .profile_refresh
        .as_ref()
        .context("missing actual profile pin")?;
    pin.validate(current)?;
    let (_, subset) =
        membership_worker::member_digests_on(conn, current.context.binding.chat).await?;
    ensure!(
        subset == pin.member_subset_sha256
            && Facts::read(conn).await?.sha()? == pin.row_sha256
            && allocator(conn, pin.first_candidate, pin.observation_id.is_some()).await?
                == pin.allocator_sha256,
        "actual current profile successor or retained membership subset differs"
    );
    Ok(())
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
    pub(crate) fn require_profile_transition(&self, op: ActualProfileOperation) -> Result<()> {
        let current = {
            let phase = self
                .phase
                .lock()
                .map_err(|_| anyhow::anyhow!("actual profile state poisoned"))?;
            let RuntimeOwnerPhase::InFlightProfile(actual, pin) = &*phase else {
                anyhow::bail!("actual profile operation not held")
            };
            ensure!(*actual == op, "actual profile operation differs");
            pin.clone()
        };
        let checked = self.read_current(&current, op == ActualProfileOperation::Select);
        if checked.is_err() {
            self.poison();
        }
        checked?;
        let phase = self
            .phase
            .lock()
            .map_err(|_| anyhow::anyhow!("actual profile state poisoned"))?;
        ensure!(
            matches!(&*phase,RuntimeOwnerPhase::InFlightProfile(actual,p) if *actual==op&&Arc::ptr_eq(p,&current)),
            "actual profile operation changed"
        );
        Ok(())
    }
    pub(crate) fn profile_observation_floor(&self) -> Result<(i64, i64)> {
        self.revalidate_inflight()?;
        let phase = self
            .phase
            .lock()
            .map_err(|_| anyhow::anyhow!("actual profile state poisoned"))?;
        ensure!(
            matches!(&*phase, RuntimeOwnerPhase::InFlightProfile(..)),
            "actual profile floor outside operation"
        );
        Ok((
            self.storage.checked.cursor_identity().chat,
            self.storage
                .reserved
                .evidence
                .floors
                .observation_first_candidate,
        ))
    }
    pub(crate) async fn process_actual_synthetic_profile_recovery(
        self: &Arc<Self>,
        config: &Config,
        port: u16,
    ) -> Result<bool> {
        self.verify_state_binding(config)?;
        ensure!(
            port > 0
                && !config.new_user_audit_enabled
                && !config.avatar_embeddings_enabled
                && !config.community.moderation.decision.enabled
                && config.profile_refresh_concurrency > 0,
            "actual profile fixture scope denied"
        );
        let current = {
            let mut phase = self
                .phase
                .lock()
                .map_err(|_| anyhow::anyhow!("actual profile state poisoned"))?;
            let RuntimeOwnerPhase::Ready(pin) = &*phase else {
                anyhow::bail!("actual profile requires idle owner")
            };
            ensure!(
                pin.record.profile_refresh.is_none()
                    && pin
                        .record
                        .membership
                        .as_ref()
                        .and_then(|p| p.completed_row_digest())
                        .is_some()
                    && pin.record.worker.as_ref().is_some_and(|p| p.is_ready()),
                "actual profile fixture budget or prerequisites differ"
            );
            let pin = pin.clone();
            *phase =
                RuntimeOwnerPhase::InFlightProfile(ActualProfileOperation::Select, pin.clone());
            pin
        };
        let mut run = Run {
            owner: self.clone(),
            current,
            finished: false,
        };
        let page = run.page().await?;
        let chat = self.storage.checked.cursor_identity().chat;
        let job = enrichment::actual_profile_recovery_job(chat, page).await?;
        ensure!(
            job.user() == USER && job.chat() == chat,
            "actual first due authored profile differs"
        );
        let _stripe = job.lock().await;
        let (token, before, member_digest, subset, floor) = run.begin(job.user()).await?;
        // Real shared typed Telegram fetch, outside any held write or read
        // transaction. Fixed synthetic credentials, no proxy/redirect or URL.
        self.read_current(&run.current, true)?;
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(3))
            .timeout(Duration::from_secs(5))
            .build()?;
        let bot = Bot::with_client("123456:offline", client)
            .set_api_url(format!("http://127.0.0.1:{port}/").parse()?);
        let fetched = service::fetch_selected_profile_details(&bot, job.user()).await;
        let outcome = match fetched {
            Ok(details) => {
                ensure!(
                    details.chat_fetched
                        && details.photos_fetched
                        && details.personal_channel_refreshed_at.is_some()
                        && details.profile_refresh_error.is_none()
                        && details.personal_channel_fetch_error.is_none(),
                    "actual partial profile refresh not qualified"
                );
                Some(details)
            }
            Err(e) if e.is::<service::SelectedProfileIdentityMismatch>() => return Err(e),
            Err(_) => None,
        };
        self.read_current(&run.current, true)?;
        run.start_finish()?;
        let success = outcome.is_some();
        run.effect(token, &before, &member_digest, &subset, floor, outcome)
            .await?;
        run.finished = true;
        Ok(success)
    }
}
#[cfg(test)]
impl InitializedRuntimeOwner {
    pub(crate) async fn test_profile_foreign_refusal_unchanged(
        self: &Arc<Self>,
        config: &Config,
        port: u16,
    ) -> Result<()> {
        let prior = self.phase_snapshot(false)?;
        self.check_ready(&prior)?;
        let err = self
            .process_actual_synthetic_profile_recovery(config, port)
            .await
            .err()
            .context("foreign profile unexpectedly accepted")?;
        ensure!(
            err.is::<service::SelectedProfileIdentityMismatch>(),
            "unexpected foreign profile refusal"
        );
        self.check_physical(&prior, true)?;
        let storage = HeldRuntimeCheckpointStorage::from_owner(&self.storage);
        ensure!(
            read_control_locked(
                storage.control_lock(),
                storage.control_root(),
                &storage.control_root().join("checkpoint.json"),
                &self.expected(&prior),
                storage.protected(),
                None
            )? == prior.bytes,
            "foreign profile changed current control"
        );
        ensure!(
            matches!(
                &*self
                    .phase
                    .lock()
                    .map_err(|_| anyhow::anyhow!("actual profile state poisoned"))?,
                RuntimeOwnerPhase::Poisoned
            ),
            "foreign profile did not poison retained operation"
        );
        Ok(())
    }
}

impl Run {
    async fn verify_prior(&self, tx: &turso::transaction::Transaction<'_>) -> Result<()> {
        self.owner.verify_predecessor_on(tx, &self.current).await?;
        verify_actual_mock_committed_revision_on(tx, &self.current.record.revision).await?;
        gemma_worker::verify_terminal_prefix(tx, &self.current.record).await?;
        gemma_worker::verify_ready_pin_on(tx, &self.current.record).await?;
        membership_worker::verify_member_pin_on(tx, &self.current.record).await?;
        Ok(())
    }
    async fn page(&self) -> Result<Vec<(i64, bool)>> {
        self.owner
            .require_profile_transition(ActualProfileOperation::Select)?;
        #[cfg(test)]
        {
            assert!(
                self.owner
                    .require_profile_transition(ActualProfileOperation::Finish)
                    .is_err()
            );
            assert!(self.owner.require_observed_transition().is_err());
            assert!(self.owner.require_worker_transition().is_err());
            assert!(
                self.owner
                    .require_membership_transition(crate::db::ActualMembershipOperation::Profile)
                    .is_err()
            );
        }
        let revision = RevisionGate::open_actual_v4_owner(self.owner.clone()).await?;
        let mut conn = self.owner.db().connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        let page = async {
            self.verify_prior(&tx).await?;
            let page =
                repo::actual_v4_recovery_page_on(&self.owner, &revision, &tx, 0, 256, Utc::now())
                    .await?;
            ensure!(
                page.iter().find(|(_, due)| *due).map(|(id, _)| *id) == Some(USER),
                "actual first due persisted profile differs"
            );
            self.verify_prior(&tx).await?;
            Ok::<_, anyhow::Error>(page)
        }
        .await;
        let page = match page {
            Ok(page) => {
                tx.commit().await?;
                page
            }
            Err(error) => {
                tx.rollback().await?;
                return Err(error);
            }
        };
        drop(conn);
        self.owner
            .require_profile_transition(ActualProfileOperation::Select)?;
        Ok(page)
    }
    async fn begin(&self, user: i64) -> Result<(ActualV4RefreshToken, Facts, String, String, i64)> {
        self.owner
            .require_profile_transition(ActualProfileOperation::Select)?;
        let (chat, floor) = self.owner.profile_observation_floor()?;
        let revision = RevisionGate::open_actual_v4_owner(self.owner.clone()).await?;
        let mut conn = self.owner.db().connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        let token = async {
            self.verify_prior(&tx).await?;
            let facts = Facts::read(&tx).await?;
            facts.require_before(floor)?;
            allocator(&tx, floor, false).await?;
            let (member, subset) = membership_worker::member_digests_on(&tx, chat).await?;
            let token =
                repo::begin_actual_v4_profile_on(&self.owner, &revision, &tx, user, Utc::now())
                    .await?
                    .context("actual persisted profile no longer due")?;
            ensure!(token.user() == user, "actual profile token scope differs");
            self.verify_prior(&tx).await?;
            Ok::<_, anyhow::Error>((token, facts, member, subset, floor))
        }
        .await;
        let token = match token {
            Ok(token) => {
                tx.commit().await?;
                token
            }
            Err(error) => {
                tx.rollback().await?;
                return Err(error);
            }
        };
        drop(conn);
        self.owner
            .require_profile_transition(ActualProfileOperation::Select)?;
        let mut phase = self
            .owner
            .phase
            .lock()
            .map_err(|_| anyhow::anyhow!("actual profile state poisoned"))?;
        ensure!(
            matches!(&*phase,RuntimeOwnerPhase::InFlightProfile(ActualProfileOperation::Select,p) if Arc::ptr_eq(p,&self.current)),
            "actual profile read changed"
        );
        *phase = RuntimeOwnerPhase::AwaitingProfileFetch(self.current.clone());
        Ok(token)
    }
    fn start_finish(&self) -> Result<()> {
        let mut phase = self
            .owner
            .phase
            .lock()
            .map_err(|_| anyhow::anyhow!("actual profile state poisoned"))?;
        ensure!(
            matches!(&*phase,RuntimeOwnerPhase::AwaitingProfileFetch(p) if Arc::ptr_eq(p,&self.current)),
            "actual profile observation no longer retained"
        );
        *phase = RuntimeOwnerPhase::InFlightProfile(
            ActualProfileOperation::Finish,
            self.current.clone(),
        );
        Ok(())
    }
    async fn effect(
        &mut self,
        token: ActualV4RefreshToken,
        before: &Facts,
        member_digest: &str,
        subset: &str,
        floor: i64,
        details: Option<UserProfileDetails>,
    ) -> Result<()> {
        self.owner
            .require_profile_transition(ActualProfileOperation::Finish)?;
        #[cfg(test)]
        {
            assert!(
                self.owner
                    .require_profile_transition(ActualProfileOperation::Select)
                    .is_err()
            );
            assert!(self.owner.require_observed_transition().is_err());
            assert!(self.owner.require_worker_transition().is_err());
            assert!(
                self.owner
                    .require_membership_transition(crate::db::ActualMembershipOperation::Snapshot)
                    .is_err()
            );
        }
        let held = self.owner.read_current(&self.current, true)?;
        let chat = self.owner.storage.checked.cursor_identity().chat;
        let revision = RevisionGate::open_actual_v4_owner(self.owner.clone()).await?;
        let mut conn = self.owner.db().connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        let success = details.is_some();
        let effect = async {
            self.verify_prior(&tx).await?;
            ensure!(
                &Facts::read(&tx).await? == before
                    && membership_worker::member_digests_on(&tx, chat).await?
                        == (member_digest.to_owned(), subset.to_owned()),
                "actual stale profile token predecessor differs"
            );
            allocator(&tx, floor, false).await?;
            let now = Utc::now();
            let expected = if let Some(details) = details {
                let expected = Facts::expected_success(before, &details, now, floor)?;
                repo::finish_actual_v4_profile_on(&self.owner, &revision, &tx, token, details, now)
                    .await?;
                Some(expected)
            } else {
                repo::fail_actual_v4_profile_on(&self.owner, &revision, &tx, token, FAILED, now)
                    .await?;
                None
            };
            let after = Facts::read(&tx).await?;
            if let Some(expected) = expected {
                ensure!(
                    after == expected,
                    "actual profile, alias or allocated observation delta differs"
                );
            } else {
                after.require_failure(before, now)?;
            }
            let (_, actual_subset) = membership_worker::member_digests_on(&tx, chat).await?;
            ensure!(
                actual_subset == subset,
                "actual profile refresh changed retained member subset"
            );
            self.owner.verify_predecessor_on(&tx, &self.current).await?;
            gemma_worker::verify_terminal_prefix(&tx, &self.current.record).await?;
            gemma_worker::verify_ready_pin_on(&tx, &self.current.record).await?;
            let next = revision.actual_v4_effect_revision_on(&tx).await?;
            ensure!(
                next.revision()
                    == self
                        .current
                        .record
                        .revision
                        .revision()
                        .checked_add(1)
                        .context("actual profile revision exhausted")?,
                "actual profile mutation revision delta differs"
            );
            self.owner
                .require_profile_transition(ActualProfileOperation::Finish)?;
            Ok::<_, anyhow::Error>((after, next))
        }
        .await;
        let (after, revision) = match effect {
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
            self.publish(
                held,
                &after,
                revision,
                member_digest,
                subset,
                floor,
                success,
            )
            .await?,
        );
        self.owner.read_current(&next, true)?;
        {
            let mut phase = self
                .owner
                .phase
                .lock()
                .map_err(|_| anyhow::anyhow!("actual profile state poisoned"))?;
            ensure!(
                matches!(&*phase,RuntimeOwnerPhase::InFlightProfile(ActualProfileOperation::Finish,p) if Arc::ptr_eq(p,&self.current)),
                "actual profile phase changed after publication"
            );
            *phase = RuntimeOwnerPhase::Ready(next.clone());
        }
        self.current = next;
        Ok(())
    }
    async fn publish(
        &self,
        held: HeldRuntimeCurrent<'_, '_>,
        facts: &Facts,
        revision: RevisionToken,
        member_digest: &str,
        subset: &str,
        floor: i64,
        success: bool,
    ) -> Result<PublishedCurrent> {
        let HeldRuntimeCurrent { owner, prior } = held;
        ensure!(
            std::ptr::eq(owner, &self.owner.storage)
                && prior.expected.state_sha256 == self.current.sha256,
            "actual profile held storage differs"
        );
        self.owner
            .require_profile_transition(ActualProfileOperation::Finish)?;
        let storage = HeldRuntimeCheckpointStorage::from_owner(owner);
        let ctx = &prior.record.context;
        storage.check_roots(ctx)?;
        let stage_path = &owner.reserved.reservation.staging_target;
        let after = PhysicalPin::inspect(stage_path)?;
        ensure!(
            after.root_identity_sha256 == prior.record.staging.root_identity_sha256
                && after.main_identity_sha256 == prior.record.staging.main_identity_sha256
                && after != prior.record.staging,
            "actual profile physical transition differs"
        );
        let chat = owner.checked.cursor_identity().chat;
        let mut conn = owner.db.connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        let checked = async {
            self.owner.verify_predecessor_on(&tx, &self.current).await?;
            verify_actual_mock_committed_revision_on(&tx, &revision).await?;
            let (_, actual_subset) = membership_worker::member_digests_on(&tx, chat).await?;
            ensure!(
                &Facts::read(&tx).await? == facts && actual_subset == subset,
                "actual profile committed readback changed"
            );
            gemma_worker::verify_terminal_prefix(&tx, &self.current.record).await?;
            gemma_worker::verify_ready_pin_on(&tx, &self.current.record).await?;
            allocator(&tx, floor, success).await
        }
        .await;
        let seq = match checked {
            Ok(seq) => {
                tx.commit().await?;
                seq
            }
            Err(error) => {
                tx.rollback().await?;
                return Err(error);
            }
        };
        drop(conn);
        self.owner
            .require_profile_transition(ActualProfileOperation::Finish)?;
        let mut next = prior.record.clone();
        next.profile_refresh = Some(ProfileRefreshPin {
            user: USER,
            outcome: if success {
                "profile_ready"
            } else {
                "profile_failed"
            }
            .into(),
            row_sha256: facts.sha()?,
            allocator_sha256: seq,
            old_member_row_sha256: member_digest.into(),
            member_subset_sha256: subset.into(),
            observation_id: success.then_some(floor),
            first_candidate: floor,
            prior_control_sha256: prior.expected.state_sha256.into(),
        });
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
                    "actual profile physical pin changed"
                );
                Ok(())
            },
            || {
                let now = self.owner.sample_time()?;
                ensure!(now >= published_at, "actual profile clock moved backwards");
                Ok(now)
            },
            || Ok(()),
        )
    }
}
