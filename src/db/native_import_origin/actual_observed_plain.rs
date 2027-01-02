//! One actual observed plain-text effect, only on the authored synthetic
//! mock owner and a privately bound loopback-only fake Bot API. No real
//! token, environment, outbound URL or dispatcher. Default refuses final
//! acknowledgement; separate explicit synthetic-only positive test exercises
//! the loopback final request after an independently checked local commit.
use super::*;
use std::{
    net::{Ipv4Addr, SocketAddr},
    sync::atomic::{AtomicBool, AtomicUsize},
    time::Duration,
};
use teloxide::types::Update;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::db::native_import_origin::staging_reservation::actual_prepare_entry) struct MockPlainGenesisRequest
{
    format: String,
    purpose: String,
    mock_runtime_request_path: PathBuf,
    mock_runtime_request_sha256: String,
    owner_receipt_sha256: String,
    expected_verification_sha256: String,
    source_binding_sha256: String,
    cursor_sha256: String,
    sequence_domain_sha256: String,
    loopback_port: u16,
    update_path: PathBuf,
    update_identity: PrivateIdentity,
    update_parent_identity: PrivateIdentity,
    update_sha256: String,
    effect_nonce: String,
    effect_receipt_path: PathBuf,
    effect_receipt_parent_identity: PrivateIdentity,
    #[serde(default)]
    pre_ack: Option<PreAckTarget>,
    observed_at: i64,
    expires_at: i64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PreAckTarget {
    path: PathBuf,
    parent_identity: PrivateIdentity,
    expected_final_offset: i64,
}

/// The exact new mock message is deliberately outside the authored source's
/// retained message/update/profile keys. This is not a recreated order: the
/// actual Telorite response observation is the only input to the effect.
fn authored_update() -> serde_json::Value {
    serde_json::json!({"update_id":990003,"message":{"message_id":900001,"date":1767225600,"chat":{"id":-1004242,"type":"supergroup","title":"synthetic archive fixture"},"from":{"id":7105,"is_bot":false,"first_name":"synthetic archive fixture"},"text":"синтетический архив проверка"}})
}

pub(super) struct ApprovedPlainEffect {
    pub(super) request_sha256: String,
    pub(super) update_sha256: String,
    pub(super) loopback_port: u16,
    pub(super) effect_nonce: String,
    pub(super) expires_at: i64,
    update: Update,
    receipt: ReceiptDestination,
    pre_ack: Option<(ReceiptDestination, i64)>,
    wire: serde_json::Value,
}

impl ApprovedPlainEffect {
    pub(super) fn final_offset(&self) -> Option<i64> {
        self.pre_ack.as_ref().map(|(_, offset)| *offset)
    }
}

impl MockPlainGenesisRequest {
    fn explicit_final_mode(&self) -> Result<bool> {
        match (
            self.format.as_str(),
            self.purpose.as_str(),
            self.pre_ack.as_ref(),
        ) {
            (
                "anatase-mock-runtime-plain-genesis-v1",
                "synthetic_mock_plain_one_effect_not_serving",
                None,
            ) => Ok(false),
            (
                "anatase-mock-runtime-plain-final-genesis-v1",
                "synthetic_mock_plain_one_effect_local_final_only",
                Some(_),
            ) => Ok(true),
            _ => anyhow::bail!("invalid explicit synthetic effect mode"),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn check_current(
        &self,
        approved_sha: &str,
        mock: &MockRuntimeAdmissionRequest,
        mock_sha: &str,
        intent: &MockIntent,
        runtime: &RuntimeVerificationRequest,
        admit: &AdmitGenesisRequest,
        req: &PrepareRequest,
        prior: &ConsumeRequest,
        index: &IndexRequest,
        checked: &VerifiedRuntimeOwnerContext,
        now: i64,
    ) -> Result<ApprovedPlainEffect> {
        require_authored_synthetic(prior)?;
        let verify = runtime.read_intent()?;
        ensure!(
            self.explicit_final_mode().is_ok()
                && self.mock_runtime_request_sha256 == mock_sha
                && self.owner_receipt_sha256 == runtime.owner_receipt_sha256
                && self.expected_verification_sha256 == mock.expected_verification_sha256
                && self.expected_verification_sha256 == checked.comparison_digest()?
                && self.source_binding_sha256 == req.source_binding_sha256
                && self.cursor_sha256 == hex(&checked.cursor_sha256)
                && self.sequence_domain_sha256 == intent.sequence_domain_sha256
                && valid_sha(&self.effect_nonce)
                && self.effect_nonce != prior.nonce
                && self.effect_nonce != verify.nonce
                && self.effect_nonce != intent.nonce
                && self.loopback_port >= 1024
                && self.observed_at >= intent.observed_at
                && self.observed_at <= now
                && now < self.expires_at
                && self.expires_at <= intent.expires_at
                && self
                    .expires_at
                    .checked_sub(self.observed_at)
                    .is_some_and(|n| (1..=300).contains(&n)),
            "independent mock plain effect request refused"
        );
        singleton_private_parent(
            &self.update_path,
            self.update_parent_identity,
            "plain-update.json",
        )?;
        let parent = self
            .update_path
            .parent()
            .context("missing authored update parent")?;
        let roots = [
            &prior.rollout.path,
            &prior.control.path,
            &prior.protected[0].path,
            &prior.protected[1].path,
            &index.output_root.path,
        ];
        let receipt_parent = self
            .effect_receipt_path
            .parent()
            .context("missing effect receipt parent")?;
        ensure!(
            !receipt_parent.starts_with(parent)
                && !parent.starts_with(receipt_parent)
                && self.effect_receipt_parent_identity != self.update_parent_identity,
            "effect receipt overlaps update"
        );
        if let Some(target) = &self.pre_ack {
            let pre_parent = target
                .path
                .parent()
                .context("missing pre-ACK receipt parent")?;
            for (other, identity) in [
                (parent, self.update_parent_identity),
                (receipt_parent, self.effect_receipt_parent_identity),
            ] {
                ensure!(
                    !pre_parent.starts_with(other)
                        && !other.starts_with(pre_parent)
                        && target.parent_identity != identity,
                    "pre-ACK receipt overlaps synthetic input/output"
                );
            }
        }
        for path in roots.iter().map(|p| p.as_path()).chain([
            req.prepared_receipt_path
                .parent()
                .context("prepared parent")?,
            index
                .index_receipt_path
                .parent()
                .context("index receipt parent")?,
            admit
                .poller_observation_path
                .parent()
                .context("observation parent")?,
            admit.owner_receipt_path.parent().context("owner parent")?,
            runtime
                .runtime_intent_path
                .parent()
                .context("verification intent parent")?,
            mock.mock_intent_path
                .parent()
                .context("mock intent parent")?,
        ]) {
            ensure!(
                !parent.starts_with(path)
                    && !path.starts_with(parent)
                    && PrivateIdentity::directory(path)? != self.update_parent_identity,
                "mock update root overlaps protected input"
            );
            ensure!(
                !receipt_parent.starts_with(path)
                    && !path.starts_with(receipt_parent)
                    && PrivateIdentity::directory(path)? != self.effect_receipt_parent_identity,
                "effect receipt root overlaps protected input"
            );
            if let Some(target) = &self.pre_ack {
                let pre_parent = target
                    .path
                    .parent()
                    .context("missing pre-ACK receipt parent")?;
                ensure!(
                    !pre_parent.starts_with(path)
                        && !path.starts_with(pre_parent)
                        && PrivateIdentity::directory(path)? != target.parent_identity,
                    "pre-ACK receipt root overlaps protected input"
                );
            }
        }
        let receipt = ReceiptDestination::new_named(
            &self.effect_receipt_path,
            self.effect_receipt_parent_identity,
            &[],
            "plain-effect.json",
        )?;
        let raw = read_pinned(&self.update_path, self.update_identity, &self.update_sha256)?;
        let wire: serde_json::Value = decode_pinned(&raw, &self.update_sha256)?;
        ensure!(
            wire == authored_update(),
            "only the exact authored synthetic plain update is accepted"
        );
        let update: Update = serde_json::from_value(wire.clone())?;
        let pre_ack = self
            .pre_ack
            .as_ref()
            .map(|target| {
                ensure!(
                    target.expected_final_offset == update.id.as_offset()
                        && target.expected_final_offset > 0,
                    "synthetic final descriptor differs from approved update"
                );
                Ok::<_, anyhow::Error>((
                    ReceiptDestination::new_named(
                        &target.path,
                        target.parent_identity,
                        &[],
                        "plain-commit.json",
                    )?,
                    target.expected_final_offset,
                ))
            })
            .transpose()?;
        Ok(ApprovedPlainEffect {
            request_sha256: approved_sha.into(),
            update_sha256: self.update_sha256.clone(),
            loopback_port: self.loopback_port,
            effect_nonce: self.effect_nonce.clone(),
            expires_at: self.expires_at,
            update,
            wire,
            receipt,
            pre_ack,
        })
    }
}

pub(in crate::db::native_import_origin::staging_reservation::actual_prepare_entry) async fn run_from_file(
    path: &Path,
    approved_sha: &str,
) -> Result<String> {
    run_explicit_from_file(path, approved_sha, false).await
}

pub(in crate::db::native_import_origin::staging_reservation::actual_prepare_entry) async fn run_final_from_file(
    path: &Path,
    approved_sha: &str,
) -> Result<String> {
    run_explicit_from_file(path, approved_sha, true).await
}

async fn run_explicit_from_file(
    path: &Path,
    approved_sha: &str,
    final_mode: bool,
) -> Result<String> {
    require_mock_network_none()?;
    let raw = read_private_bounded(path, 16_384)?;
    let plain: MockPlainGenesisRequest = decode_pinned(&raw, approved_sha)?;
    ensure!(
        plain.explicit_final_mode()? == final_mode,
        "invalid synthetic plain effect request"
    );
    super::admit_request(
        &plain.mock_runtime_request_path,
        &plain.mock_runtime_request_sha256,
        Some((&plain, approved_sha)),
    )
    .await
}

fn exact_initial_wire(method: &axum::http::Method, uri: &axum::http::Uri, body: &[u8]) -> bool {
    let expected =
        serde_json::json!({"offset":0,"limit":1,"timeout":0,"allowed_updates":["message"]});
    method == axum::http::Method::POST
        && uri.path() == "/bot123456:offline/GetUpdates"
        && uri.query().is_none()
        && serde_json::from_slice::<serde_json::Value>(body)
            .ok()
            .as_ref()
            == Some(&expected)
}

/// Telorite checks the same descriptor both before dispatch and on every
/// poll of that in-flight request. Such checks are not wire sends. Until the
/// actual one response is observed, permit only the same offset-zero request;
/// the mock's independent handler rejects any second actual wire request.
fn permits_current_initial(
    seen: &[teloxide::update_listeners::DurablePollRequest],
    request: teloxide::update_listeners::DurablePollRequest,
    observations: usize,
) -> bool {
    observations == 0
        && request.offset == 0
        && !request.final_ack
        && request.timeout == Some(0)
        && seen.iter().all(|previous| *previous == request)
}

fn exact_initial_then_refused_final(
    seen: &[teloxide::update_listeners::DurablePollRequest],
    final_offset: i64,
) -> bool {
    use teloxide::update_listeners::DurablePollRequest;
    let Some((last, initial)) = seen.split_last() else {
        return false;
    };
    initial.len() >= 2
        && initial.iter().all(|request| {
            *request
                == DurablePollRequest {
                    offset: 0,
                    final_ack: false,
                    timeout: Some(0),
                }
        })
        && *last
            == DurablePollRequest {
                offset: final_offset,
                final_ack: true,
                timeout: Some(0),
            }
}

fn exact_final_wire(
    method: &axum::http::Method,
    uri: &axum::http::Uri,
    body: &[u8],
    offset: i64,
) -> bool {
    let expected = serde_json::json!({"offset":offset,"limit":1,"timeout":0});
    offset > 0
        && method == axum::http::Method::POST
        && uri.path() == "/bot123456:offline/GetUpdates"
        && uri.query().is_none()
        && serde_json::from_slice::<serde_json::Value>(body)
            .ok()
            .as_ref()
            == Some(&expected)
}
fn initial_request_check(request: &teloxide::update_listeners::DurablePollRequest) -> bool {
    request.offset == 0 && !request.final_ack && request.timeout == Some(0)
}
fn final_request_check(
    request: &teloxide::update_listeners::DurablePollRequest,
    offset: i64,
) -> bool {
    offset > 0 && request.offset == offset && request.final_ack && request.timeout == Some(0)
}
fn permits_final_check(
    seen: &[teloxide::update_listeners::DurablePollRequest],
    request: teloxide::update_listeners::DurablePollRequest,
    offset: i64,
    observations: usize,
    committed: bool,
) -> bool {
    let initial = seen.iter().take_while(|r| initial_request_check(r)).count();
    committed
        && observations == 1
        && initial >= 2
        && final_request_check(&request, offset)
        && seen[initial..]
            .iter()
            .all(|r| final_request_check(r, offset))
}

/// Private in-process grant constructed only from the actual committed
/// proof; a serialized witness cannot create this or restart polling.
struct FinalGrant {
    offset: i64,
    proof_bytes: Vec<u8>,
    proof_identity: PrivateIdentity,
    authorized_checks: AtomicUsize,
}
impl FinalGrant {
    fn revalidate(&self, admission: &MockRuntimeAdmission) -> Result<()> {
        let (destination, expected) = admission
            .plain_effect
            .as_ref()
            .and_then(|effect| effect.pre_ack.as_ref())
            .context("no explicit synthetic pre-ACK destination")?;
        ensure!(*expected == self.offset, "synthetic final offset changed");
        ensure!(
            destination.require_published_exact(&self.proof_bytes)? == self.proof_identity,
            "synthetic pre-ACK witness changed"
        );
        {
            let phase = admission
                .plain_text
                .lock()
                .map_err(|_| anyhow::anyhow!("mock committed state poisoned"))?;
            match &*phase {
                MockPlainTextState::Committed { proof, .. } => ensure!(
                    proof.cursor_advance().next_serial == 1
                        && proof.cursor_advance().next_offset == self.offset,
                    "synthetic committed cursor mismatch"
                ),
                _ => anyhow::bail!("synthetic final requires committed effect"),
            }
        }
        ensure!(
            pin_closed(&admission.storage.checked.index_path)?
                == (
                    admission.storage.checked.index_identity.clone(),
                    copy_closed(&admission.storage.checked.index_files)
                ),
            "offline index physical pin changed before synthetic final"
        );
        admission.revalidate()
    }
}
async fn verify_committed_effect(admission: &MockRuntimeAdmission) -> Result<()> {
    admission.revalidate()?;
    let mut conn = admission.db().connect()?;
    conn.execute("PRAGMA foreign_keys=ON", ()).await?;
    let tx = conn
        .transaction_with_behavior(turso::transaction::TransactionBehavior::Deferred)
        .await?;
    match admission.verify_expected_plain_text_on(&tx).await {
        Ok(()) => tx.commit().await?,
        Err(error) => {
            tx.rollback().await?;
            return Err(error);
        }
    }
    drop(conn);
    ensure!(
        pin_closed(&admission.storage.checked.index_path)?
            == (
                admission.storage.checked.index_identity.clone(),
                copy_closed(&admission.storage.checked.index_files)
            ),
        "offline index physical pin changed"
    );
    admission.revalidate()
}
fn committed_effect_summary(admission: &MockRuntimeAdmission) -> Result<(serde_json::Value, i64)> {
    let phase = admission
        .plain_text
        .lock()
        .map_err(|_| anyhow::anyhow!("mock committed state poisoned"))?;
    match &*phase {
        MockPlainTextState::Committed {
            proof, stage_files, ..
        } => Ok((
            serde_json::json!({"proof":proof.effect_receipt_summary()?,"staging":stage_files}),
            proof.cursor_advance().next_offset,
        )),
        _ => anyhow::bail!("missing committed mock plain proof"),
    }
}

/// Exact wire counters are independent of the listener/receipt hook.
#[derive(Default)]
struct WireCounts {
    requests: AtomicUsize,
    accepted: AtomicUsize,
}
struct AbortServer(tokio::task::JoinHandle<std::io::Result<()>>);
impl Drop for AbortServer {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Only invoked with the in-process v3 capability which independently
/// consumed the separate plain-effect request; the gate-only command has no
/// such value. The local mock server owns the exact caller-pinned synthetic
/// update. The actual cec listener observation is not hand-constructed.
pub(in crate::db::native_import_origin::staging_reservation::actual_prepare_entry) async fn run_observed(
    admission: Arc<MockRuntimeAdmission>,
) -> Result<String> {
    use crate::db::native_import_origin::MockPlainStage as Stage;
    use axum::{
        Json, Router,
        body::Bytes,
        extract::DefaultBodyLimit,
        http::{Method, StatusCode, Uri},
    };
    use futures_util::StreamExt;
    use teloxide::{
        Bot,
        types::AllowedUpdate,
        update_listeners::{
            AdmissionUnconfirmed, AsUpdateStream, DurablePollRequest, DurablePollingError, Polling,
            RequestPermitUnconfirmed, UpdateListener,
        },
    };
    require_mock_network_none().context(Stage::LocalSetup)?;
    admission.revalidate().context(Stage::LocalSetup)?;
    let plain = admission.plain_effect.as_ref().context(Stage::LocalSetup)?;
    plain.receipt.require_empty().context(Stage::LocalSetup)?;
    let config = Arc::new(crate::config::mock_plain_archive_config().context(Stage::LocalSetup)?);
    admission
        .require_plain_text_archive_config(&config)
        .context(Stage::LocalSetup)?;
    let bind = SocketAddr::from((Ipv4Addr::LOCALHOST, plain.loopback_port));
    let listener = tokio::net::TcpListener::bind(bind)
        .await
        .context(Stage::LocalSetup)?;
    ensure!(
        listener.local_addr()? == bind,
        "mock Bot API loopback bind differs"
    );
    let counts = Arc::new(WireCounts::default());
    let wire = plain.wire.clone();
    let handler_counts = counts.clone();
    let final_grant = Arc::new(Mutex::new(None::<FinalGrant>));
    let final_received = Arc::new(AtomicBool::new(false));
    let handler_grant = final_grant.clone();
    let handler_final_received = final_received.clone();
    let handler_admission = admission.clone();
    let router=Router::new().fallback(move |method:Method,uri:Uri,body:Bytes|{
        let counts=handler_counts.clone();let wire=wire.clone();let grant=handler_grant.clone();let admission=handler_admission.clone();let final_received=handler_final_received.clone();async move {
            let ordinal=counts.requests.fetch_add(1,Ordering::AcqRel);
            if ordinal==0&&exact_initial_wire(&method,&uri,&body) {
                counts.accepted.fetch_add(1,Ordering::AcqRel);
                return (StatusCode::OK,Json(serde_json::json!({"ok":true,"result":[wire]})));
            }
            // Only the explicit pre-ACK mode can arm this in-process grant.
            // Observe acceptance at request receipt, not at response delivery.
            if ordinal==1&&counts.accepted.load(Ordering::Acquire)==1 {
                let allowed=grant.lock().ok().is_some_and(|grant|grant.as_ref().is_some_and(|proof|proof.authorized_checks.load(Ordering::Acquire)>0&&exact_final_wire(&method,&uri,&body,proof.offset)&&proof.revalidate(&admission).is_ok()));
                if allowed&&!final_received.swap(true,Ordering::AcqRel) {
                    counts.accepted.fetch_add(1,Ordering::AcqRel);
                    return (StatusCode::OK,Json(serde_json::json!({"ok":true,"result":[]})));
                }
            }
            (StatusCode::BAD_REQUEST,Json(serde_json::json!({"ok":false,"error_code":400,"description":"synthetic mock request refused"})))
        }
    }).layer(DefaultBodyLimit::max(4096));
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let mut server = AbortServer(tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(async move {
                let _ = shutdown_rx.await;
            })
            .await
    }));
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(3))
        .timeout(Duration::from_secs(5))
        .build()?;
    let bot =
        Bot::with_client("123456:offline", client).set_api_url(format!("http://{bind}/").parse()?);
    let permits = Arc::new(Mutex::new(Vec::<DurablePollRequest>::new()));
    let observed_wire = Arc::new(Mutex::new(None::<serde_json::Value>));
    let callback_failure = Arc::new(Mutex::new(None::<Stage>));
    let observations = Arc::new(AtomicUsize::new(0));
    let committed = Arc::new(AtomicBool::new(false));
    let expected_update = plain.update.clone();
    let mut polling=Polling::builder(bot).timeout(Duration::ZERO).limit(1).allowed_updates(vec![AllowedUpdate::Message]).backoff_strategy(|_|Duration::ZERO)
        .try_build_guarded_durable_observed(0,{
            let admission=admission.clone();let permits=permits.clone();let observations=observations.clone();let committed=committed.clone();let config=config.clone();let expected=expected_update.clone();let observed_wire=observed_wire.clone();let callback_failure=callback_failure.clone();
            move |observation|{let admission=admission.clone();let permits=permits.clone();let observations=observations.clone();let committed=committed.clone();let config=config.clone();let expected=expected.clone();let observed_wire=observed_wire.clone();let callback_failure=callback_failure.clone();async move {
                // The only observation comes from the actual successful response.
                let received_at=time_now().map_err(|_|AdmissionUnconfirmed)?;
                let descriptor_matches={let seen=permits.lock().map_err(|_|AdmissionUnconfirmed)?;seen.last()==Some(&observation.request())};
                if observations.fetch_add(1,Ordering::AcqRel)!=0||observation.request().offset!=0||observation.request().final_ack||observation.request().timeout!=Some(0)
                    ||!descriptor_matches
                    ||observation.ordinal()!=0||observation.ordered_update_ids()!=[expected.id]||observation.update()!=&expected{
                    if let Ok(mut stage)=callback_failure.lock() { stage.get_or_insert(Stage::Observation); }
                    return Err(AdmissionUnconfirmed);
                }
                *observed_wire.lock().map_err(|_|AdmissionUnconfirmed)?=Some(serde_json::json!({"offset":observation.request().offset,"final_ack":observation.request().final_ack,"timeout":observation.request().timeout,"ordinal":observation.ordinal(),"ordered_ids":observation.ordered_update_ids().iter().map(|id|id.0).collect::<Vec<_>>(),"update_id":observation.update().id.0,"received_at":received_at}));
                if let Err(error)=actual_cursor::apply_mock_plain_text(admission.clone(),&config,&observation,received_at).await {
                    if let Ok(mut stage)=callback_failure.lock() { stage.get_or_insert(Stage::from_error(&error,Stage::HeldClosure)); }
                    return Err(AdmissionUnconfirmed);
                }
                committed.store(true,Ordering::Release);
                Ok(())
            }}
        },{
            let admission=admission.clone();let permits=permits.clone();let observations=observations.clone();let committed=committed.clone();let final_grant=final_grant.clone();
            move |request|{let mut seen=permits.lock().map_err(|_|RequestPermitUnconfirmed)?;
                let current=permits_current_initial(&seen,request,observations.load(Ordering::Acquire));
                let final_allowed=if request.final_ack {
                    final_grant.lock().map_err(|_|RequestPermitUnconfirmed)?.as_ref().is_some_and(|grant|{
                        let allowed=permits_final_check(&seen,request,grant.offset,observations.load(Ordering::Acquire),committed.load(Ordering::Acquire))&&grant.revalidate(&admission).is_ok();
                        if allowed{grant.authorized_checks.fetch_add(1,Ordering::AcqRel);}
                        allowed
                    })
                } else {false};
                seen.push(request);
                if (current&&admission.revalidate().is_ok())||final_allowed{Ok(())}else{Err(RequestPermitUnconfirmed)}
            }
        })?;
    let stop = polling.stop_token();
    let mut stream = Box::pin(polling.as_stream());
    let observed = tokio::time::timeout(Duration::from_secs(30), stream.next()).await;
    let update = match observed {
        Ok(Some(Ok(update))) => update,
        _ => {
            let stage = callback_failure
                .lock()
                .ok()
                .and_then(|stage| *stage)
                .unwrap_or_else(|| {
                    if counts.requests.load(Ordering::Acquire) > 0
                        && counts.accepted.load(Ordering::Acquire) == 0
                    {
                        Stage::WireShape
                    } else {
                        Stage::RequestObservation
                    }
                });
            return Err(anyhow::Error::new(stage));
        }
    };
    ensure!(
        update == expected_update && committed.load(Ordering::Acquire),
        "actual mock effect not conclusively confirmed"
    );
    let mut pre_ack_summary = None;
    let pre_ack_digest = if let Some((destination, expected_offset)) = &plain.pre_ack {
        // The real semantic commit and its readback completed before the
        // actual update was yielded. Recheck all logical/physical facts and
        // persist a distinct private pre-ACK record before arming any permit.
        verify_committed_effect(&admission)
            .await
            .context(Stage::Readback)?;
        let (summary, offset) = committed_effect_summary(&admission).context(Stage::Readback)?;
        ensure!(
            offset == *expected_offset && offset == expected_update.id.as_offset() && offset > 0,
            "synthetic committed cursor differs from independently expected final"
        );
        ensure!(
            observations.load(Ordering::Acquire) == 1
                && counts.requests.load(Ordering::Acquire) == 1
                && counts.accepted.load(Ordering::Acquire) == 1,
            "synthetic pre-ACK wire census differs"
        );
        let observation = observed_wire
            .lock()
            .map_err(|_| anyhow::anyhow!("mock observation record poisoned"))?
            .clone()
            .context("missing actual observation")?;
        let pre = serde_json::to_vec(
            &serde_json::json!({"format":"anatase-synthetic-plain-commit-before-local-final-v1","control_state_sha256":admission.control_state_sha256(),"request_sha256":plain.request_sha256,"update_sha256":plain.update_sha256,"effect_nonce":plain.effect_nonce,"observation":observation,"committed":summary,"expected_synthetic_final_offset":offset,"wire_requests":1,"synthetic_final_ack_received":false,"telegram_ack":false,"owner_admitted":false,"serving":false}),
        )?;
        let digest = destination.publish(&pre).context(Stage::Publication)?;
        let identity = destination
            .require_published_exact(&pre)
            .context(Stage::Publication)?;
        let grant = FinalGrant {
            offset,
            proof_bytes: pre,
            proof_identity: identity,
            authorized_checks: AtomicUsize::new(0),
        };
        grant.revalidate(&admission).context(Stage::Readback)?;
        pre_ack_summary = Some(summary);
        *final_grant
            .lock()
            .map_err(|_| anyhow::anyhow!("mock final grant poisoned"))? = Some(grant);
        Some(digest)
    } else {
        None
    };
    // Default mode still refuses all finals. Only the separate explicitly
    // approved test mode may accept the exact committed local offset.
    stop.stop();
    if pre_ack_digest.is_some() {
        ensure!(
            tokio::time::timeout(Duration::from_secs(5), stream.next())
                .await?
                .is_none(),
            Stage::FinalNoAck
        );
    } else {
        ensure!(
            matches!(
                tokio::time::timeout(Duration::from_secs(5), stream.next()).await?,
                Some(Err(DurablePollingError::RequestPermit(_)))
            ),
            Stage::FinalNoAck
        );
    }
    ensure!(
        tokio::time::timeout(Duration::from_secs(5), stream.next())
            .await?
            .is_none(),
        Stage::FinalNoAck
    );
    drop(stream);
    drop(polling);
    let seen = permits
        .lock()
        .map_err(|_| anyhow::anyhow!("mock permits poisoned"))?
        .clone();
    let initial_checks = seen.iter().take_while(|r| initial_request_check(r)).count();
    let final_checks = seen.len() - initial_checks;
    if pre_ack_digest.is_some() {
        ensure!(
            initial_checks >= 2
                && final_checks >= 2
                && seen[initial_checks..]
                    .iter()
                    .all(|r| final_request_check(r, expected_update.id.as_offset())),
            Stage::FinalNoAck
        );
    } else {
        ensure!(
            exact_initial_then_refused_final(&seen, expected_update.id.as_offset()),
            Stage::FinalNoAck
        );
    }
    ensure!(observations.load(Ordering::Acquire) == 1, Stage::FinalNoAck);
    // Give the fake local server a bounded window to expose any inadvertent
    // second request, then drain the server task. No production listener.
    tokio::time::sleep(Duration::from_millis(100)).await;
    shutdown_tx
        .send(())
        .map_err(|_| anyhow::anyhow!("mock server stopped unexpectedly"))?;
    tokio::time::timeout(Duration::from_secs(5), &mut server.0).await???;
    let expected_wires = if pre_ack_digest.is_some() { 2 } else { 1 };
    ensure!(
        counts.requests.load(Ordering::Acquire) == expected_wires
            && counts.accepted.load(Ordering::Acquire) == expected_wires
            && final_received.load(Ordering::Acquire) == pre_ack_digest.is_some(),
        Stage::FinalNoAck
    );
    // Reverify actual committed effect after final request/stream/server
    // closure. No additional handler effect or cursor is inferred.
    verify_committed_effect(&admission)
        .await
        .context(Stage::Readback)?;
    if let Some(grant) = final_grant
        .lock()
        .map_err(|_| anyhow::anyhow!("mock final grant poisoned"))?
        .as_ref()
    {
        grant.revalidate(&admission).context(Stage::Readback)?;
        ensure!(
            grant.authorized_checks.load(Ordering::Acquire) == final_checks,
            Stage::FinalNoAck
        );
    }
    let observation = observed_wire
        .lock()
        .map_err(|_| anyhow::anyhow!("mock observation record poisoned"))?
        .take()
        .context("missing actual observation")?;
    let (committed, offset) = committed_effect_summary(&admission)?;
    let mut record = serde_json::json!({"format":"anatase-mock-observed-plain-effect-not-acked-v1","control_state_sha256":admission.control_state_sha256(),"request_sha256":plain.request_sha256,"update_sha256":plain.update_sha256,"effect_nonce":plain.effect_nonce,"loopback_port":plain.loopback_port,"observation":observation,"committed":committed,"wire_requests":counts.requests.load(Ordering::Acquire),"wire_accepted":counts.accepted.load(Ordering::Acquire),"initial_permit_checks":initial_checks,"final_positive_permit_refused":true,"index_status":"stale_not_ready","owner_admitted":false,"serving":false,"telegram_ack":false});
    if let Some(pre) = &pre_ack_digest {
        ensure!(
            pre_ack_summary.as_ref() == Some(&committed),
            "synthetic final changed committed effect"
        );
        record["format"] = serde_json::json!("anatase-mock-observed-plain-effect-local-final-v1");
        record["pre_ack_receipt_sha256"] = serde_json::json!(pre);
        record["synthetic_final_ack_received"] = serde_json::json!(true);
        record["synthetic_final_offset"] = serde_json::json!(offset);
        record["final_permit_checks"] = serde_json::json!(final_checks);
        record["final_positive_permit_refused"] = serde_json::json!(false);
    }
    let raw = serde_json::to_vec(&record)?;
    ensure!(
        pin_closed(&admission.storage.checked.index_path)?
            == (
                admission.storage.checked.index_identity.clone(),
                copy_closed(&admission.storage.checked.index_files)
            ),
        "offline index physical pin changed"
    );
    admission.revalidate()?;
    let digest = plain.receipt.publish(&raw).context(Stage::Publication)?;
    ensure!(
        pin_closed(&admission.storage.checked.index_path)?
            == (
                admission.storage.checked.index_identity.clone(),
                copy_closed(&admission.storage.checked.index_files)
            ),
        "offline index physical pin changed after effect receipt"
    );
    if let Some(grant) = final_grant
        .lock()
        .map_err(|_| anyhow::anyhow!("mock final grant poisoned"))?
        .as_ref()
    {
        grant.revalidate(&admission)?;
    }
    admission.revalidate()?;
    Ok(digest)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn synthetic_final_requires_exact_committed_cursor_and_empty_request_shape() -> Result<()> {
        use axum::http::{Method, Uri};
        use teloxide::update_listeners::DurablePollRequest;
        let initial = DurablePollRequest {
            offset: 0,
            final_ack: false,
            timeout: Some(0),
        };
        let final_positive = DurablePollRequest {
            offset: 990004,
            final_ack: true,
            timeout: Some(0),
        };
        let mut seen = vec![initial, initial];
        assert!(!permits_final_check(
            &seen,
            final_positive,
            990004,
            0,
            false
        ));
        assert!(!permits_final_check(
            &seen,
            final_positive,
            990004,
            1,
            false
        ));
        assert!(!permits_final_check(&seen, final_positive, 990005, 1, true));
        assert!(!permits_final_check(&seen, initial, 990004, 1, true));
        assert!(!permits_final_check(
            &seen,
            DurablePollRequest {
                timeout: Some(1),
                ..final_positive
            },
            990004,
            1,
            true
        ));
        assert!(permits_final_check(&seen, final_positive, 990004, 1, true));
        seen.push(final_positive);
        assert!(permits_final_check(&seen, final_positive, 990004, 1, true));
        seen.push(initial);
        assert!(!permits_final_check(&seen, final_positive, 990004, 1, true));
        let uri: Uri = "/bot123456:offline/GetUpdates".parse()?;
        let body = serde_json::json!({"offset":990004,"limit":1,"timeout":0});
        assert!(exact_final_wire(
            &Method::POST,
            &uri,
            &serde_json::to_vec(&body)?,
            990004
        ));
        assert!(!exact_final_wire(
            &Method::POST,
            &uri,
            &serde_json::to_vec(&body)?,
            990005
        ));
        assert!(!exact_final_wire(
            &Method::POST,
            &uri,
            &serde_json::to_vec(&body)?,
            0
        ));
        let mut extra = body.clone();
        extra["allowed_updates"] = serde_json::json!(["message"]);
        assert!(!exact_final_wire(
            &Method::POST,
            &uri,
            &serde_json::to_vec(&extra)?,
            990004
        ));
        Ok(())
    }

    #[test]
    fn repeated_initial_checks_are_not_multiple_wire_requests() {
        use teloxide::update_listeners::DurablePollRequest;
        let initial = DurablePollRequest {
            offset: 0,
            final_ack: false,
            timeout: Some(0),
        };
        let final_positive = DurablePollRequest {
            offset: 990004,
            final_ack: true,
            timeout: Some(0),
        };
        let mut seen = Vec::new();
        for _ in 0..4 {
            assert!(permits_current_initial(&seen, initial, 0));
            seen.push(initial);
        }
        assert!(!permits_current_initial(&seen, initial, 1));
        assert!(!permits_current_initial(&seen, final_positive, 0));
        assert!(!permits_current_initial(&seen, final_positive, 1));
        assert!(!permits_current_initial(
            &seen,
            DurablePollRequest {
                offset: 0,
                final_ack: false,
                timeout: Some(1)
            },
            0
        ));
        seen.push(final_positive);
        assert!(exact_initial_then_refused_final(&seen, 990004));
        assert!(!permits_current_initial(&seen, initial, 0));
        assert!(!exact_initial_then_refused_final(&seen, 990005));
        seen.push(final_positive);
        assert!(!exact_initial_then_refused_final(&seen, 990004));
    }

    #[test]
    fn exact_synthetic_initial_wire_only() -> Result<()> {
        use axum::http::{Method, Uri};
        let uri: Uri = "/bot123456:offline/GetUpdates".parse()?;
        let body =
            serde_json::json!({"offset":0,"limit":1,"timeout":0,"allowed_updates":["message"]});
        assert!(exact_initial_wire(
            &Method::POST,
            &uri,
            &serde_json::to_vec(&body)?
        ));
        for (field, changed) in [
            ("offset", serde_json::json!(990004)),
            ("timeout", serde_json::json!(1)),
            ("limit", serde_json::json!(2)),
            ("allowed_updates", serde_json::json!(["callback_query"])),
        ] {
            let mut other = body.clone();
            other[field] = changed;
            assert!(!exact_initial_wire(
                &Method::POST,
                &uri,
                &serde_json::to_vec(&other)?
            ));
        }
        assert!(!exact_initial_wire(
            &Method::GET,
            &uri,
            &serde_json::to_vec(&body)?
        ));
        assert!(!exact_initial_wire(
            &Method::POST,
            &"/bot123456:offline/GetUpdates?offset=0".parse()?,
            &serde_json::to_vec(&body)?
        ));
        let update: Update = serde_json::from_value(authored_update())?;
        assert_eq!(update.id.0, 990003);
        Ok(())
    }
}
