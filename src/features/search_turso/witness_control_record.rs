//! Exact shared wire shape for the consumed control record and its
//! previously approved reservation request. No owner authority.
use super::witness_contract::{
    Binding, GenesisSource, ProposedState, digest, reserve_from_genesis,
};
use crate::db::private_owner_lock::PrivateIdentity;
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

#[derive(Deserialize)]
#[cfg_attr(test, derive(Serialize))]
#[serde(deny_unknown_fields)]
pub(crate) struct RootPin {
    pub(crate) path: PathBuf,
    pub(crate) identity: PrivateIdentity,
}

#[derive(Deserialize)]
#[cfg_attr(test, derive(Serialize))]
#[serde(deny_unknown_fields)]
pub(crate) struct Request {
    pub(crate) format: String,
    pub(crate) rollout: RootPin,
    pub(crate) rollout_lock_identity: PrivateIdentity,
    pub(crate) control: RootPin,
    pub(crate) control_lock_identity: PrivateIdentity,
    pub(crate) state_identity: PrivateIdentity,
    pub(crate) state_sha256: String,
    pub(crate) state_bytes: u64,
    pub(crate) protected: [RootPin; 2],
    pub(crate) binding: Binding,
    pub(crate) source: GenesisSource,
    pub(crate) generation: u64,
    pub(crate) nonce: String,
    pub(crate) genesis_raw: String,
    pub(crate) genesis_sha256: String,
    pub(crate) intent_raw: String,
    pub(crate) intent_sha256: String,
    pub(crate) not_before: i64,
    pub(crate) expires_at: i64,
}

// Distinct version; existing v1 State/Phase readers refuse this record.
// No fake sealed state or claimed closure/cursor/owner checkpoint.
#[derive(Serialize)]
pub(crate) struct Consumed<'a> {
    pub(crate) version: u8,
    pub(crate) format: &'static str,
    pub(crate) phase: &'static str,
    pub(crate) request_sha256: &'a str,
    pub(crate) reserved_sha256: &'a str,
    pub(crate) genesis_sha256: &'a str,
    pub(crate) intent_sha256: &'a str,
    pub(crate) binding: &'a Binding,
    pub(crate) source: &'a GenesisSource,
    pub(crate) generation: u64,
    pub(crate) nonce: &'a str,
    pub(crate) not_before: i64,
    pub(crate) expires_at: i64,
    pub(crate) consumed_at: i64,
}

/// Recompute the exact expected canonical consumed bytes from independently
/// retained request and observed start time; does not publish any state.
pub(crate) fn checked_consumed_record(
    req: &Request,
    approved_sha: &str,
    now: i64,
    consumed_at: i64,
) -> Result<(ProposedState, Vec<u8>)> {
    ensure!(
        req.format == "anatase-consume-genesis-request-v1"
            && req.not_before <= consumed_at
            && consumed_at <= now
            && now < req.expires_at,
        "consumed record freshness mismatch"
    );
    let proposal = reserve_from_genesis(
        req.genesis_raw.as_bytes(),
        &req.genesis_sha256,
        req.intent_raw.as_bytes(),
        &req.intent_sha256,
        &req.binding,
        &req.source,
        now,
    )?;
    let reserved = serde_json::to_vec(&proposal)?;
    ensure!(
        req.generation == proposal.generation()
            && req.nonce == proposal.nonce()
            && req.not_before == proposal.not_before()
            && req.expires_at == proposal.expires_at()
            && req.state_bytes == reserved.len() as u64
            && req.state_sha256 == digest(&reserved),
        "consumed reservation context mismatch"
    );
    let bytes = serde_json::to_vec(&Consumed {
        version: 2,
        format: "anatase-consumed-control-v2",
        phase: "consumed",
        request_sha256: approved_sha,
        reserved_sha256: &req.state_sha256,
        genesis_sha256: &req.genesis_sha256,
        intent_sha256: &req.intent_sha256,
        binding: &req.binding,
        source: &req.source,
        generation: req.generation,
        nonce: &req.nonce,
        not_before: req.not_before,
        expires_at: req.expires_at,
        consumed_at,
    })?;
    Ok((proposal, bytes))
}
