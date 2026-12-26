//! T08: Production Wasmi 2.0.6 + `djs.wasm` trigger runner integrated with
//! Anatase's `NormalizedEvent`, `ScopePolicy`, `RuleAction`, and `RuleStore`.

pub mod ast;
pub mod host;
pub mod ops;
pub mod reader;
pub mod value;
pub mod wire;

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use serde_json::Value;

use crate::features::rules::{
    plan::{Grant, NormalizedEvent, RuleAction, ScopePolicy},
    registry::fold_text,
    store::RuleStore,
};

use ast::ParsedTrigger;
use host::{AdvanceOutcome, HostError, ModuleHandle, Sandbox, SandboxOptions};
use sha2::{Digest, Sha256};
use value::Value as JsValue;
pub type SharedEngine = Arc<ModuleHandle>;
/// Actual invocations, excluding publication-time compilation probes.
pub fn starts(engine: &SharedEngine) -> u64 {
    engine.starts.load(std::sync::atomic::Ordering::Relaxed)
}
static VM_SLOTS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(4);
#[cfg(test)]
pub(super) async fn hold_vm_capacity_for_test() -> tokio::sync::SemaphorePermit<'static> {
    VM_SLOTS.acquire_many(4).await.expect("VM slots open")
}

/// Limits enforced on every `*.trigger.ts` execution.
#[derive(Clone, Debug)]
pub struct TriggerLimits {
    pub max_fuel: u32,
    pub guest_memory_bytes: usize,
    pub host_memory_bytes: usize,
    pub deadline: Duration,
    pub max_state_reads: usize,
    pub max_actions: usize,
}

impl Default for TriggerLimits {
    fn default() -> Self {
        Self {
            max_fuel: 1_000_000,
            guest_memory_bytes: 32 * 1024 * 1024,
            host_memory_bytes: 48 * 1024 * 1024,
            deadline: Duration::from_millis(500),
            max_state_reads: 32,
            max_actions: 32,
        }
    }
}

/// Result of running one validated `*.trigger.ts` rule.
#[derive(Clone, Debug)]
pub struct TriggerRunOutput {
    pub actions: Vec<RuleAction>,
    pub read_set: Vec<(String, i64)>,
    pub fuel_used: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TriggerRunError {
    PermissionDenied(Grant),
    DisabledOrUnconfirmed,
    LimitExceeded(String),
    /// Global admission is transient; do not classify a script as rejected.
    VmBusy,
    InvalidAction(String),
    Vm(String),
    Storage,
}

impl std::fmt::Display for TriggerRunError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::PermissionDenied(g) => write!(f, "denied {}", g.as_str()),
            Self::DisabledOrUnconfirmed => f.write_str("scope disabled or admin unconfirmed"),
            Self::VmBusy => f.write_str("VM admission temporarily busy"),
            Self::LimitExceeded(msg) => write!(f, "limit exceeded: {msg}"),
            Self::InvalidAction(msg) => write!(f, "invalid action: {msg}"),
            Self::Storage => f.write_str("host read failed"),
            Self::Vm(msg) => write!(f, "vm error: {msg}"),
        }
    }
}

impl std::error::Error for TriggerRunError {}

/// Loads and caches the compiled `djs.wasm` engine once per process.
pub fn load_engine_from_path(path: &str) -> Result<SharedEngine, String> {
    use std::io::Read;
    let mut bytes = Vec::new();
    std::fs::File::open(path)
        .and_then(|f| f.take(1_168_287).read_to_end(&mut bytes))
        .map_err(|_| "could not read djs.wasm")?;
    if super::loader::hex_lower(&Sha256::digest(&bytes))
        != "92f779fe54042d253f8557600ce5838038f39b426c0c99a30fbd0b1e9960664e"
    {
        return Err("expected djs 0.3.1 ABI 18".into());
    }
    ModuleHandle::load(bytes, true)
        .map(Arc::new)
        .map_err(|_| "failed to compile djs.wasm".into())
}

fn event_to_js(event: &NormalizedEvent) -> JsValue {
    let mut map = BTreeMap::<String, JsValue>::new();
    let kind = match event.event_kind.as_str() {
        "message.created" => "message",
        "message.edited" => "edit",
        "member.joined" => "join",
        "member.left" => "leave",
        "reaction.changed" => "reaction",
        "timer.fired" => "timer",
        other => other,
    };
    map.insert("kind".into(), JsValue::Str(kind.into()));
    map.insert("chat".into(), JsValue::Str(event.chat_id.to_string()));
    map.insert(
        "user".into(),
        event
            .actor
            .clone()
            .map(JsValue::Str)
            .unwrap_or(JsValue::Null),
    );
    map.insert(
        "id".into(),
        event
            .message_id
            .map(|id| JsValue::Str(id.to_string()))
            .unwrap_or(JsValue::Null),
    );
    map.insert("at".into(), JsValue::Float(event.occurred_at as f64));
    map.insert(
        "topic".into(),
        event
            .topic_id
            .clone()
            .map(JsValue::Str)
            .unwrap_or(JsValue::Null),
    );
    map.insert(
        "admin".into(),
        JsValue::Bool(event.actor_is_admin == Some(true)),
    );
    if kind == "reaction" {
        map.insert(
            "author".into(),
            event
                .message_author
                .clone()
                .map(JsValue::Str)
                .unwrap_or(JsValue::Null),
        );
        for (name, items) in [
            ("oldReactions", &event.old_reactions),
            ("newReactions", &event.new_reactions),
        ] {
            map.insert(
                name.into(),
                JsValue::Array(items.iter().cloned().map(JsValue::Str).collect()),
            );
        }
    }
    map.insert(
        "text".into(),
        event
            .text
            .clone()
            .map(JsValue::Str)
            .unwrap_or(JsValue::Null),
    );
    map.insert(
        "replyUser".into(),
        event
            .target
            .clone()
            .map(JsValue::Str)
            .unwrap_or(JsValue::Null),
    );
    map.insert(
        "replyId".into(),
        event
            .reply_message_id
            .map(|id| JsValue::Str(id.to_string()))
            .unwrap_or(JsValue::Null),
    );
    JsValue::Object(map.into_iter().collect())
}

fn js_to_json(val: &JsValue) -> Value {
    match val {
        JsValue::Int(i) => Value::from(*i),
        JsValue::Null => Value::Null,
        JsValue::Bool(b) => Value::Bool(*b),
        JsValue::Float(n) => {
            if n.fract() == 0.0 && n.is_finite() && *n >= i64::MIN as f64 && *n <= i64::MAX as f64 {
                Value::from(*n as i64)
            } else {
                serde_json::Number::from_f64(*n)
                    .map(Value::Number)
                    .unwrap_or(Value::Null)
            }
        }
        JsValue::Str(s) => Value::String(s.clone()),
        JsValue::Array(items) => Value::Array(items.iter().map(js_to_json).collect()),
        JsValue::Object(map) => Value::Object(
            map.iter()
                .map(|(k, v)| (k.clone(), js_to_json(v)))
                .collect(),
        ),
        _ => Value::Null,
    }
}

fn json_to_js(val: &Value) -> JsValue {
    match val {
        Value::Null => JsValue::Null,
        Value::Bool(b) => JsValue::Bool(*b),
        Value::Number(n) => JsValue::Float(n.as_f64().unwrap_or(0.0)),
        Value::String(s) => JsValue::Str(s.clone()),
        Value::Array(items) => JsValue::Array(items.iter().map(json_to_js).collect()),
        Value::Object(map) => JsValue::Object(
            map.iter()
                .map(|(k, v)| (k.clone(), json_to_js(v)))
                .collect(),
        ),
    }
}

/// Validates and converts the raw JS array returned by a trigger callback into
/// typed [`RuleAction`]s. Rejects unknown ops, extra arguments, undeclared
/// `needs`, and denied scope grants atomically.
fn parse_js_actions(
    result: JsValue,
    trigger: &ParsedTrigger,
    policy: &ScopePolicy,
    max_actions: usize,
) -> Result<Vec<RuleAction>, TriggerRunError> {
    let JsValue::Array(items) = result else {
        return Err(TriggerRunError::InvalidAction(
            "callback must return an array".into(),
        ));
    };
    if items.len() > max_actions {
        return Err(TriggerRunError::LimitExceeded(format!(
            "returned {} actions (max {max_actions})",
            items.len()
        )));
    }
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let JsValue::Array(parts) = item else {
            return Err(TriggerRunError::InvalidAction(
                "each action must be an array".into(),
            ));
        };
        let Some(JsValue::Str(op)) = parts.first() else {
            return Err(TriggerRunError::InvalidAction(
                "action[0] must be op string".into(),
            ));
        };
        let action = match op.as_str() {
            "put" => {
                if parts.len() != 3 {
                    return Err(TriggerRunError::InvalidAction("put expects 3 items".into()));
                }
                let JsValue::Str(key) = &parts[1] else {
                    return Err(TriggerRunError::InvalidAction(
                        "put key must be string".into(),
                    ));
                };
                if key.is_empty() || key.contains("..") {
                    return Err(TriggerRunError::InvalidAction("invalid state key".into()));
                }
                if !valid_json(&parts[2], 0) {
                    return Err(TriggerRunError::InvalidAction(
                        "state must be bounded JSON".into(),
                    ));
                }
                RuleAction::StatePut {
                    key: key.clone(),
                    value: js_to_json(&parts[2]),
                }
            }
            "reply" => {
                if parts.len() != 2 {
                    return Err(TriggerRunError::InvalidAction(
                        "reply expects 2 items".into(),
                    ));
                }
                let JsValue::Str(text) = &parts[1] else {
                    return Err(TriggerRunError::InvalidAction(
                        "reply text must be string".into(),
                    ));
                };
                RuleAction::Reply { text: text.clone() }
            }
            "interaction" => {
                if parts.len() != 4 {
                    return Err(TriggerRunError::InvalidAction(
                        "interaction expects 4 items".into(),
                    ));
                }
                let (JsValue::Str(actor), JsValue::Str(verb), JsValue::Str(target)) =
                    (&parts[1], &parts[2], &parts[3])
                else {
                    return Err(TriggerRunError::InvalidAction(
                        "interaction args must be strings".into(),
                    ));
                };
                if actor == target {
                    return Err(TriggerRunError::InvalidAction(
                        "interaction actor and target must differ".into(),
                    ));
                }
                RuleAction::Interaction {
                    actor: actor.clone(),
                    verb: verb.clone(),
                    target: target.clone(),
                }
            }
            "review" => {
                if parts.len() != 2 {
                    return Err(TriggerRunError::InvalidAction(
                        "review expects 2 items".into(),
                    ));
                }
                let JsValue::Str(id_s) = &parts[1] else {
                    return Err(TriggerRunError::InvalidAction(
                        "review message_id must be string".into(),
                    ));
                };
                let message_id: i64 = id_s.parse().map_err(|_| {
                    TriggerRunError::InvalidAction("invalid review message_id".into())
                })?;
                RuleAction::Review { message_id }
            }
            "mute" => {
                if parts.len() != 3 {
                    return Err(TriggerRunError::InvalidAction(
                        "mute expects 3 items".into(),
                    ));
                }
                let (JsValue::Str(user_id), Some(sec)) = (&parts[1], parts[2].as_i64()) else {
                    return Err(TriggerRunError::InvalidAction(
                        "mute expects [user, seconds]".into(),
                    ));
                };
                if !(1..=86400).contains(&sec) {
                    return Err(TriggerRunError::InvalidAction(
                        "mute seconds must be positive".into(),
                    ));
                }
                RuleAction::Mute {
                    user_id: user_id.clone(),
                    seconds: sec,
                }
            }
            other => {
                return Err(TriggerRunError::InvalidAction(format!(
                    "unsupported action op `{other}`"
                )));
            }
        };

        let grant = action.required_grant();
        if !trigger.needs.contains(&grant) {
            return Err(TriggerRunError::PermissionDenied(grant));
        }
        if !policy.allows(grant) {
            return Err(TriggerRunError::PermissionDenied(grant));
        }
        out.push(action);
    }
    Ok(out)
}

/// Checks that every grant requested in `trigger.needs` is allowed by `policy`.
pub fn check_trigger_grants(
    trigger: &ParsedTrigger,
    policy: &ScopePolicy,
) -> Result<(), TriggerRunError> {
    if !policy.authorized() {
        return Err(TriggerRunError::DisabledOrUnconfirmed);
    }
    for grant in &trigger.needs {
        if !policy.allows(*grant) {
            return Err(TriggerRunError::PermissionDenied(*grant));
        }
    }
    Ok(())
}

fn valid_json(v: &JsValue, depth: usize) -> bool {
    if depth > 16 {
        return false;
    }
    match v {
        JsValue::Int(_) | JsValue::Null | JsValue::Bool(_) | JsValue::Str(_) => true,
        JsValue::Float(n) => n.is_finite() && n.abs() <= 9_007_199_254_740_991.,
        JsValue::Array(a) => a.iter().all(|v| valid_json(v, depth + 1)),
        JsValue::Object(a) => a.iter().all(|(_, v)| valid_json(v, depth + 1)),
        _ => false,
    }
}

fn options(trigger: &ParsedTrigger, limits: &TriggerLimits, now: i64) -> SandboxOptions {
    let mut opts = SandboxOptions {
        typescript: true,
        now_ms: now as f64 * 1000.,
        memory_limit: limits.guest_memory_bytes as u64,
        wasmi_memory_limit: Some(limits.host_memory_bytes),
        max_fuel: Some(limits.max_fuel.into()),
        fuel_slice: 10_000,
        outer_fuel_cap: Some(100_000_000),
        ..Default::default()
    };
    for (name, allowed) in [
        ("text.fold", true),
        ("state.get", trigger.needs.contains(&Grant::StateRead)),
        ("stats.count", trigger.needs.contains(&Grant::StatsRead)),
    ] {
        if allowed {
            opts.async_functions
                .push((name.into(), Arc::new(|_| Err(HostError::new("async only")))));
        }
    }
    opts
}

/// Compile the wrapped body without advancing the VM or invoking host functions.
pub fn preflight(engine: &SharedEngine, trigger: &ParsedTrigger) -> Result<(), host::SandboxError> {
    let mut opts = options(trigger, &TriggerLimits::default(), 0);
    // Compilation runs user code (registration): bound it by wall clock via
    // the guest interrupt import, the same mechanism as execution.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    opts.interrupt = Some(Arc::new(move || std::time::Instant::now() >= deadline));
    let mut sb = Sandbox::new(engine.clone(), opts)?;
    sb.begin(&trigger.runtime_source, &[("e".into(), JsValue::Null)])
}

fn vm_error(e: host::SandboxError) -> TriggerRunError {
    use host::SandboxErrorKind::*;
    match e.kind {
        // Deadline/interrupt expiry and fuel exhaustion are caller limits,
        // not guest faults; classify them so callers can tell why it stopped.
        Aborted => TriggerRunError::LimitExceeded("deadline".into()),
        Fuel => TriggerRunError::LimitExceeded("fuel".into()),
        _ => TriggerRunError::Vm(e.kind.as_str().into()),
    }
}

/// Each request owns its store. Drop it on any failed advance, cancellation or timeout.
pub async fn execute_trigger<S: RuleStore + ?Sized>(
    engine: &SharedEngine,
    trigger: &ParsedTrigger,
    store: &S,
    policy: &ScopePolicy,
    event: &NormalizedEvent,
    limits: &TriggerLimits,
) -> Result<TriggerRunOutput, TriggerRunError> {
    check_trigger_grants(trigger, policy)?;
    if (event.bot_id, event.chat_id) != (policy.bot_id, policy.chat_id)
        || trigger.on != event.event_kind
    {
        return Err(TriggerRunError::DisabledOrUnconfirmed);
    }
    let slot = VM_SLOTS
        .try_acquire()
        .map_err(|_| TriggerRunError::VmBusy)?;
    let deadline = std::time::Instant::now() + limits.deadline;
    let engine = engine.clone();
    let mut opts = options(trigger, limits, event.occurred_at);
    let mut hash = Sha256::new();
    hash.update(event.bot_id.to_le_bytes());
    hash.update(event.chat_id.to_le_bytes());
    for field in [&event.event_id, &trigger.id, &trigger.runtime_source] {
        hash.update((field.len() as u64).to_le_bytes());
        hash.update(field.as_bytes());
    }
    let seed = hash.finalize();
    opts.seed = [
        i32::from_le_bytes(seed[0..4].try_into().unwrap()),
        i32::from_le_bytes(seed[4..8].try_into().unwrap()),
    ];
    // The compile in `begin` runs guest code too: the same wall-clock
    // deadline bounds it through the guest interrupt import.
    opts.interrupt = Some(Arc::new(move || std::time::Instant::now() >= deadline));
    let code = trigger.runtime_source.clone();
    let input = event_to_js(event);
    let mut vm = tokio::task::spawn_blocking(move || {
        engine
            .starts
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut sb = Sandbox::new(engine, opts).map_err(vm_error)?;
        sb.begin(&code, &[("e".into(), input)]).map_err(vm_error)?;
        Ok::<_, TriggerRunError>((sb, slot))
    })
    .await
    .map_err(|_| TriggerRunError::Vm("compile worker".into()))??;
    let mut read_set = Vec::new();
    let mut reads = 0;
    let mut answers = Vec::new();
    loop {
        // Never resume a guest with answers from an invalidated policy.
        check_trigger_grants(trigger, policy)?;
        let (next, step) = tokio::task::spawn_blocking(move || {
            for (id, value) in answers {
                vm.0.settle(id, Ok(value)).map_err(vm_error)?;
            }
            let step = vm.0.advance_with(None, Some(deadline)).map_err(vm_error)?;
            Ok::<_, TriggerRunError>((vm, step))
        })
        .await
        .map_err(|_| TriggerRunError::Vm("execution worker".into()))??;
        vm = next;
        check_trigger_grants(trigger, policy)?;
        answers = Vec::new();
        if std::time::Instant::now() >= deadline {
            return Err(TriggerRunError::LimitExceeded("deadline".into()));
        }
        match step {
            AdvanceOutcome::Threw(e) => return Err(vm_error(e)),
            AdvanceOutcome::Done(result) | AdvanceOutcome::DoneExited(result) => {
                let actions = parse_js_actions(result, trigger, policy, limits.max_actions)?;
                super::plan::validate_targets(event, &actions)
                    .map_err(TriggerRunError::InvalidAction)?;
                return Ok(TriggerRunOutput {
                    actions,
                    read_set,
                    fuel_used: vm.0.last_run_fuel_used,
                });
            }
            AdvanceOutcome::Idle => {}
        }
        let calls = vm.0.calls();
        if calls.is_empty() {
            return Err(TriggerRunError::Vm("stalled".into()));
        }
        for call in calls {
            check_trigger_grants(trigger, policy)?;
            reads += 1;
            if reads > limits.max_state_reads {
                return Err(TriggerRunError::LimitExceeded("host reads".into()));
            }
            let value = tokio::time::timeout_at(deadline.into(), async {
                Ok(match (call.fn_name.as_str(), call.args.as_slice()) {
                    ("text.fold", [JsValue::Str(s)]) if s.len() <= 16384 => {
                        JsValue::Str(fold_text(s))
                    }
                    ("state.get", [JsValue::Str(k)])
                        if !k.is_empty()
                            && k.len() <= 256
                            && !k.contains("..")
                            && trigger.needs.contains(&Grant::StateRead) =>
                    {
                        let v = store
                            .read_state(event.bot_id, event.chat_id, &trigger.id, k)
                            .await
                            .map_err(|_| TriggerRunError::Storage)?;
                        read_set.push((k.clone(), v.version));
                        v.value.as_ref().map(json_to_js).unwrap_or(JsValue::Null)
                    }
                    ("stats.count", [n])
                        if n.as_i64() == Some(86400)
                            && trigger.needs.contains(&Grant::StatsRead) =>
                    {
                        let user = event.actor.as_deref().ok_or_else(|| {
                            TriggerRunError::InvalidAction("missing actor".into())
                        })?;
                        JsValue::from(
                            store
                                .flood_count_24h(
                                    event.bot_id,
                                    event.chat_id,
                                    user,
                                    event.occurred_at,
                                )
                                .await
                                .map_err(|_| TriggerRunError::Storage)?,
                        )
                    }
                    _ => return Err(TriggerRunError::InvalidAction("host call denied".into())),
                })
            })
            .await
            .map_err(|_| TriggerRunError::LimitExceeded("deadline".into()))??;
            // A completed host read is not permission to hand its value
            // back to a guest whose policy was replaced during that read.
            check_trigger_grants(trigger, policy)?;
            answers.push((call.id, value));
        }
    }
}

#[cfg(test)]
mod permission_snapshot_tests {
    use super::*;

    #[test]
    fn replaced_policy_refuses_even_empty_grant_trigger() {
        let script = ParsedTrigger {
            id: "synthetic".into(),
            on: "message.created".into(),
            priority: 0,
            flow: telorite_dptree::declarative::Flow::Continue,
            needs: Default::default(),
            runtime_source: String::new(),
        };
        let mut policy = ScopePolicy::new(9, -1, "17");
        policy.reconfirm_admin("17");
        let old = policy.clone();
        assert!(check_trigger_grants(&script, &old).is_ok());
        let next = policy.clone();
        policy.replace_with(next);
        assert_eq!(
            check_trigger_grants(&script, &old),
            Err(TriggerRunError::DisabledOrUnconfirmed)
        );
    }
}
