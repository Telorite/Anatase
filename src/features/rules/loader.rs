//! T07: Local-directory rule loader, hot-reload via `telorite-dptree`
//! (`Handler::reloadable`), sequential per-scope revision builder,
//! persistent accepted revision recovery, and dry-run preview.
//!
//! Lifecycle rules (Section 4):
//! - One stable `reloadable` route entry per `(bot_id, chat_id)` scope.
//! - Content-hash diffing: unchanged directories do not bump revisions.
//! - Atomic rename writes, duplicate bursts, and missed watcher events are
//!   handled by combining `notify` watching with explicit `rescan()` calls.
//! - Unreadable directory is NOT treated as deletion (active set preserved).
//! - Any error in any file rejects the whole revision and leaves the active
//!   set untouched; on startup with a broken disk directory, the last
//!   accepted revision from the store is restored.
//! - Rollback pins the chosen revision until explicitly unpinned.

use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use telorite_dptree::{
    Handler, ReloadHandle,
    declarative::{CompiledRule, Condition, Flow, RuleSpec, args, parse_rule_set_json},
    di::DependencyMap,
};
use tokio::sync::Mutex as AsyncMutex;

use super::{
    governance::{InvertedConditionWarning, detect_inverted_fold_warnings},
    plan::{CommitOutcome, NormalizedEvent, RuleAction, RuleError, ScopePolicy},
    plan::{Grant, PlanRejection},
    registry::{RuleReadContext, build_registry},
    store::{
        AuditEntry, CommitRequest, DryRunOverlay, MAX_CONFLICT_RETRIES, RuleStore, StoreError,
    },
};

/// Diagnostic error from loading/checking a rule directory.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LoadError {
    pub file: String,
    pub line: Option<usize>,
    pub column: Option<usize>,
    pub kind: String,
    pub message: String,
}

impl std::fmt::Display for LoadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match (self.line, self.column) {
            (Some(l), Some(c)) => write!(
                f,
                "{}:{}:{}: [{}] {}",
                self.file, l, c, self.kind, self.message
            ),
            _ => write!(f, "{}: [{}] {}", self.file, self.kind, self.message),
        }
    }
}

impl std::error::Error for LoadError {}

/// Status snapshot returned by `ScopeRuleRouter::status()`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct RouterStatus {
    pub bot_id: i64,
    pub chat_id: i64,
    pub active_revision: i64,
    pub content_hash: String,
    pub rule_count: usize,
    pub pinned: bool,
    pub last_error: Option<LoadError>,
}

/// Result of dry-running a rule set on one synthetic event (no DB writes, no sends).
#[derive(Clone, Debug, Serialize)]
pub struct PreviewResult {
    pub actor: Option<String>,
    pub target: Option<String>,
    pub matched_rules: Vec<String>,
    pub planned_actions: Vec<Value>,
    pub state_diff: Value,
    pub cooldown_seconds: BTreeMap<String, i64>,
    pub inverted_warnings: Vec<InvertedConditionWarning>,
    pub traces: BTreeMap<String, Vec<String>>,
}

/// Shared execution request passed into the stable `reloadable` route.
#[derive(Clone)]
pub struct ActiveSnapshot(pub Arc<LoadedRevision>);

pub(super) fn hex_lower(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        s.push(HEX[(b >> 4) as usize] as char);
        s.push(HEX[(b & 0xf) as usize] as char);
    }
    s
}

type Sources = BTreeMap<String, String>;
#[cfg(feature = "rules-djs")]
use super::djs::{self, ast::ParsedTrigger};
#[cfg(feature = "rules-djs")]
type Engine = Option<djs::SharedEngine>;
#[cfg(not(feature = "rules-djs"))]
type Engine = ();

fn error(file: &str, kind: &str, message: impl ToString) -> LoadError {
    LoadError {
        file: file.into(),
        kind: kind.into(),
        message: message.to_string(),
        line: None,
        column: None,
    }
}
fn storage(_: StoreError) -> LoadError {
    error("", "store", "revision operation failed")
}

fn scan(dir: &Path) -> Result<Sources, LoadError> {
    use std::io::Read;
    let io = |e: std::io::Error| error(&dir.display().to_string(), "io", e.kind());
    let mut files = Sources::new();
    let mut total = 0;
    for entry in std::fs::read_dir(dir).map_err(io)? {
        let entry = entry.map_err(io)?;
        let name = entry
            .file_name()
            .into_string()
            .map_err(|_| error("", "io", "invalid filename"))?;
        if !name.ends_with(".rule.json") && !name.ends_with(".trigger.ts") {
            continue;
        }
        if !entry.file_type().map_err(io)?.is_file() {
            return Err(error(&name, "io", "expected regular file"));
        }
        let mut text = String::new();
        std::fs::File::open(entry.path())
            .map_err(io)?
            .take(1024 * 1024 + 1)
            .read_to_string(&mut text)
            .map_err(io)?;
        total += text.len();
        if text.len() > 1024 * 1024 || total > 8 * 1024 * 1024 || files.len() >= 1024 {
            return Err(error(&name, "limit", "source budget exceeded"));
        }
        files.insert(name, text);
    }
    Ok(files)
}

#[derive(Default)]
struct Inputs {
    keys: Vec<telorite_dptree::declarative::RefOrLiteral>,
    flood: bool,
    inverted_fold: bool,
    topic: Option<String>,
    commands: BTreeSet<String>,
}
impl Inputs {
    fn collect(&mut self, c: &Condition, required: bool, negated: bool) {
        match c {
            Condition::All(v) => {
                for c in v {
                    self.collect(c, required, negated)
                }
            }
            Condition::Any(v) => {
                for c in v {
                    self.collect(c, false, negated)
                }
            }
            Condition::Not(c) => self.collect(c, false, !negated),
            Condition::Op(call) => match call.op.as_str() {
                "cooldown.ready" => {
                    if let Some(key) = call.args.get("key").and_then(Value::as_str) {
                        self.keys.push(args::ref_or_literal(key));
                    }
                }
                "flood.exceeds" => self.flood = true,
                "text.fold_contains" if negated => self.inverted_fold = true,
                "topic.eq" if required => {
                    self.topic = call
                        .args
                        .get("value")
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                }
                "text.command" if required => {
                    if let Some(list) = call.args.get("one_of").and_then(Value::as_array) {
                        self.commands.extend(
                            list.iter()
                                .filter_map(Value::as_str)
                                .map(|s| s.trim().to_lowercase()),
                        );
                    }
                }
                _ => {}
            },
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NativeFile {
    v: u8,
    native: super::scenarios::Preset,
    priority: Option<i64>,
}

enum Program {
    Native(super::scenarios::Preset),
    Json(Box<CompiledRule<RuleAction, RuleError>>, Inputs),
    #[cfg(feature = "rules-djs")]
    Script(ParsedTrigger, djs::SharedEngine),
}
struct Entry {
    id: String,
    priority: i64,
    flow: Flow,
    needs: BTreeSet<Grant>,
    program: Program,
}
/// Each position belongs to exactly one bucket for any given input. Index
/// only mandatory conjuncts: indexing a branch under `any` or `not` is unsound.
#[derive(Default)]
struct EventIndex {
    entries: Vec<Entry>,
    always: Vec<usize>,
    topics: BTreeMap<String, Vec<usize>>,
    commands: BTreeMap<String, Vec<usize>>,
}
impl EventIndex {
    fn new(mut entries: Vec<Entry>) -> Self {
        entries.sort_by(|a, b| a.priority.cmp(&b.priority).then(a.id.cmp(&b.id)));
        let mut index = Self {
            entries,
            ..Default::default()
        };
        for (i, entry) in index.entries.iter().enumerate() {
            if let Program::Json(_, inputs) = &entry.program {
                if !inputs.commands.is_empty() {
                    for cmd in &inputs.commands {
                        index.commands.entry(cmd.clone()).or_default().push(i);
                    }
                    continue;
                }
                if let Some(topic) = &inputs.topic {
                    index.topics.entry(topic.clone()).or_default().push(i);
                    continue;
                }
            }
            index.always.push(i);
        }
        index
    }

    fn select(&self, topic: Option<&str>, command: &str) -> Vec<&Entry> {
        let mut positions = self.always.clone();
        if let Some(bucket) = topic.and_then(|t| self.topics.get(t)) {
            positions.extend_from_slice(bucket);
        }
        if let Some(bucket) = self.commands.get(command) {
            positions.extend_from_slice(bucket);
        }
        positions.sort_unstable();
        positions.into_iter().map(|i| &self.entries[i]).collect()
    }
}
#[derive(Default)]
pub struct LoadedRevision {
    pub revision_id: i64,
    pub content_hash: String,
    sources: Sources,
    by_event: BTreeMap<String, EventIndex>,
    scope: (i64, i64),
    bound_policy: Option<ScopePolicy>,
    count: usize,
}
impl LoadedRevision {
    pub fn has_rules_for(&self, kind: &str) -> bool {
        self.by_event.contains_key(kind)
    }
    fn candidates(&self, event: &NormalizedEvent, command: &str) -> Vec<&Entry> {
        self.by_event
            .get(&event.event_kind)
            .map(|idx| idx.select(event.topic_id.as_deref(), command))
            .unwrap_or_default()
    }
    pub fn candidate_count(&self, event: &NormalizedEvent) -> usize {
        self.candidates(event, &event.command_text()).len()
    }
    fn build(
        revision_id: i64,
        sources: Sources,
        policy: &ScopePolicy,
        _engine: &Engine,
    ) -> Result<Self, LoadError> {
        let registry = build_registry();
        let mut ids = BTreeSet::new();
        let mut by_event = BTreeMap::<String, Vec<Entry>>::new();
        let mut push =
            |file: &str, on: String, entry: Entry, additional: bool| -> Result<(), LoadError> {
                if !matches!(
                    on.as_str(),
                    "message.created"
                        | "message.edited"
                        | "member.joined"
                        | "member.left"
                        | "reaction.changed"
                        | "timer.fired"
                ) {
                    return Err(error(file, "subscription", "unsupported event"));
                }
                if !additional && !ids.insert(entry.id.clone()) {
                    return Err(error(file, "duplicate_id", "rule id already registered"));
                }
                // Native preset ids own their state namespace: a JSON/TS rule
                // reusing one (in this or a later revision) would silently
                // inherit the preset's durable state. Reserve them.
                if !matches!(entry.program, Program::Native(_))
                    && matches!(
                        entry.id.as_str(),
                        "award" | "quiz" | "game" | "first" | "likes" | "flood"
                    )
                {
                    return Err(error(
                        file,
                        "reserved_id",
                        "rule id is reserved for a native preset",
                    ));
                }
                if ids.len() > 1024 {
                    return Err(error(file, "limit", "too many rules"));
                }
                if !policy.enabled
                    || !policy.admin_confirmed
                    || !entry.needs.iter().all(|grant| policy.allows(*grant))
                {
                    return Err(error(
                        file,
                        "permission",
                        "unconfirmed owner or unavailable grant",
                    ));
                }
                by_event.entry(on).or_default().push(entry);
                Ok(())
            };
        for (file, text) in &sources {
            if file.ends_with(".trigger.ts") {
                #[cfg(not(feature = "rules-djs"))]
                return Err(error(file, "feature", "rules-djs unavailable"));
                #[cfg(feature = "rules-djs")]
                {
                    let engine = _engine
                        .as_ref()
                        .ok_or_else(|| error(file, "feature", "djs disabled"))?;
                    let script = djs::ast::parse_trigger_ts(file, text)?;
                    djs::check_trigger_grants(&script, policy)
                        .map_err(|e| error(file, "permission", e))?;
                    djs::preflight(engine, &script)
                        .map_err(|e| error(file, "djs", e.kind.as_str()))?;
                    push(
                        file,
                        script.on.clone(),
                        Entry {
                            id: script.id.clone(),
                            priority: script.priority,
                            flow: script.flow,
                            needs: script.needs.clone(),
                            program: Program::Script(script, engine.clone()),
                        },
                        false,
                    )?;
                    continue;
                }
            }
            if let Ok(native) = serde_json::from_str::<NativeFile>(text) {
                if native.v != 1 || !native.native.valid() {
                    return Err(error(file, "preset", "invalid preset configuration"));
                }
                let (id, events, grants) = native.native.contract();
                for (i, on) in events.iter().enumerate() {
                    push(
                        file,
                        (*on).into(),
                        Entry {
                            id: id.into(),
                            priority: native.priority.unwrap_or(100),
                            flow: Flow::Continue,
                            needs: grants.iter().copied().collect(),
                            program: Program::Native(native.native.clone()),
                        },
                        i > 0,
                    )?;
                }
                continue;
            }
            let docs = if text.trim_start().starts_with('[') {
                parse_rule_set_json(text)
            } else {
                RuleSpec::from_json_str(text).map(|s| vec![s])
            }
            .map_err(|e| {
                let mut err = error(file, "spec", e);
                if let Err(e) = serde_json::from_str::<Value>(text) {
                    err.line = Some(e.line());
                    err.column = Some(e.column());
                }
                err
            })?;
            for spec in docs {
                let compiled = registry
                    .compile_rule(&spec)
                    .map_err(|e| error(file, "compile", e))?;
                let mut inputs = Inputs::default();
                inputs.collect(&spec.when, true, false);
                let mut needs = spec
                    .then
                    .iter()
                    .map(|op| match op.op.as_str() {
                        "cooldown.start" => Ok(Grant::StateWrite),
                        name => Grant::parse(name).ok_or_else(|| {
                            error(file, "permission", "missing operation capability")
                        }),
                    })
                    .collect::<Result<BTreeSet<_>, _>>()?;
                if !inputs.keys.is_empty() {
                    needs.insert(Grant::StateRead);
                }
                if inputs.flood {
                    needs.insert(Grant::StatsRead);
                }
                push(
                    file,
                    spec.on,
                    Entry {
                        id: spec.id,
                        priority: spec.priority,
                        flow: spec.flow,
                        needs,
                        program: Program::Json(Box::new(compiled), inputs),
                    },
                    false,
                )?;
            }
        }
        let by_event = by_event
            .into_iter()
            .map(|(on, entries)| (on, EventIndex::new(entries)))
            .collect();
        let content_hash = hash(&sources);
        Ok(Self {
            revision_id,
            content_hash,
            sources,
            by_event,
            scope: (policy.bot_id, policy.chat_id),
            bound_policy: Some(policy.clone()),
            count: ids.len(),
        })
    }
}
fn hash(files: &Sources) -> String {
    hex_lower(&Sha256::digest(
        serde_json::to_vec(files).expect("UTF-8 sources"),
    ))
}
fn handler(snapshot: Arc<LoadedRevision>) -> Handler<'static, ActiveSnapshot> {
    telorite_dptree::endpoint(move || {
        let copy = snapshot.clone();
        async move { ActiveSnapshot(copy) }
    })
}

pub struct ScopeRuleRouter {
    dir: PathBuf,
    policy: std::sync::RwLock<ScopePolicy>,
    engine: Engine,
    route: Handler<'static, ActiveSnapshot>,
    handle: ReloadHandle<'static, ActiveSnapshot>,
    build_lock: AsyncMutex<()>,
    // Serializes the actual revision write/commit with policy replacement.
    policy_write_gate: AsyncMutex<()>,
    state: Mutex<RouterStatus>,
    /// Content hash of the last failed build (negative cache): a permanently
    /// broken directory is not recompiled on every watcher tick — only a
    /// content change retries. Explicit `check` still always builds.
    failed_hash: Mutex<Option<String>>,
    catalogue_valid: std::sync::atomic::AtomicBool,
    validated_policy: Mutex<Option<ScopePolicy>>,
    capacity: tokio::sync::Semaphore,
    #[cfg(all(test, feature = "rules-djs"))]
    test_trigger_limits: djs::TriggerLimits,
}
impl ScopeRuleRouter {
    pub fn new(policy: ScopePolicy, dir: impl Into<PathBuf>) -> Self {
        let (route, handle) = handler(Arc::new(LoadedRevision::default())).reloadable();
        let state = Mutex::new(RouterStatus {
            bot_id: policy.bot_id,
            chat_id: policy.chat_id,
            active_revision: 0,
            content_hash: String::new(),
            rule_count: 0,
            pinned: false,
            last_error: None,
        });
        Self {
            dir: dir.into(),
            policy: std::sync::RwLock::new(policy),
            engine: Engine::default(),
            route,
            handle,
            build_lock: AsyncMutex::new(()),
            policy_write_gate: AsyncMutex::new(()),
            state,
            failed_hash: Mutex::new(None),
            catalogue_valid: std::sync::atomic::AtomicBool::new(false),
            validated_policy: Mutex::new(None),
            capacity: tokio::sync::Semaphore::new(8),
            #[cfg(all(test, feature = "rules-djs"))]
            test_trigger_limits: djs::TriggerLimits::default(),
        }
    }
    #[cfg(feature = "rules-djs")]
    pub fn with_engine(mut self, engine: djs::SharedEngine) -> Self {
        self.engine = Some(engine);
        self
    }
    /// Behavioral tests that deliberately suspend a callback (e.g. hot
    /// reload while its host read is pending) must control this independent
    /// wall-clock budget rather than depend on debug interpreter speed.
    /// The production constructor and all other limits remain unchanged.
    #[cfg(all(test, feature = "rules-djs"))]
    pub(super) fn with_test_trigger_deadline(mut self, deadline: std::time::Duration) -> Self {
        self.test_trigger_limits.deadline = deadline;
        self
    }
    pub fn with_bot_admin(mut self, allowed: bool) -> Self {
        self.policy.get_mut().expect("policy").bot_admin = allowed;
        self
    }
    pub fn policy(&self) -> ScopePolicy {
        self.policy.read().expect("policy").clone()
    }
    fn policy_changed(&self) {
        *self.failed_hash.lock().expect("failed hash") = None;
        self.catalogue_valid
            .store(false, std::sync::atomic::Ordering::Release);
    }
    pub async fn set_policy(&self, mut policy: ScopePolicy) -> Result<(), LoadError> {
        let _gate = self.policy_write_gate.lock().await;
        let mut old = self.policy.write().expect("policy");
        if (old.bot_id, old.chat_id) != (policy.bot_id, policy.chat_id)
            || !old.same_generation(&policy)
        {
            return Err(error(
                "",
                "policy_changed",
                "scope authority changed before replacement",
            ));
        }
        if old.responsible_admin != policy.responsible_admin {
            policy.revoke_admin();
        }
        old.replace_with(policy);
        self.policy_changed();
        Ok(())
    }
    /// A binding may only replace the exact policy generation it examined.
    /// The sticky demotion guard is checked again inside the same write lock.
    pub(super) async fn reconcile_policy(
        &self,
        expected: &ScopePolicy,
        mut policy: ScopePolicy,
    ) -> Result<(), LoadError> {
        let _gate = self.policy_write_gate.lock().await;
        let mut old = self.policy.write().expect("policy");
        if (old.bot_id, old.chat_id) != (policy.bot_id, policy.chat_id)
            || !old.same_generation(expected)
        {
            return Err(error(
                "",
                "policy_changed",
                "scope authority changed before reconciliation",
            ));
        }
        if old.responsible_admin == policy.responsible_admin && !old.admin_confirmed {
            policy.revoke_admin();
        }
        old.replace_with(policy);
        self.policy_changed();
        Ok(())
    }
    /// Membership observations only remove authority from the CURRENT policy;
    /// never install a stale clone or promote rights from a membership event.
    pub(super) async fn observe_member_rights(
        &self,
        member_id: i64,
        privileged: bool,
        can_delete: bool,
        can_restrict: bool,
    ) {
        let _gate = self.policy_write_gate.lock().await;
        let mut current = self.policy.write().expect("policy");
        let responsible_lost_authority =
            member_id.to_string() == current.responsible_admin && !privileged;
        let mut next = current.clone();
        let bot_evidence_changed = member_id == current.bot_id
            && next.observe_bot_rights(privileged, can_delete, can_restrict);
        if responsible_lost_authority {
            next.revoke_admin();
        }
        if responsible_lost_authority || bot_evidence_changed {
            current.replace_with(next);
            self.policy_changed();
        }
    }
    pub fn status(&self) -> RouterStatus {
        self.state.lock().expect("router status").clone()
    }
    pub fn route(&self) -> Handler<'static, ActiveSnapshot> {
        self.route.clone()
    }
    pub async fn pin_snapshot(&self) -> Arc<LoadedRevision> {
        let std::ops::ControlFlow::Break(ActiveSnapshot(s)) =
            self.route.dispatch(DependencyMap::new()).await
        else {
            unreachable!("snapshot endpoint always breaks")
        };
        s
    }
    fn install(&self, next: LoadedRevision, pinned: bool) -> Result<RouterStatus, LoadError> {
        // The policy read guard excludes replacement while installing.
        let _policy = self.policy.read().expect("policy");
        if !next
            .bound_policy
            .as_ref()
            .is_some_and(ScopePolicy::is_current)
        {
            return Err(error(
                "",
                "policy_changed",
                "scope authority changed during build",
            ));
        }
        let checked_policy = next.bound_policy.clone();
        let mut state = self.state.lock().expect("router status");
        let mut status = state.clone();
        status.active_revision = next.revision_id;
        status.content_hash = next.content_hash.clone();
        status.rule_count = next.count;
        status.pinned = pinned;
        status.last_error = None;
        self.handle
            .replace(handler(Arc::new(next)))
            .map_err(|_| error("", "reload", "incompatible signature"))?;
        *state = status.clone();
        *self.validated_policy.lock().expect("validated policy") = checked_policy;
        self.catalogue_valid
            .store(true, std::sync::atomic::Ordering::Release);
        Ok(status)
    }
    // Without `rules-djs` the engine slot is `()`; the binding is kept so the
    // spawn_blocking call below stays feature-independent.
    #[cfg_attr(not(feature = "rules-djs"), allow(clippy::let_unit_value))]
    async fn build(&self, id: i64, files: Sources) -> Result<LoadedRevision, LoadError> {
        // A cancelled builder keeps its permit until the blocking work ends.
        static BUILD_SLOTS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(2);
        let permit = BUILD_SLOTS
            .acquire()
            .await
            .map_err(|_| error("", "compile", "builder unavailable"))?;
        let policy = self.policy();
        let engine = {
            #[cfg(feature = "rules-djs")]
            {
                self.engine.clone()
            }
            #[cfg(not(feature = "rules-djs"))]
            {
                self.engine
            }
        };
        let next = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            LoadedRevision::build(id, files, &policy, &engine)
        })
        .await
        .map_err(|_| error("", "compile", "worker stopped"))??;
        if !next
            .bound_policy
            .as_ref()
            .is_some_and(ScopePolicy::is_current)
        {
            return Err(error(
                "",
                "policy_changed",
                "scope authority changed during build",
            ));
        }
        if !next.bound_policy.as_ref().is_some_and(|p| p.bot_admin)
            && next
                .by_event
                .keys()
                .any(|k| k.starts_with("member.") || k == "reaction.changed")
        {
            return Err(error(
                "",
                "subscription",
                "bot admin and explicit member/reaction updates required",
            ));
        }
        Ok(next)
    }
    async fn read_dir(&self) -> Result<Sources, LoadError> {
        let dir = self.dir.clone();
        tokio::task::spawn_blocking(move || scan(&dir))
            .await
            .map_err(|_| error("", "io", "worker stopped"))?
    }
    pub async fn check(&self) -> Result<LoadedRevision, LoadError> {
        self.build(0, self.read_dir().await?).await
    }
    pub async fn restore(&self, store: &dyn RuleStore) -> Result<(), LoadError> {
        let _guard = self.build_lock.lock().await;
        self.restore_locked(store).await
    }
    async fn restore_locked(&self, store: &dyn RuleStore) -> Result<(), LoadError> {
        let p = self.policy();
        if let Some(saved) = store
            .load_active_revision(p.bot_id, p.chat_id)
            .await
            .map_err(storage)?
        {
            let files = serde_json::from_value(saved.snapshot_json)
                .map_err(|_| error("", "store", "invalid snapshot"))?;
            if hash(&files) != saved.content_hash {
                return Err(error("", "store", "revision content mismatch"));
            }
            let examined_policy = self.policy();
            match self.build(saved.revision_id, files).await {
                Ok(next) => {
                    self.install(next, saved.is_pinned)?;
                }
                Err(e) => {
                    // A reduced grant/feature set may no longer activate this
                    // accepted catalogue. Preserve metadata as CAS predecessor,
                    // but do not expose the unvalidated route.
                    let _policy = self.policy.read().expect("policy");
                    let mut state = self.state.lock().expect("router status");
                    self.handle
                        .replace(handler(Arc::new(LoadedRevision::default())))
                        .map_err(|_| error("", "reload", "incompatible signature"))?;
                    state.active_revision = saved.revision_id;
                    state.content_hash = saved.content_hash;
                    state.pinned = saved.is_pinned;
                    state.rule_count = 0;
                    state.last_error = Some(e);
                    *self.validated_policy.lock().expect("validated policy") =
                        Some(examined_policy);
                    self.catalogue_valid
                        .store(false, std::sync::atomic::Ordering::Release);
                }
            }
        }
        Ok(())
    }
    pub async fn startup_load(&self, store: &dyn RuleStore) -> Result<RouterStatus, LoadError> {
        self.restore(store).await?;
        match self.reload(store).await {
            Err(_) if self.status().active_revision > 0 => Ok(self.status()),
            other => other,
        }
    }
    async fn publish(
        &self,
        store: &dyn RuleStore,
        files: Sources,
        pin: bool,
    ) -> Result<RouterStatus, LoadError> {
        let status = self.status();
        let expected_active =
            (status.active_revision > 0).then_some((status.active_revision, status.pinned));
        let latest = store
            .revision_info(status.bot_id, status.chat_id, 1)
            .await
            .map_err(storage)?
            .first()
            .map(|r| r.revision_id)
            .unwrap_or(0);
        let id = status
            .active_revision
            .max(latest)
            .checked_add(1)
            .ok_or_else(|| error("", "store", "revision id exhausted"))?;
        let next = self.build(id, files.clone()).await?;
        if !pin && next.sources != self.read_dir().await? {
            return Err(error("", "stale", "files changed during build"));
        }
        let _policy_write = self.policy_write_gate.lock().await;
        if !next
            .bound_policy
            .as_ref()
            .is_some_and(ScopePolicy::is_current)
        {
            return Err(error(
                "",
                "policy_changed",
                "scope authority changed during build",
            ));
        }
        let snapshot = serde_json::to_value(&next.sources).expect("UTF-8 sources");
        match store
            .save_revision_if_current(
                status.bot_id,
                status.chat_id,
                expected_active,
                id,
                &next.content_hash,
                &snapshot,
                pin,
            )
            .await
        {
            Ok(()) => self.install(next, pin),
            // Never rebase a background watcher over a newer rollback/pin.
            // The next reload restores the real active revision first.
            Err(StoreError::Conflict) => Err(error(
                "",
                "revision_conflict",
                "active revision changed during build",
            )),
            Err(e) => Err(storage(e)),
        }
    }

    pub async fn reload(&self, store: &dyn RuleStore) -> Result<RouterStatus, LoadError> {
        let _guard = self.build_lock.lock().await;
        // A local rulesctl process may have published or pinned a newer set.
        // Poll metadata only; re-read and validate sources on revision change.
        let local = self.status();
        let policy_needs_validation = local.active_revision > 0
            && !self
                .validated_policy
                .lock()
                .expect("validated policy")
                .as_ref()
                .is_some_and(ScopePolicy::is_current);
        if policy_needs_validation
            || store
                .revision_info(local.bot_id, local.chat_id, 1)
                .await
                .map_err(storage)?
                .first()
                .is_some_and(|r| r.is_active && r.revision_id > local.active_revision)
        {
            self.restore_locked(store).await?;
        }
        let status = self.status();
        if status.pinned {
            // A pinned incompatible revision may only be changed by an
            // explicit rollback/unpin (never by the directory watcher).
            return Ok(status);
        }
        let outcome = async {
            let files = self.read_dir().await?;
            let content_hash = hash(&files);
            if content_hash == status.content_hash
                && self
                    .catalogue_valid
                    .load(std::sync::atomic::Ordering::Acquire)
            {
                self.state.lock().expect("status").last_error = None;
                *self.failed_hash.lock().expect("failed hash") = None;
                return Ok(self.status());
            }
            if content_hash == status.content_hash
                && status.active_revision > 0
                && status.last_error.is_some()
            {
                return Err(status.last_error.clone().expect("invalid catalogue error"));
            }
            if self.failed_hash.lock().expect("failed hash").as_deref()
                == Some(content_hash.as_str())
            {
                // Negative cache: identical broken content already failed;
                // keep the recorded error instead of recompiling per tick.
                return Ok(self.status());
            }
            let examined_policy = self.policy();
            match self.publish(store, files, false).await {
                Ok(published) => {
                    *self.failed_hash.lock().expect("failed hash") = None;
                    Ok(published)
                }
                Err(e) => {
                    // A concurrent publication or transient store failure is not
                    // evidence that identical source can never compile.
                    let _policy = self.policy.read().expect("policy");
                    if examined_policy.is_current()
                        && matches!(
                            e.kind.as_str(),
                            "spec"
                                | "duplicate_id"
                                | "preset"
                                | "limit"
                                | "djs"
                                | "permission"
                                | "subscription"
                                | "feature"
                        )
                    {
                        *self.failed_hash.lock().expect("failed hash") = Some(content_hash);
                    }
                    Err(e)
                }
            }
        }
        .await;
        if let Err(e) = &outcome {
            // Loud, once per distinct failure (negative cache suppresses the
            // repeats): a missing/unreadable directory preserves the active
            // revision by design — operators must not mistake it for removal.
            tracing::warn!("rule reload failed; active revision preserved: {e}");
            self.state.lock().expect("status").last_error = Some(e.clone());
        }
        outcome
    }
    pub async fn rollback_to(
        &self,
        store: &dyn RuleStore,
        id: i64,
    ) -> Result<RouterStatus, LoadError> {
        let _guard = self.build_lock.lock().await;
        let p = self.policy();
        let (digest, value) = store
            .revision(p.bot_id, p.chat_id, id)
            .await
            .map_err(storage)?;
        let files =
            serde_json::from_value(value).map_err(|_| error("", "store", "invalid snapshot"))?;
        if hash(&files) != digest {
            return Err(error("", "store", "invalid snapshot digest"));
        }
        self.publish(store, files, true).await
    }
    pub async fn unpin(&self, store: &dyn RuleStore) -> Result<RouterStatus, LoadError> {
        let _guard = self.build_lock.lock().await;
        self.publish(store, self.read_dir().await?, false).await
    }
    /// Cancel by dropping this future; the watcher and channel belong to it.
    pub async fn watch(&self, store: &dyn RuleStore, interval: std::time::Duration) {
        use notify::{RecommendedWatcher, RecursiveMode, Watcher};
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        let keep_open = tx.clone();
        let _watcher = RecommendedWatcher::new(
            move |res: Result<notify::Event, notify::Error>| {
                if !matches!(
                    res,
                    Ok(notify::Event {
                        kind: notify::EventKind::Access(_),
                        ..
                    })
                ) {
                    let _ = tx.try_send(());
                }
            },
            notify::Config::default(),
        )
        .and_then(|mut w| {
            w.watch(&self.dir, RecursiveMode::NonRecursive)?;
            Ok(w)
        });
        let mut tick = tokio::time::interval(interval.max(std::time::Duration::from_millis(100)));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {_=tick.tick()=>{},Some(())=rx.recv()=>{tokio::time::sleep(std::time::Duration::from_millis(60)).await;let _=rx.try_recv();}}
            let _ = &keep_open;
            if self.reload(store).await.is_err() {
                tracing::warn!("rule directory reload rejected");
            }
        }
    }
    pub async fn dispatch_event(
        &self,
        store: &dyn RuleStore,
        event: NormalizedEvent,
    ) -> Result<Vec<(String, CommitOutcome)>, StoreError> {
        let snapshot = self.pin_snapshot().await;
        self.execute_snapshot(store, snapshot, event).await
    }
    pub async fn execute_snapshot(
        &self,
        store: &dyn RuleStore,
        mut snapshot: Arc<LoadedRevision>,
        event: NormalizedEvent,
    ) -> Result<Vec<(String, CommitOutcome)>, StoreError> {
        let _slot = self
            .capacity
            .acquire()
            .await
            .map_err(|_| StoreError::System("scope unavailable".into()))?;
        let policy = self.policy();
        let (bot, chat) = (policy.bot_id, policy.chat_id);
        if snapshot.scope != (bot, chat)
            || (event.bot_id, event.chat_id) != (bot, chat)
            || !policy.authorized()
            || !snapshot
                .bound_policy
                .as_ref()
                .is_some_and(ScopePolicy::is_current)
            || !self
                .catalogue_valid
                .load(std::sync::atomic::Ordering::Acquire)
            || snapshot.revision_id == 0
            || event.actor.as_deref() == Some(&bot.to_string())
        {
            return Ok(vec![]);
        }
        let (rev, completed) = store
            .pin_event(bot, chat, &event.event_id, snapshot.revision_id)
            .await?;
        if completed {
            return Ok(vec![]);
        }
        if rev != snapshot.revision_id {
            let (digest, data) = store.revision(bot, chat, rev).await?;
            let files = serde_json::from_value(data)
                .map_err(|_| StoreError::System("invalid snapshot".into()))?;
            if hash(&files) != digest {
                return Err(StoreError::System("invalid snapshot digest".into()));
            }
            snapshot = Arc::new(
                self.build(rev, files)
                    .await
                    .map_err(|_| StoreError::System("cannot restore pinned revision".into()))?,
            );
        }
        let mut results = Vec::new();
        let command = event.command_text();
        let candidates = snapshot.candidates(&event, &command);
        let flood_recorded = if event.event_kind == "message.created"
            && event.actor_is_admin != Some(true)
            && candidates
                .iter()
                .any(|entry| entry.needs.contains(&Grant::StatsRead) && entry.allowed(&policy))
            && let (Some(actor), Some(id)) = (&event.actor, event.message_id)
        {
            store
                .record_flood_message(bot, chat, actor, id, event.occurred_at)
                .await?;
            true
        } else {
            false
        };
        for entry in candidates {
            if event.event_kind == "timer.fired" && event.timer_rule_id.as_ref() != Some(&entry.id)
            {
                continue;
            }
            let start = std::time::Instant::now();
            if let Program::Native(preset) = &entry.program {
                if !entry.allowed(&policy) {
                    continue;
                }
                let outcome = preset
                    .run_with_recorded_flood(store, &policy, rev, &event, flood_recorded)
                    .await?;
                let status = match &outcome {
                    CommitOutcome::Committed { .. } => "committed",
                    CommitOutcome::Duplicate => "miss_or_duplicate",
                    CommitOutcome::Rejected(PlanRejection::ConflictExhausted { .. }) => {
                        "conflict_exhausted"
                    }
                    CommitOutcome::Rejected(_) => "rejected",
                    CommitOutcome::SkippedAfterStop { .. } => "stopped",
                };
                store
                    .append_audit(
                        bot,
                        chat,
                        &AuditEntry {
                            event_id: event.event_id.clone(),
                            rule_id: entry.id.clone(),
                            revision_id: rev,
                            outcome: status.into(),
                            reason: None,
                            trace_json: serde_json::json!({"preset":entry.id}),
                            fuel_used: None,
                            duration_us: Some(start.elapsed().as_micros() as i64),
                        },
                    )
                    .await?;
                if status == "conflict_exhausted" {
                    return Err(StoreError::Conflict);
                }
                if outcome != CommitOutcome::Duplicate {
                    results.push((entry.id.clone(), outcome));
                }
                if status == "stopped" {
                    break;
                }
                continue;
            }
            let mut attempts = 0;
            let (outcome, eval) = loop {
                attempts += 1;
                let eval = if entry.allowed(&policy) {
                    entry
                        .evaluate(
                            &event,
                            &command,
                            store,
                            &policy,
                            #[cfg(all(test, feature = "rules-djs"))]
                            &self.test_trigger_limits,
                        )
                        .await?
                } else {
                    Evaluation::failed("denied")
                };
                if !entry.allowed(&policy) {
                    break (
                        CommitOutcome::Rejected(PlanRejection::DisabledOrUnconfirmed),
                        eval,
                    );
                }
                if let Some(reason) = eval.error {
                    break (
                        CommitOutcome::Rejected(PlanRejection::InvalidAction(reason.into())),
                        eval,
                    );
                }
                if let Err(e) = super::plan::validate_targets(&event, &eval.plan) {
                    break (
                        CommitOutcome::Rejected(PlanRejection::InvalidAction(e)),
                        eval,
                    );
                }
                let request = CommitRequest {
                    policy: &policy,
                    revision_id: rev,
                    event_id: &event.event_id,
                    rule_id: &entry.id,
                    is_stop: entry.flow == Flow::Stop && !eval.plan.is_empty(),
                    now: event.occurred_at,
                    read_set: &eval.reads,
                    plan: &eval.plan,
                    timer_job_key: event.timer_job_key.as_deref(),
                    timer_generation: event.timer_generation,
                };
                match store.commit_plan(request).await {
                    Err(StoreError::Conflict) if attempts < MAX_CONFLICT_RETRIES => continue,
                    Err(StoreError::Conflict) => {
                        break (
                            CommitOutcome::Rejected(PlanRejection::ConflictExhausted { attempts }),
                            eval,
                        );
                    }
                    other => break (other?, eval),
                }
            };
            let status = match &outcome {
                CommitOutcome::Committed { .. } if eval.plan.is_empty() => "miss",
                CommitOutcome::Committed { .. } => "committed",
                CommitOutcome::Duplicate => "duplicate",
                CommitOutcome::SkippedAfterStop { .. } => "stopped",
                CommitOutcome::Rejected(PlanRejection::ConflictExhausted { .. }) => {
                    "conflict_exhausted"
                }
                CommitOutcome::Rejected(_) => "rejected",
            };
            let effects: Vec<_> = eval
                .plan
                .iter()
                .map(|a| a.required_grant().as_str())
                .collect();
            store.append_audit(bot,chat,&AuditEntry{event_id:event.event_id.clone(),rule_id:entry.id.clone(),revision_id:rev,outcome:status.into(),reason:eval.error.map(str::to_owned),trace_json:serde_json::json!({"nodes":eval.trace,"effects":effects,"attempts":attempts}),fuel_used:eval.fuel,duration_us:Some(start.elapsed().as_micros() as i64)}).await?;
            let stop = status == "stopped" || (entry.flow == Flow::Stop && status == "committed");
            if status == "conflict_exhausted" {
                // No later rule may pass an unresolved earlier stop candidate.
                // Retain running progress and force a retry of the same event.
                return Err(StoreError::Conflict);
            }
            if status != "miss" {
                results.push((entry.id.clone(), outcome));
            }
            if stop {
                break;
            }
        }
        // A conflict-exhausted rule did not commit: leave the event progress
        // `running` so a redelivery can redo it (per-rule dedup protects
        // rules that did commit). Closing it would silently lose the tail.
        store
            .mark_event_completed(bot, chat, &event.event_id, rev)
            .await?;
        Ok(results)
    }
    /// A preview owns its state. Key names are qualified by stable rule id.
    pub async fn dry_run(
        specs: &[RuleSpec],
        event: &NormalizedEvent,
        initial: BTreeMap<(String, String), Value>,
    ) -> Result<PreviewResult, LoadError> {
        let registry = build_registry();
        let rules = registry
            .compile_set(specs.to_vec())
            .map_err(|e| error("", "compile", e))?;
        let mut diff = DryRunOverlay::default();
        let mut result = PreviewResult {
            actor: event.actor.clone(),
            target: event.target.clone(),
            matched_rules: vec![],
            planned_actions: vec![],
            state_diff: Value::Null,
            cooldown_seconds: BTreeMap::new(),
            inverted_warnings: specs
                .iter()
                .flat_map(detect_inverted_fold_warnings)
                .collect(),
            traces: BTreeMap::new(),
        };
        for rule in rules.rules().iter().filter(|r| r.on() == event.event_kind) {
            let reads = RuleReadContext {
                state: Arc::new(
                    initial
                        .iter()
                        .filter(|((id, _), _)| id == rule.id())
                        .map(|((_, k), v)| (k.clone(), (Some(v.clone()), 1)))
                        .collect(),
                ),
                ..Default::default()
            };
            let mut inputs = Inputs::default();
            inputs.collect(&rule.spec().when, true, false);
            if inputs.inverted_fold && event.text.as_deref().is_none_or(str::is_empty) {
                continue;
            }
            let eval = declarative(rule, event, &reads).await;
            result.traces.insert(rule.id().into(), eval.trace);
            for (key, _) in eval.reads {
                if let Some(until) = reads
                    .state
                    .get(&key)
                    .and_then(|(v, _)| v.as_ref())
                    .and_then(Value::as_i64)
                {
                    result.cooldown_seconds.insert(
                        rule.id().into(),
                        until.saturating_sub(event.occurred_at).max(0),
                    );
                }
            }
            if eval.plan.is_empty() {
                continue;
            }
            super::plan::validate_targets(event, &eval.plan).map_err(|e| error("", "target", e))?;
            result.matched_rules.push(rule.id().into());
            for a in eval.plan {
                result.planned_actions.push(a.to_compact_json());
                if let RuleAction::StatePut { key, value } = a {
                    diff.state
                        .insert((event.bot_id, event.chat_id, rule.id().into(), key), value);
                }
            }
            if rule.flow() == Flow::Stop {
                break;
            }
        }
        result.state_diff = diff.diff_json();
        Ok(result)
    }
}
#[derive(Default)]
struct Evaluation {
    plan: Vec<RuleAction>,
    reads: Vec<(String, i64)>,
    trace: Vec<String>,
    fuel: Option<i64>,
    error: Option<&'static str>,
}
impl Evaluation {
    fn failed(reason: &'static str) -> Self {
        Self {
            error: Some(reason),
            ..Self::default()
        }
    }
}
async fn declarative(
    rule: &CompiledRule<RuleAction, RuleError>,
    event: &NormalizedEvent,
    reads: &RuleReadContext,
) -> Evaluation {
    let mut deps = DependencyMap::new();
    deps.insert(event.clone());
    deps.insert(reads.clone());
    let (plan, nodes) = rule.evaluate(deps).await;
    Evaluation {
        error: plan.is_err().then_some("evaluation"),
        plan: plan.ok().flatten().unwrap_or_default(),
        reads: reads.take_read_set(),
        trace: nodes
            .iter()
            .map(|n| {
                format!(
                    "{}:{}={:?}",
                    n.path,
                    n.op.as_deref().unwrap_or("group"),
                    n.outcome
                )
            })
            .collect(),
        fuel: None,
    }
}
impl Entry {
    fn allowed(&self, policy: &ScopePolicy) -> bool {
        policy.authorized() && self.needs.iter().all(|grant| policy.allows(*grant))
    }
    async fn evaluate(
        &self,
        e: &NormalizedEvent,
        command: &str,
        store: &dyn RuleStore,
        _policy: &ScopePolicy,
        #[cfg(all(test, feature = "rules-djs"))] limits: &djs::TriggerLimits,
    ) -> Result<Evaluation, StoreError> {
        match &self.program {
            Program::Native(_) => unreachable!("native presets own their transactions"),
            Program::Json(rule, inputs) => {
                if inputs
                    .topic
                    .as_ref()
                    .is_some_and(|t| Some(t) != e.topic_id.as_ref())
                    || (!inputs.commands.is_empty() && !inputs.commands.contains(command))
                    || (inputs.inverted_fold && e.text.as_deref().is_none_or(str::is_empty))
                {
                    return Ok(Evaluation {
                        trace: vec!["prefilter:miss".into()],
                        ..Default::default()
                    });
                }
                let mut state = BTreeMap::new();
                for template in &inputs.keys {
                    if !self.allowed(_policy) {
                        return Ok(Evaluation::failed("denied"));
                    }
                    if let Ok(key) = super::registry::resolve_key(e, template) {
                        let observed = store
                            .read_state(e.bot_id, e.chat_id, &self.id, &key)
                            .await?;
                        if !self.allowed(_policy) {
                            return Ok(Evaluation::failed("denied"));
                        }
                        state.insert(key, (observed.value, observed.version));
                    }
                }
                let mut context = RuleReadContext {
                    state: Arc::new(state),
                    ..Default::default()
                };
                if inputs.flood {
                    if !self.allowed(_policy) {
                        return Ok(Evaluation::failed("denied"));
                    }
                    let Some(actor) = &e.actor else {
                        return Ok(Evaluation::default());
                    };
                    context.flood_count_24h = store
                        .flood_count_24h(e.bot_id, e.chat_id, actor, e.occurred_at)
                        .await?;
                    if !self.allowed(_policy) {
                        return Ok(Evaluation::failed("denied"));
                    }
                }
                Ok(declarative(rule, e, &context).await)
            }
            #[cfg(feature = "rules-djs")]
            Program::Script(script, engine) => {
                #[cfg(not(test))]
                let limits = &djs::TriggerLimits::default();
                match djs::execute_trigger(engine, script, store, _policy, e, limits).await {
                    Ok(output) => Ok(Evaluation {
                        plan: output.actions,
                        reads: output.read_set,
                        trace: vec!["callback:done".into()],
                        fuel: Some(output.fuel_used as i64),
                        error: None,
                    }),
                    Err(djs::TriggerRunError::VmBusy) => Err(StoreError::Conflict),
                    Err(djs::TriggerRunError::Storage) => {
                        Err(StoreError::System("host read failed".into()))
                    }
                    Err(_) => Ok(Evaluation::failed("callback rejected")),
                }
            }
        }
    }
}

#[cfg(test)]
mod reliability_tests {
    use super::super::store::SqliteRuleStore;
    use super::*;
    #[tokio::test]
    async fn review_watcher_cannot_overwrite_external_pin() {
        let d = tempfile::tempdir().unwrap();
        let db = SqliteRuleStore::in_memory().await.unwrap();
        let mut p = ScopePolicy::new(9, -991, "17");
        p.reconfirm_admin("17");
        let watcher = ScopeRuleRouter::new(p.clone(), d.path());
        let operator = ScopeRuleRouter::new(p, d.path());
        assert_eq!(watcher.reload(&db).await.unwrap().active_revision, 1);
        operator.restore(&db).await.unwrap();
        let observed = watcher.read_dir().await.unwrap();
        let barrier = tokio::sync::Barrier::new(2);
        let (stale, pinned) = tokio::join!(
            async {
                barrier.wait().await;
                // Operator completes first; watcher still holds revision 1.
                while db
                    .load_active_revision(9, -991)
                    .await
                    .unwrap()
                    .unwrap()
                    .revision_id
                    == 1
                {
                    tokio::task::yield_now().await;
                }
                watcher.publish(&db, observed, false).await
            },
            async {
                barrier.wait().await;
                operator.rollback_to(&db, 1).await.unwrap()
            }
        );
        assert_eq!(pinned.active_revision, 2);
        assert!(pinned.pinned);
        assert_eq!(stale.unwrap_err().kind, "revision_conflict");
        let current = db.load_active_revision(9, -991).await.unwrap().unwrap();
        assert_eq!((current.revision_id, current.is_pinned), (2, true));
        assert!(watcher.reload(&db).await.unwrap().pinned);
    }
}
