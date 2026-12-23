//! Minimal Rust host for djs-wasm (the `@earendil-works/djs` 0.3.1 guest) on Wasmi 2.0.6.
//!
//! This is a transcription of the reference JS Sandbox's host-driven run loop
//! (`begin` / `Run.settle` / `advance`) onto Wasmi: one exported dispatcher
//! `djs(op, a, b, c, d, e, f, t)`, one import `env.djs_interrupt`, values in
//! over the wire format, values out by direct heap reads. Features of the JS
//! Sandbox that are intentionally NOT implemented here (and marked unverified
//! in REPORT.md): snapshots, JSON boundary, deterministic journals/replay,
//! host `values`/`modules` bindings, `missingMember` proxies, aliases.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use wasmi::{
    Caller, Config, Engine, Error as WasmiError, Func, Global, Linker, Memory, Module,
    ResumableCall, Store, StoreLimitsBuilder, Val,
};

use super::{ops, reader, value::Value, wire::encode_wire};

// ---- op numbers (generated table in ops.rs, from the shipped abi.js) ----
pub fn op(name: &str) -> i32 {
    ops::op_index(name).expect("op name") as i32
}
pub const ABI_VERSION: i32 = 18;

// vm_run statuses (sandbox.js)
pub const STATUS_DONE: u32 = 0;
pub const STATUS_THREW: u32 = 1;
pub const STATUS_OUT_OF_FUEL: u32 = 2;
pub const STATUS_HOST_CALL: u32 = 3;
pub const STATUS_IDLE: u32 = 4;
pub const STATUS_HOST_OUT_OF_MEMORY: u32 = 5;
pub const STATUS_NEED_STACK: u32 = 6;
pub const STATUS_NEED_TABLES: u32 = 7;
pub const STATUS_OUT_OF_BUDGET: u32 = 8;
pub const STATUS_INTERRUPTED: u32 = 9;

const DEFINE_ENUMERABLE: u32 = 1;
const DEFINE_FREEZE: u32 = 2;
const DEFINE_READONLY: u32 = 4;
const NULL_PROTO: u32 = 1;
const BIG_STACK: u32 = 128 * 1024;
const COMPILE_NEED_STACK: u32 = u32::MAX;
/// Cap on async host calls a guest may open within one drive step: the
/// caller settles calls between steps (bounded by its own read budget),
/// so a large pending batch is a hostile guest, not a workload.
const MAX_NEW_CALLS_PER_STEP: usize = 64;
const COMPILE_NEED_TABLES: u32 = u32::MAX - 1;

// ---- errors ----

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SandboxErrorKind {
    Threw,
    Syntax,
    Fuel,
    Trap,
    Memory,
    Misuse,
    Diverged,
    Aborted,
    Stalled,
}

impl SandboxErrorKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Threw => "threw",
            Self::Syntax => "syntax",
            Self::Fuel => "fuel",
            Self::Trap => "trap",
            Self::Memory => "memory",
            Self::Misuse => "misuse",
            Self::Diverged => "diverged",
            Self::Aborted => "aborted",
            Self::Stalled => "stalled",
        }
    }
}

#[derive(Debug, Clone)]
pub struct SandboxError {
    pub kind: SandboxErrorKind,
    pub message: String,
    /// The thrown VM value, read as a host value (kind Threw only; best effort).
    pub value: Option<Box<Value>>,
    pub line: Option<u32>,
    pub column: Option<u32>,
}

impl SandboxError {
    pub fn new(kind: SandboxErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
            value: None,
            line: None,
            column: None,
        }
    }
}
impl std::fmt::Display for SandboxError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.kind.as_str(), self.message)
    }
}
impl std::error::Error for SandboxError {}

pub type SResult<T> = Result<T, SandboxError>;

#[derive(Debug, Clone)]
pub struct HostError {
    /// 0 Error, 1 TypeError, 2 RangeError; -1 = RunExit-style exit (see drive).
    pub kind_err: i32,
    pub message: String,
    pub props: Vec<(String, Value)>,
}
impl HostError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            kind_err: 0,
            message: message.into(),
            props: Vec::new(),
        }
    }
    pub fn type_error(message: impl Into<String>) -> Self {
        Self {
            kind_err: 1,
            message: message.into(),
            props: Vec::new(),
        }
    }
    pub fn range_error(message: impl Into<String>) -> Self {
        Self {
            kind_err: 2,
            message: message.into(),
            props: Vec::new(),
        }
    }
    /// End the run at once with `value` (the JS `RunExit`): the script cannot catch it.
    pub fn exit(value: Value) -> Self {
        Self {
            kind_err: -1,
            message: String::new(),
            props: vec![("value".to_string(), value)],
        }
    }
}

pub type HostFn = Arc<dyn Fn(&[Value]) -> Result<Value, HostError> + Send + Sync>;

#[derive(Clone)]
pub struct OpenCall {
    pub id: u32,
    pub fn_name: String,
    pub args: Vec<Value>,
}

#[derive(Debug, Clone)]
pub enum AdvanceOutcome {
    Idle,
    Done(Value),
    DoneExited(Value),
    Threw(SandboxError),
}

// ---- module handle ----

/// Parses wasm custom sections out of raw module bytes (Wasmi does not hand
/// them back; the JS host uses `WebAssembly.Module.customSections`).
pub fn custom_sections(bytes: &[u8]) -> HashMap<String, Vec<u8>> {
    fn varint(d: &[u8], p: &mut usize) -> Option<u32> {
        let mut r: u32 = 0;
        let mut s = 0;
        loop {
            let b = *d.get(*p)?;
            *p += 1;
            r |= ((b & 0x7f) as u32) << s;
            if b & 0x80 == 0 {
                return Some(r);
            }
            s += 7;
            if s > 28 {
                return None;
            }
        }
    }
    let mut out = HashMap::new();
    if bytes.len() < 8 || &bytes[..4] != b"\0asm" {
        return out;
    }
    let mut p = 8usize;
    while p < bytes.len() {
        let id = bytes[p];
        p += 1;
        let Some(size) = varint(bytes, &mut p) else {
            break;
        };
        let end = p.saturating_add(size as usize).min(bytes.len());
        if id == 0 {
            let mut q = p;
            if let Some(nl) = varint(bytes, &mut q) {
                let nl = nl as usize;
                if q + nl <= end
                    && let Ok(name) = std::str::from_utf8(&bytes[q..q + nl])
                {
                    out.insert(name.to_string(), bytes[q + nl..end].to_vec());
                }
            }
        }
        p = end;
    }
    out
}

pub struct ModuleHandle {
    pub(super) starts: std::sync::atomic::AtomicU64,
    pub engine: Engine,
    pub module: Module,
    pub bytes: Vec<u8>,
    pub sections: HashMap<String, Vec<u8>>,
    pub base_cache: Arc<Mutex<Option<Vec<u8>>>>,
    pub fuel_enabled: bool,
}

impl ModuleHandle {
    /// Compile the module. `consume_fuel` turns on Wasmi's (resumable) fuel
    /// metering in the engine; see `Sandbox::call_op` for how it is used.
    pub fn load(bytes: Vec<u8>, consume_fuel: bool) -> Result<Self, WasmiError> {
        let mut config = Config::default();
        config.consume_fuel(consume_fuel);
        let engine = Engine::new(&config);
        let module = Module::new(&engine, &bytes)?;
        let sections = custom_sections(&bytes);
        Ok(Self {
            starts: std::sync::atomic::AtomicU64::new(0),
            fuel_enabled: consume_fuel,
            engine,
            module,
            bytes,
            sections,
            base_cache: Arc::new(Mutex::new(None)),
        })
    }

    pub fn imports(&self) -> Vec<(String, String, String)> {
        self.module
            .imports()
            .map(|i| {
                let ty = format!("{:?}", i.ty());
                (i.module().to_string(), i.name().to_string(), ty)
            })
            .collect()
    }
    pub fn exports(&self) -> Vec<(String, String)> {
        self.module
            .exports()
            .map(|e| (e.name().to_string(), format!("{:?}", e.ty())))
            .collect()
    }
}

// ---- store data ----

struct HostData {
    interrupt_flag: Arc<AtomicBool>,
    interrupt_check: Arc<dyn Fn() -> bool + Send + Sync>,
    limiter: wasmi::StoreLimits,
}

pub struct SandboxOptions {
    pub seed: [i32; 2],
    pub memory_limit: u64,
    pub max_fuel: Option<u64>,
    pub fuel_slice: u64,
    pub typescript: bool,
    pub now_ms: f64,
    pub sync_functions: Vec<(String, HostFn)>,
    pub async_functions: Vec<(String, HostFn)>,
    pub interrupt: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
    /// Wasmi `StoreLimiter` memory cap in bytes (None = unlimited).
    pub wasmi_memory_limit: Option<usize>,
    /// Per-op-call cap on Wasmi fuel units when fuel metering is on.
    /// None = no cap beyond chunking (still resumable).
    pub outer_fuel_cap: Option<u64>,
}

impl Default for SandboxOptions {
    fn default() -> Self {
        Self {
            seed: [1, 0],
            memory_limit: 0,
            max_fuel: None,
            fuel_slice: 1_000_000,
            typescript: false,
            now_ms: 1_700_000_000_000.0,
            sync_functions: Vec::new(),
            async_functions: Vec::new(),
            interrupt: None,
            wasmi_memory_limit: None,
            outer_fuel_cap: None,
        }
    }
}

struct Pending {
    call: OpenCall,
    ok: bool,
    value: Result<Value, HostError>,
}

struct RunState {
    open: Vec<OpenCall>,
    used: u64,
    dropped: Vec<OpenCall>,
    pending: Vec<Pending>,
    busy: bool,
    exit_value: Option<Value>,
}

pub struct Sandbox {
    #[allow(dead_code)]
    store: Store<HostData>,
    func: Func,
    memory: Memory,
    stack_global: Global,
    handle: Arc<ModuleHandle>,
    vm: u32,
    opts: SandboxOptions,
    interrupt_flag: Arc<AtomicBool>,
    fn_names: Vec<String>,
    sync_handlers: HashMap<u32, HostFn>,
    async_handlers: HashMap<String, HostFn>,
    ns_targets: HashMap<String, u32>,
    namespaces: HashMap<String, u32>,
    ns_last: HashMap<String, (String, u32)>,
    fn_handles: HashMap<u32, u32>,
    atom_cache: Vec<Option<String>>,
    active: Option<RunState>,
    dead: Option<String>,
    origin_pending: bool,
    carry: u32,
    carry_vm: u32,
    pub last_run_fuel_used: u64,
    pub last_vm_run_wasmi_units: u64,
    pub total_vm_run_wasmi_units: u64,
    fuel_enabled: bool,
}

enum OpFail {
    Sandbox(SandboxError),
    OuterFuel,
}

impl Sandbox {
    pub fn new(handle: Arc<ModuleHandle>, opts: SandboxOptions) -> SResult<Self> {
        let interrupt_flag = Arc::new(AtomicBool::new(false));
        let interrupt_check: Arc<dyn Fn() -> bool + Send + Sync> =
            opts.interrupt.clone().unwrap_or_else(|| Arc::new(|| false));
        let limiter = {
            let mut b = StoreLimitsBuilder::new().instances(1).memories(1);
            if let Some(m) = opts.wasmi_memory_limit {
                b = b.memory_size(m);
            }
            b.build()
        };
        let mut store = Store::new(
            &handle.engine,
            HostData {
                interrupt_flag: interrupt_flag.clone(),
                interrupt_check,
                limiter,
            },
        );
        store.limiter(|d: &mut HostData| &mut d.limiter as &mut dyn wasmi::ResourceLimiter);
        let mut linker = <Linker<HostData>>::new(&handle.engine);
        linker
            .func_wrap(
                "env",
                "djs_interrupt",
                |caller: Caller<'_, HostData>| -> i32 {
                    let d = caller.data();
                    // A poll that throws says stop (JS): our closures are not expected to panic.
                    if d.interrupt_flag.load(Ordering::Relaxed) {
                        return 1;
                    }
                    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        (d.interrupt_check)()
                    })) {
                        Ok(true) => 1,
                        Ok(false) => 0,
                        Err(_) => 1,
                    }
                },
            )
            .map_err(|e| SandboxError::new(SandboxErrorKind::Misuse, format!("linker: {e}")))?;
        let instance = linker
            .instantiate_and_start(&mut store, &handle.module)
            .map_err(|e| {
                SandboxError::new(SandboxErrorKind::Misuse, format!("instantiate: {e}"))
            })?;
        let func = instance.get_func(&store, "djs").ok_or_else(|| {
            SandboxError::new(SandboxErrorKind::Misuse, "no `djs` export (another ABI)")
        })?;
        let memory = instance
            .get_memory(&store, "memory")
            .ok_or_else(|| SandboxError::new(SandboxErrorKind::Misuse, "no `memory` export"))?;
        let stack_global = instance
            .get_global(&store, "__stack_pointer")
            .ok_or_else(|| {
                SandboxError::new(SandboxErrorKind::Misuse, "no `__stack_pointer` export")
            })?;

        let mut sb = Self {
            store,
            func,
            memory,
            stack_global,
            handle: handle.clone(),
            vm: 0,
            opts,
            interrupt_flag,
            fn_names: Vec::new(),
            sync_handlers: HashMap::new(),
            async_handlers: HashMap::new(),
            ns_targets: HashMap::new(),
            namespaces: HashMap::new(),
            ns_last: HashMap::new(),
            fn_handles: HashMap::new(),
            atom_cache: Vec::new(),
            active: None,
            dead: None,
            origin_pending: true,
            carry: 0,
            carry_vm: 0,
            last_run_fuel_used: 0,
            last_vm_run_wasmi_units: 0,
            total_vm_run_wasmi_units: 0,
            fuel_enabled: handle.fuel_enabled,
        };
        // elasticStack() in JS, then the ABI check, base, vm_new.
        if sb.has_op("djs_elastic_stack") {
            sb.call_u("djs_elastic_stack", &[1], 0.0)?;
        }
        let abi = sb.call_i("djs_abi_version", &[], 0.0)?;
        if abi != ABI_VERSION {
            return Err(SandboxError::new(
                SandboxErrorKind::Misuse,
                format!("djs-wasm ABI {abi}, expected {ABI_VERSION}"),
            ));
        }
        sb.provide_base()?;
        sb.remember_base()?;
        let vm = sb.call_u_s(
            "vm_new",
            &[Val::I32(sb.opts.memory_limit as i32), Val::I32(0)],
        )?;
        if vm == 0 {
            return Err(SandboxError::new(
                SandboxErrorKind::Memory,
                "memory limit too small for the realm",
            ));
        }
        sb.vm = vm;
        // Same event and program get the same stream on a conflict retry.
        sb.call_u_s(
            "vm_set_random_seed",
            &[
                Val::I32(vm as i32),
                Val::I32(sb.opts.seed[0]),
                Val::I32(sb.opts.seed[1]),
            ],
        )?;
        let syncs = std::mem::take(&mut sb.opts.sync_functions);
        for (name, f) in &syncs {
            sb.add_function(name, Some(f.clone()), false)?;
        }
        sb.opts.sync_functions = syncs;
        let asyncs = std::mem::take(&mut sb.opts.async_functions);
        for (name, f) in &asyncs {
            sb.add_function(name, Some(f.clone()), true)?;
            sb.async_handlers.insert(name.clone(), f.clone());
        }
        sb.opts.async_functions = asyncs;
        // Freeze namespace member objects at their last member.
        let lasts: Vec<(String, String, u32)> = sb
            .ns_last
            .iter()
            .map(|(ns, (last, h))| (ns.clone(), last.clone(), *h))
            .collect();
        for (ns, last, h) in &lasts {
            let target = sb.ns_targets[ns];
            sb.define_on(target, last, *h, DEFINE_ENUMERABLE | DEFINE_FREEZE)?;
        }
        // Default globals: namespaces and identifier functions bind their own names.
        let globals = sb.default_globals();
        for (name, identity) in &globals {
            let h = sb.host_value(identity).ok_or_else(|| {
                SandboxError::new(
                    SandboxErrorKind::Misuse,
                    format!("global {name}: no host value {identity}"),
                )
            })?;
            let g = sb.call_u("vm_global", &[sb.vm as i32], 0.0)?;
            sb.define_on(g, name, h, DEFINE_READONLY)?;
            sb.handle_free(g);
        }
        Ok(sb)
    }

    pub fn build_hash(&mut self) -> SResult<String> {
        let h = self.call_u("djs_build_hash", &[], 0.0)?;
        Ok(format!("{h:08x}"))
    }

    pub fn available_ops(&mut self) -> SResult<Vec<String>> {
        let mut out = Vec::new();
        for (i, name) in ops::OPS.iter().enumerate() {
            if *name == "djs_has" {
                out.push(name.to_string()); // present: this probe is calling it
                continue;
            }
            if self.call_u_s("djs_has", &[Val::I32(i as i32)])? == 1 {
                out.push(name.to_string());
            }
        }
        Ok(out)
    }

    fn has_op(&mut self, name: &str) -> bool {
        let Some(idx) = ops::op_index("djs_has") else {
            return false;
        };
        let Some(target) = ops::op_index(name) else {
            return false;
        };
        let _ = idx;
        self.call_u_s("djs_has", &[Val::I32(target as i32)])
            .map(|v| v == 1)
            .unwrap_or(false)
    }

    pub fn dispose(&mut self) {
        if self.dead.is_none() && self.vm != 0 {
            let vm = self.vm;
            let _ = self.call_u_s("vm_free", &[Val::I32(vm as i32)]);
            self.dead = Some("disposed".to_string());
        }
    }

    fn default_globals(&self) -> Vec<(String, String)> {
        let mut out: Vec<(String, String)> = Vec::new();
        for name in &self.fn_names {
            if let Some((ns, _member)) = name.split_once('.') {
                if is_identifier(ns) && !out.iter().any(|(g, _)| g == ns) {
                    out.push((ns.to_string(), ns.to_string()));
                }
            } else if is_identifier(name) {
                out.push((name.clone(), name.clone()));
            }
        }
        out
    }

    fn host_value(&self, identity: &str) -> Option<u32> {
        if let Some(h) = self.namespaces.get(identity) {
            return Some(*h);
        }
        let id = self.fn_names.iter().position(|n| n == identity)? as u32 + 1;
        self.fn_handles.get(&id).copied()
    }

    fn namespace(&mut self, ns: &str) -> SResult<u32> {
        if let Some(o) = self.ns_targets.get(ns) {
            return Ok(*o);
        }
        let raw = self.call_u_s(
            "vm_new_object",
            &[Val::I32(self.vm as i32), Val::I32(NULL_PROTO as i32)],
        )?;
        let o = self.check_handle(raw)?;
        self.ns_targets.insert(ns.to_string(), o);
        self.namespaces.insert(ns.to_string(), o);
        Ok(o)
    }

    fn add_function(&mut self, name: &str, handler: Option<HostFn>, is_async: bool) -> SResult<()> {
        if self.fn_names.iter().any(|n| n == name) {
            return Err(SandboxError::new(
                SandboxErrorKind::Misuse,
                format!("host function {name}: defined twice"),
            ));
        }
        let member = name.rsplit('.').next().unwrap_or(name);
        let id = self.fn_names.len() as u32 + 1;
        self.fn_names.push(name.to_string());
        if let Some(h) = &handler
            && !is_async
        {
            self.sync_handlers.insert(id, h.clone());
        }
        let len = self.stage_text(member)?;
        let h = if is_async {
            self.call_u_s(
                "vm_new_async_host_function",
                &[
                    Val::I32(self.vm as i32),
                    Val::I32(id as i32),
                    Val::I32(len as i32),
                ],
            )?
        } else {
            self.call_u_s(
                "vm_new_host_function",
                &[
                    Val::I32(self.vm as i32),
                    Val::I32(id as i32),
                    Val::I32(len as i32),
                ],
            )?
        };
        let h = self.check_handle(h)?;
        self.fn_handles.insert(id, h);
        if let Some((ns, member_name)) = name.split_once('.')
            && is_identifier(ns)
            && is_identifier(member_name)
        {
            let target = self.namespace(ns)?;
            self.define_on(target, member_name, h, DEFINE_ENUMERABLE)?;
            self.ns_last
                .insert(ns.to_string(), (member_name.to_string(), h));
        }
        Ok(())
    }

    fn check_handle(&mut self, h: u32) -> SResult<u32> {
        if h == 0 {
            let t = self.out_text()?;
            Err(SandboxError::new(
                SandboxErrorKind::Memory,
                if t.is_empty() {
                    "out of memory".into()
                } else {
                    t
                },
            ))
        } else {
            Ok(h)
        }
    }

    fn provide_coded(&mut self) -> bool {
        let Some(bytes) = self.handle.sections.get("djs_base") else {
            return false;
        };
        let bytes = bytes.clone();
        let Ok(at) = self.call_u_s("djs_base_coded_ptr", &[Val::I32(bytes.len() as i32)]) else {
            return false;
        };
        if at == 0 {
            return false;
        }
        self.write_memory(at, &bytes).is_ok()
    }

    fn provide_base(&mut self) -> SResult<()> {
        let cached = self.handle.base_cache.lock().unwrap().clone();
        if let Some(bytes) = cached {
            let at = self.call_u_s("djs_base_inject_ptr", &[Val::I32(bytes.len() as i32)])?;
            if at != 0 {
                self.write_memory(at, &bytes)?;
                if self.call_u_s("djs_base_inject", &[])? == 1 {
                    return Ok(());
                }
            }
        }
        self.provide_coded();
        Ok(())
    }

    fn remember_base(&mut self) -> SResult<()> {
        {
            let cache = self.handle.base_cache.lock().unwrap();
            if cache.is_some() {
                return Ok(());
            }
        }
        self.provide_coded();
        let at = self.call_u("djs_base_ptr", &[], 0.0)?;
        if at == 0 {
            return Err(SandboxError::new(
                SandboxErrorKind::Misuse,
                "djs-wasm has no base image (no djs_base section?)",
            ));
        }
        let len = self.call_u("djs_base_len", &[], 0.0)? as usize;
        let bytes = self.read_memory(at, len)?;
        *self.handle.base_cache.lock().unwrap() = Some(bytes);
        Ok(())
    }

    // ---- low-level op calling ----

    fn call_raw(&mut self, inputs: &[Val], outputs: &mut [Val]) -> Result<(), OpFail> {
        if let Some(dead) = &self.dead {
            return Err(OpFail::Sandbox(SandboxError::new(
                SandboxErrorKind::Misuse,
                format!("sandbox is unusable: {dead}"),
            )));
        }
        if !self.fuel_enabled {
            return self
                .func
                .call(&mut self.store, inputs, outputs)
                .map_err(|e| self.trapify(e));
        }
        // Resumable chunked fuel: grant chunks until finished or the cap is hit.
        let chunk: u64 = 1_000_000;
        let cap = self.opts.outer_fuel_cap.unwrap_or(u64::MAX / 4);
        let mut granted: u64 = 0;
        let first_grant = chunk.min(cap);
        self.store
            .set_fuel(first_grant)
            .map_err(|e| self.trapify(e))?;
        granted += first_grant;
        let mut call = self
            .func
            .call_resumable(&mut self.store, inputs, outputs)
            .map_err(|e| self.trapify(e))?;
        loop {
            match call {
                ResumableCall::Finished => {
                    let remaining = self.store.get_fuel().unwrap_or(0);
                    let used = granted.saturating_sub(remaining);
                    self.last_vm_run_wasmi_units = used;
                    self.total_vm_run_wasmi_units =
                        self.total_vm_run_wasmi_units.saturating_add(used);
                    return Ok(());
                }
                ResumableCall::OutOfFuel(inv) => {
                    if granted >= cap {
                        // Drop the paused invocation: execution is abandoned mid-op.
                        return Err(OpFail::OuterFuel);
                    }
                    let grant = chunk.min(cap - granted);
                    self.store.set_fuel(grant).map_err(|e| self.trapify(e))?;
                    granted += grant;
                    call = inv
                        .resume(&mut self.store, outputs)
                        .map_err(|e| self.trapify(e))?;
                }
                ResumableCall::HostTrap(inv) => {
                    let e = inv.into_host_error();
                    return Err(self.trapify(e));
                }
            }
        }
    }

    fn trapify(&mut self, e: WasmiError) -> OpFail {
        let msg = self.trap_text(&e);
        self.dead = Some(format!("trapped ({msg})"));
        OpFail::Sandbox(SandboxError::new(
            SandboxErrorKind::Trap,
            format!("djs-wasm trapped: {msg}"),
        ))
    }

    fn trap_text(&mut self, e: &WasmiError) -> String {
        // Mirror trap.js: a wrapped stack pointer means stack overflow, and
        // calling any export would trap again, so do not read the panic text.
        let sp = match self.stack_global.get(&self.store) {
            Val::I32(v) => v as u32,
            _ => 0,
        };
        let mem_len = self.memory.data_size(&self.store);
        if sp as usize > mem_len {
            return format!("stack overflow: the engine's wasm stack is exhausted ({e})");
        }
        // Best-effort raw calls (bypass the dead check) for the panic message.
        let saved = self.dead.take();
        let text = (|| -> Option<String> {
            let ptr = self.call_best_effort("djs_panic_ptr", &[])?;
            let len = self.call_best_effort("djs_panic_len", &[])?;
            if len == 0 {
                return None;
            }
            let m = self.memory.data(&self.store);
            let end = (ptr as usize).checked_add(len as usize)?;
            if end > m.len() {
                return None;
            }
            Some(String::from_utf8_lossy(&m[ptr as usize..end]).into_owned())
        })();
        self.dead = saved;
        match text {
            Some(t) if !t.is_empty() => t,
            _ => {
                let s = e.to_string();
                if s.contains("unreachable") {
                    format!(
                        "engine panic (an engine bug; the release module has no panic messages): {s}"
                    )
                } else {
                    s
                }
            }
        }
    }

    fn call_best_effort(&mut self, name: &str, args: &[i32]) -> Option<u32> {
        let opnum = op(name);
        let mut inputs = vec![
            Val::I32(opnum),
            Val::I32(args.first().copied().unwrap_or(0)),
            Val::I32(args.get(1).copied().unwrap_or(0)),
            Val::I32(args.get(2).copied().unwrap_or(0)),
            Val::I32(args.get(3).copied().unwrap_or(0)),
            Val::I32(args.get(4).copied().unwrap_or(0)),
            Val::I32(args.get(5).copied().unwrap_or(0)),
            Val::F64(0.0.into()),
        ];
        if self.fuel_enabled {
            let _ = self.store.set_fuel(10_000_000);
        }
        let mut outputs = [Val::I32(0)];
        let r = if self.fuel_enabled {
            match self
                .func
                .call_resumable(&mut self.store, &inputs, &mut outputs)
            {
                Ok(ResumableCall::Finished) => Ok(()),
                Ok(ResumableCall::OutOfFuel(inv)) => {
                    let _ = self.store.set_fuel(10_000_000);
                    match inv.resume(&mut self.store, &mut outputs) {
                        Ok(ResumableCall::Finished) => Ok(()),
                        other => Err(format!("{other:?}")),
                    }
                }
                Ok(resum) => Err(format!("{resum:?}")),
                Err(e) => Err(e.to_string()),
            }
        } else {
            self.func
                .call(&mut self.store, &inputs, &mut outputs)
                .map_err(|e| e.to_string())
        };
        let _ = &mut inputs;
        match r {
            Ok(()) => match outputs[0] {
                Val::I32(v) => Some(v as u32),
                _ => None,
            },
            Err(_) => None,
        }
    }

    fn run_op(&mut self, name: &str, args: &[i32], t: f64) -> Result<i32, OpFail> {
        let opnum = op(name);
        let g = |i: usize| args.get(i).copied().unwrap_or(0);
        let inputs = vec![
            Val::I32(opnum),
            Val::I32(g(0)),
            Val::I32(g(1)),
            Val::I32(g(2)),
            Val::I32(g(3)),
            Val::I32(g(4)),
            Val::I32(g(5)),
            Val::F64(t.into()),
        ];
        let mut outputs = [Val::I32(0)];
        self.call_raw(&inputs, &mut outputs)?;
        match outputs[0] {
            Val::I32(v) => Ok(v),
            _ => Err(OpFail::Sandbox(SandboxError::new(
                SandboxErrorKind::Misuse,
                "bad djs result type",
            ))),
        }
    }

    fn map_op_err(&mut self, e: OpFail, opname: &str) -> SandboxError {
        match e {
            OpFail::Sandbox(s) => s,
            OpFail::OuterFuel => {
                self.dead = Some(format!("outer (wasmi) fuel cap exceeded during {opname}"));
                SandboxError::new(
                    SandboxErrorKind::Aborted,
                    format!(
                        "outer wasmi fuel cap exceeded during {opname}; sandbox marked dead (create a new one)"
                    ),
                )
            }
        }
    }

    /// Unsigned-returning op (`>>> 0` in JS).
    pub fn call_u(&mut self, name: &str, args: &[i32], _t: f64) -> SResult<u32> {
        self.call_u_s(name, &args.iter().map(|v| Val::I32(*v)).collect::<Vec<_>>())
    }
    pub fn call_i(&mut self, name: &str, args: &[i32], _t: f64) -> SResult<i32> {
        let v = self
            .run_op(name, args, 0.0)
            .map_err(|e| self.map_op_err(e, name))?;
        Ok(v)
    }
    /// args are positional values AFTER op: [a,b(i64),c,d,e,f]; floats passed by
    /// the dedicated helpers below.
    pub fn call_u_s(&mut self, name: &str, args: &[Val]) -> SResult<u32> {
        let mut ints = [0i32; 6];
        let mut t = 0.0f64;
        for (i, v) in args.iter().enumerate() {
            match v {
                Val::I32(x) => ints[i] = *x,
                Val::I64(x) => ints[i] = *x as i32,
                Val::F64(x) => t = x.to_float(),
                _ => ints[i] = 0,
            }
        }
        let opnum = op(name);
        let float_at = float_arg_pos(name);
        let final_args: [i32; 6] = if float_at == 1 {
            [ints[0], 0, 0, 0, 0, 0]
        } else if float_at == 2 {
            [ints[0], ints[1], 0, 0, 0, 0]
        } else if float_at == 4 {
            [ints[0], ints[1], ints[2], ints[3], 0, 0]
        } else {
            ints
        };
        let _ = opnum;
        let v = self
            .run_op_f(name, &final_args, t)
            .map_err(|e| self.map_op_err(e, name))?;
        Ok(v as u32)
    }

    fn run_op_f(&mut self, name: &str, args: &[i32; 6], t: f64) -> Result<i32, OpFail> {
        self.run_op(name, args, t)
    }

    // Dedicated helpers for float-taking ops (positional packing in call_u_s
    // would misplace a trailing F64, so callers use these):
    pub fn vm_set_now(&mut self, ms: f64) -> SResult<u32> {
        let v = self
            .run_op("vm_set_now", &[self.vm as i32, 0, 0, 0, 0, 0], ms)
            .map_err(|e| self.map_op_err(e, "vm_set_now"))?;
        Ok(v as u32)
    }
    pub fn vm_set_time_origin(&mut self, ms: f64) -> SResult<u32> {
        let v = self
            .run_op("vm_set_time_origin", &[self.vm as i32, 0, 0, 0, 0, 0], ms)
            .map_err(|e| self.map_op_err(e, "vm_set_time_origin"))?;
        Ok(v as u32)
    }
    pub fn vm_run_pos(&mut self, fuel: u32, left: f64) -> SResult<u32> {
        // Caller wraps with elastic handling; this is the raw op.
        let v = self.raw_vm_run(fuel, left)?;
        Ok(v)
    }

    fn raw_vm_run(&mut self, fuel: u32, left: f64) -> SResult<u32> {
        let v = self
            .run_op("vm_run", &[self.vm as i32, fuel as i32, 0, 0, 0, 0], left)
            .map_err(|e| match e {
                OpFail::OuterFuel => SandboxError::new(
                    SandboxErrorKind::Aborted,
                    "outer wasmi fuel cap exceeded during vm_run",
                ),
                OpFail::Sandbox(s) => s,
            })?;
        Ok(v as u32)
    }

    fn raw_fuel_used(&mut self) -> SResult<u32> {
        self.call_u_s("vm_fuel_used", &[Val::I32(self.vm as i32)])
    }

    fn vm_run_wrapped(&mut self, fuel: u32, left: f64, deadline: Option<Instant>) -> SResult<u32> {
        self.carry = 0;
        self.carry_vm = self.vm;
        let mut s = self.raw_vm_run(fuel, left)?;
        loop {
            if deadline.is_some_and(|dl| Instant::now() >= dl)
                || self.interrupt_flag.load(Ordering::Relaxed)
            {
                self.interrupt_flag.store(true, Ordering::Relaxed);
                return Err(SandboxError::new(
                    SandboxErrorKind::Aborted,
                    "the run was interrupted",
                ));
            }
            if s == STATUS_NEED_TABLES {
                self.carry = self.carry.saturating_add(self.raw_fuel_used()?);
                self.load_tables()?;
                let l = left - self.carry as f64;
                s = self.raw_vm_run(0, l)?;
            } else if s == STATUS_NEED_STACK {
                s = self.big_stack(|sb: &mut Self| {
                    loop {
                        if deadline.is_some_and(|dl| Instant::now() >= dl)
                            || sb.interrupt_flag.load(Ordering::Relaxed)
                        {
                            sb.interrupt_flag.store(true, Ordering::Relaxed);
                            return Err(SandboxError::new(
                                SandboxErrorKind::Aborted,
                                "the run was interrupted",
                            ));
                        }
                        sb.carry = sb.carry.saturating_add(sb.raw_fuel_used()?);
                        let l = left - sb.carry as f64;
                        let t = sb.raw_vm_run(0, l)?;
                        if t != STATUS_NEED_STACK {
                            break Ok(t);
                        }
                    }
                })?;
            } else {
                return Ok(s);
            }
        }
    }

    fn vm_fuel_used_wrapped(&mut self) -> SResult<u32> {
        let base = self.raw_fuel_used()?;
        Ok(if self.carry_vm == self.vm {
            base.saturating_add(self.carry)
        } else {
            base
        })
    }

    fn load_tables(&mut self) -> SResult<()> {
        let need = self.call_u_s("vm_tables_need", &[Val::I32(self.vm as i32)])?;
        for (family, name) in [(1u32, "djs_props"), (2u32, "djs_norm")] {
            if need & family == 0 {
                continue;
            }
            let Some(bytes) = self.handle.sections.get(name).cloned() else {
                return Err(SandboxError::new(
                    SandboxErrorKind::Misuse,
                    format!(
                        "djs-wasm: the program needs the module's Unicode tables (its {name} section), which this host cannot hand over"
                    ),
                ));
            };
            let at = self.call_u_s(
                "djs_tables_ptr",
                &[Val::I32(family as i32), Val::I32(bytes.len() as i32)],
            )?;
            if at == 0 {
                return Err(SandboxError::new(
                    SandboxErrorKind::Misuse,
                    format!("djs-wasm refused the {name} section pointer"),
                ));
            }
            self.write_memory(at, &bytes)?;
            if self.call_u_s("djs_tables_set", &[])? != 1 {
                return Err(SandboxError::new(
                    SandboxErrorKind::Misuse,
                    format!("djs-wasm refused the {name} section"),
                ));
            }
        }
        Ok(())
    }

    fn big_stack<T>(&mut self, f: impl FnOnce(&mut Self) -> SResult<T>) -> SResult<T> {
        let small = match self.stack_global.get(&self.store) {
            Val::I32(v) => v as u32,
            _ => 0,
        };
        let big = self.call_u_s("djs_stack", &[Val::I32(BIG_STACK as i32)])?;
        let _ = self.stack_global.set(&mut self.store, Val::I32(big as i32));
        let r = f(self);
        if r.is_ok() {
            let _ = self
                .stack_global
                .set(&mut self.store, Val::I32(small as i32));
            let _ = self.call_u_s("djs_stack", &[Val::I32(0)]);
        }
        r
    }

    fn vm_compile_wrapped(
        &mut self,
        goal: u32,
        name_len: u32,
        head_len: u32,
        src_len: u32,
    ) -> SResult<u32> {
        let args = [
            Val::I32(self.vm as i32),
            Val::I32(goal as i32),
            Val::I32(name_len as i32),
            Val::I32(head_len as i32),
            Val::I32(src_len as i32),
        ];
        let mut h = self.call_u_s("vm_compile_file", &args)?;
        if h == COMPILE_NEED_TABLES {
            self.load_tables()?;
            h = self.call_u_s("vm_compile_file", &args)?;
        }
        if h == COMPILE_NEED_STACK {
            h = self.big_stack(|sb| sb.call_u_s("vm_compile_file", &args))?;
        }
        Ok(h)
    }

    // ---- memory helpers ----

    pub fn read_memory(&mut self, ptr: u32, len: usize) -> SResult<Vec<u8>> {
        let data = self.memory.data(&self.store);
        let start = ptr as usize;
        let end = start
            .checked_add(len)
            .ok_or_else(|| SandboxError::new(SandboxErrorKind::Misuse, "memory range overflow"))?;
        if end > data.len() {
            return Err(SandboxError::new(
                SandboxErrorKind::Misuse,
                format!("memory read past end: {ptr}+{len} > {}", data.len()),
            ));
        }
        Ok(data[start..end].to_vec())
    }

    pub fn write_memory(&mut self, ptr: u32, bytes: &[u8]) -> SResult<()> {
        let data = self.memory.data_mut(&mut self.store);
        let start = ptr as usize;
        let end = start
            .checked_add(bytes.len())
            .ok_or_else(|| SandboxError::new(SandboxErrorKind::Misuse, "memory range overflow"))?;
        if end > data.len() {
            return Err(SandboxError::new(
                SandboxErrorKind::Misuse,
                format!(
                    "memory write past end: {ptr}+{} > {}",
                    bytes.len(),
                    data.len()
                ),
            ));
        }
        data[start..end].copy_from_slice(bytes);
        Ok(())
    }

    fn out_ptr(&mut self) -> SResult<u32> {
        self.call_u_s("djs_out_ptr", &[])
    }
    fn out_len(&mut self) -> SResult<u32> {
        self.call_u_s("djs_out_len", &[])
    }
    fn out_words(&mut self, n: usize) -> SResult<Vec<u32>> {
        if n == 0 {
            return Ok(Vec::new());
        }
        let at = self.out_ptr()?;
        let bytes = self.read_memory(
            at,
            n.checked_mul(4)
                .ok_or_else(|| SandboxError::new(SandboxErrorKind::Misuse, "out_words overflow"))?,
        )?;
        Ok(bytes
            .as_chunks::<4>()
            .0
            .iter()
            .map(|c| u32::from_le_bytes([c[0], c[1], c[2], c[3]]))
            .collect())
    }
    fn out_text(&mut self) -> SResult<String> {
        let len = self.out_len()? as usize;
        if len > 16 * 1024 * 1024 {
            return Err(SandboxError::new(
                SandboxErrorKind::Misuse,
                "out text too large",
            ));
        }
        let at = self.out_ptr()?;
        let b = self.read_memory(at, len)?;
        Ok(String::from_utf8_lossy(&b).into_owned())
    }

    pub fn stage(&mut self, bytes: &[u8]) -> SResult<u32> {
        let at = self.call_u_s("djs_staging", &[Val::I32(bytes.len() as i32)])?;
        if at == 0 && !bytes.is_empty() {
            return Err(SandboxError::new(
                SandboxErrorKind::Memory,
                "staging failed",
            ));
        }
        self.write_memory(at, bytes)?;
        Ok(at)
    }
    pub fn stage_text(&mut self, s: &str) -> SResult<u32> {
        self.stage(s.as_bytes())?;
        Ok(s.len() as u32)
    }

    fn handle_free(&mut self, h: u32) {
        if h != 0 {
            let _ = self.call_u_s(
                "vm_handle_free",
                &[Val::I32(self.vm as i32), Val::I32(h as i32)],
            );
        }
    }

    fn define_on(&mut self, obj: u32, name: &str, value: u32, flags: u32) -> SResult<()> {
        let len = self.stage_text(name)?;
        let r = self
            .run_op(
                "vm_define",
                &[
                    self.vm as i32,
                    obj as i32,
                    len as i32,
                    value as i32,
                    flags as i32,
                    0,
                ],
                0.0,
            )
            .map_err(|e| self.map_op_err(e, "vm_define"))?;
        if r != 0 {
            return Err(SandboxError::new(
                SandboxErrorKind::Memory,
                format!("cannot define {name}"),
            ));
        }
        Ok(())
    }

    pub fn to_handle(&mut self, v: &Value) -> SResult<u32> {
        if matches!(v, Value::Undefined) {
            return Ok(0);
        }
        let bytes = encode_wire(v).map_err(|m| SandboxError::new(SandboxErrorKind::Misuse, m))?;
        self.stage(&bytes)?;
        let h = self.call_u_s(
            "vm_decode_wire",
            &[Val::I32(self.vm as i32), Val::I32(bytes.len() as i32)],
        )?;
        self.check_handle(h)
    }

    fn arena(&mut self) -> SResult<Vec<u8>> {
        let ptr = self.call_u_s("vm_arena_ptr", &[Val::I32(self.vm as i32)])?;
        let len = self.call_u_s("vm_arena_len", &[Val::I32(self.vm as i32)])? as usize;
        if len > 512 * 1024 * 1024 {
            return Err(SandboxError::new(
                SandboxErrorKind::Misuse,
                "arena too large to copy",
            ));
        }
        self.read_memory(ptr, len)
    }

    pub fn read_handle(&mut self, h: u32) -> SResult<Value> {
        self.call_u_s(
            "vm_handle_bits",
            &[Val::I32(self.vm as i32), Val::I32(h as i32)],
        )?;
        let w = self.out_words(2)?;
        let mem = self.arena()?;
        reader::read_value(&mem, w[0], w[1], &mut self.atom_cache)
            .map_err(|m| SandboxError::new(SandboxErrorKind::Misuse, m))
    }

    fn display(&mut self, h: u32) -> SResult<String> {
        let n = self.call_u_s(
            "vm_display",
            &[Val::I32(self.vm as i32), Val::I32(h as i32)],
        )? as usize;
        if n > 16 * 1024 * 1024 {
            return Err(SandboxError::new(
                SandboxErrorKind::Misuse,
                "display too large",
            ));
        }
        let at = self.out_ptr()?;
        let b = self.read_memory(at, n)?;
        Ok(String::from_utf8_lossy(&b).into_owned())
    }

    // ---- run lifecycle ----

    pub fn begin(&mut self, code: &str, params: &[(String, Value)]) -> SResult<()> {
        if self.active.is_some() {
            return Err(SandboxError::new(
                SandboxErrorKind::Misuse,
                "a run is in progress",
            ));
        }
        if let Some(dead) = &self.dead {
            return Err(SandboxError::new(
                SandboxErrorKind::Misuse,
                format!("sandbox is unusable: {dead}"),
            ));
        }
        self.enter(code, params)?;
        self.active = Some(RunState {
            open: Vec::new(),
            used: 0,
            dropped: Vec::new(),
            pending: Vec::new(),
            busy: false,
            exit_value: None,
        });
        Ok(())
    }

    fn enter(&mut self, code: &str, params: &[(String, Value)]) -> SResult<()> {
        // params -> handles (wire)
        let mut handles: Vec<u32> = Vec::new();
        for (_, v) in params {
            match self.to_handle(v) {
                Ok(h) => handles.push(h),
                Err(e) => {
                    for h in handles {
                        if h != 0 {
                            self.handle_free(h);
                        }
                    }
                    return Err(e);
                }
            }
        }
        let names: Vec<String> = params.iter().map(|(k, _)| k.clone()).collect();
        let head = names.join("\n");
        let mut all: Vec<u8> = Vec::new();
        // filename "" (as JS when no filename option), then head, then src.
        all.extend_from_slice(head.as_bytes());
        all.extend_from_slice(code.as_bytes());
        let head_len = head.len() as u32;
        let src_len = code.len() as u32;
        if let Err(e) = self.stage(&all) {
            for h in handles {
                if h != 0 {
                    self.handle_free(h);
                }
            }
            return Err(e);
        }
        let goal: u32 = 1 | if self.opts.typescript { 2 } else { 0 };
        let f = self.vm_compile_wrapped(goal, 0, head_len, src_len);
        let f = match f {
            Ok(f) => f,
            Err(e) => {
                for h in handles {
                    if h != 0 {
                        self.handle_free(h);
                    }
                }
                return Err(e);
            }
        };
        if f == 0 {
            let msg = self.out_text().unwrap_or_default();
            for h in handles {
                if h != 0 {
                    self.handle_free(h);
                }
            }
            if let Some(rest) = msg.strip_prefix("SyntaxError") {
                let mut err =
                    SandboxError::new(SandboxErrorKind::Syntax, format!("SyntaxError{rest}"));
                if let Some(pos) = rest.rfind(" at ") {
                    let tail = &rest[pos + 4..];
                    let parts: Vec<&str> = tail.split(':').collect();
                    if parts.len() == 2 {
                        err.line = parts[0].trim().parse().ok();
                        err.column = parts[1].trim().parse().ok();
                        err.message = format!("SyntaxError{}", &rest[..pos]);
                    }
                }
                return Err(err);
            }
            return Err(SandboxError::new(SandboxErrorKind::Memory, msg));
        }
        // argv words staged, then vm_call
        let mut args_bytes: Vec<u8> = Vec::new();
        for h in &handles {
            args_bytes.extend_from_slice(&h.to_le_bytes());
        }
        self.stage(&args_bytes)?;
        let argc = handles.len() as i32;
        let r = self
            .run_op("vm_call", &[self.vm as i32, f as i32, 0, argc, 0, 0], 0.0)
            .map_err(|e| self.map_op_err(e, "vm_call"))?;
        self.handle_free(f);
        for h in handles {
            if h != 0 {
                self.handle_free(h);
            }
        }
        if r != 0 {
            return Err(SandboxError::new(
                SandboxErrorKind::Misuse,
                "a call is already in progress",
            ));
        }
        self.origin_pending = true;
        Ok(())
    }

    pub fn calls(&self) -> Vec<OpenCall> {
        self.active
            .as_ref()
            .map(|r| r.open.clone())
            .unwrap_or_default()
    }
    pub fn dropped(&self) -> Vec<OpenCall> {
        self.active
            .as_ref()
            .map(|r| r.dropped.clone())
            .unwrap_or_default()
    }
    pub fn run_fuel_used(&self) -> u64 {
        self.active.as_ref().map(|r| r.used).unwrap_or(0)
    }
    pub fn run_active(&self) -> bool {
        self.active.is_some()
    }

    pub fn settle(&mut self, id: u32, outcome: Result<Value, HostError>) -> SResult<()> {
        let (call, busy) = {
            let run = self
                .active
                .as_mut()
                .ok_or_else(|| SandboxError::new(SandboxErrorKind::Misuse, "the run has ended"))?;
            if let Some(pos) = run.dropped.iter().position(|c| c.id == id) {
                let _ = pos;
                return Ok(()); // dropped: settling is a no-op (JS)
            }
            let pos = run.open.iter().position(|c| c.id == id).ok_or_else(|| {
                SandboxError::new(SandboxErrorKind::Misuse, format!("no open call {id}"))
            })?;
            let call = run.open.remove(pos);
            (call, run.busy)
        };
        let ok = outcome.is_ok();
        if busy {
            if let Some(run) = self.active.as_mut() {
                run.pending.push(Pending {
                    call,
                    ok,
                    value: outcome,
                });
            }
            return Ok(());
        }
        self.deliver(&call, ok, outcome)
    }

    fn deliver(
        &mut self,
        call: &OpenCall,
        _ok: bool,
        outcome: Result<Value, HostError>,
    ) -> SResult<()> {
        match outcome {
            Ok(v) => {
                if let Some(run) = self.active.as_mut() {
                    let _ = run;
                }
                self.complete(call.id, true, Ok(v))
            }
            Err(e) => {
                if e.kind_err == -1 {
                    // RunExit: applied before the next slice.
                    let val = e
                        .props
                        .into_iter()
                        .find(|(k, _)| k == "value")
                        .map(|(_, v)| v)
                        .unwrap_or(Value::Undefined);
                    if let Some(run) = self.active.as_mut() {
                        run.exit_value = Some(val);
                    }
                    Ok(())
                } else {
                    self.complete(call.id, false, Err(e))
                }
            }
        }
    }

    fn complete(
        &mut self,
        call_id: u32,
        ok_in: bool,
        outcome: Result<Value, HostError>,
    ) -> SResult<()> {
        let mut ok = ok_in;
        let mut outcome = outcome;
        let mut h: u32 = 0;
        if ok {
            let v = outcome.clone().unwrap_or(Value::Undefined);
            match self.to_handle(&v) {
                Ok(hh) => h = hh,
                Err(e) => {
                    ok = false;
                    outcome = Err(HostError::type_error(e.message));
                }
            }
        }
        if !ok {
            let e = outcome.unwrap_err();
            let msg_len = self.stage_text(&e.message)?;
            let kind = if e.kind_err == 1 {
                1
            } else if e.kind_err == 2 {
                2
            } else {
                0
            };
            h = self.call_u_s(
                "vm_new_error",
                &[
                    Val::I32(self.vm as i32),
                    Val::I32(kind),
                    Val::I32(msg_len as i32),
                ],
            )?;
            h = self.check_handle(h)?;
            for (key, v) in &e.props {
                if key == "name"
                    || key == "message"
                    || key == "stack"
                    || matches!(v, Value::Undefined)
                {
                    continue;
                }
                if let Ok(p) = self.to_handle(v) {
                    let _ = self.define_on(h, key, p, DEFINE_ENUMERABLE);
                    if p != 0 {
                        self.handle_free(p);
                    }
                }
            }
        }
        // vm_resolve_host_call(vm, callId, ok, h) — JS positional order.
        self.run_op(
            "vm_resolve_host_call",
            &[
                self.vm as i32,
                call_id as i32,
                if ok { 1 } else { 0 },
                h as i32,
                0,
                0,
            ],
            0.0,
        )
        .map_err(|e| self.map_op_err(e, "vm_resolve_host_call"))?;
        if h != 0 {
            self.handle_free(h);
        }
        Ok(())
    }

    fn set_clock(&mut self) -> SResult<()> {
        let ms = self.opts.now_ms;
        self.vm_set_now(ms)?;
        if self.origin_pending {
            self.origin_pending = false;
            self.vm_set_time_origin(ms)?;
        }
        self.call_u_s(
            "vm_set_time_zone_offset",
            &[Val::I32(self.vm as i32), Val::I32(0)],
        )?;
        Ok(())
    }

    fn end_active(&mut self) {
        if let Some(r) = &self.active {
            self.last_run_fuel_used = r.used;
        }
        self.active = None;
    }

    fn abandon(&mut self, err: &SandboxError) {
        if self.dead.is_none() && err.kind != SandboxErrorKind::Trap {
            let _ = self.call_u_s("vm_abort", &[Val::I32(self.vm as i32)]);
        }
        self.interrupt_flag.store(false, Ordering::Relaxed);
        self.end_active();
    }

    /// Cancel a pending (idle) run: the JS equivalent is `advance` with an
    /// already-aborted signal, which abandons the VM call. Returns the
    /// dropped open calls.
    pub fn cancel_pending(&mut self, _reason: &str) -> Vec<OpenCall> {
        let mut dropped = Vec::new();
        if let Some(run) = self.active.take() {
            self.last_run_fuel_used = run.used;
            dropped = run.open.clone();
        }
        if self.dead.is_none() {
            self.interrupt_flag.store(true, Ordering::Relaxed);
            let _ = self.call_u_s("vm_abort", &[Val::I32(self.vm as i32)]);
            self.interrupt_flag.store(false, Ordering::Relaxed);
        }
        dropped
    }

    pub fn advance(&mut self) -> SResult<AdvanceOutcome> {
        self.advance_with(None, None)
    }

    pub fn advance_with(
        &mut self,
        step_fuel: Option<u64>,
        deadline: Option<Instant>,
    ) -> SResult<AdvanceOutcome> {
        if self.active.is_none() {
            return Err(SandboxError::new(
                SandboxErrorKind::Misuse,
                "the run has ended",
            ));
        }
        match self.drive(step_fuel, deadline) {
            Ok(outcome) => {
                match &outcome {
                    AdvanceOutcome::Idle => {}
                    _ => self.end_active(),
                }
                Ok(outcome)
            }
            Err(e) => {
                self.abandon(&e);
                Err(e)
            }
        }
    }

    fn settled_result(&mut self) -> SResult<Option<(u32, bool)>> {
        let p = self.call_u_s("vm_outcome", &[Val::I32(self.vm as i32)])?;
        if p == 0 {
            return Ok(None);
        }
        let ps = self.promise_state(p)?;
        if ps < 2 {
            self.handle_free(p);
            return Ok(None);
        }
        let r = self.out_words(1)?[0];
        self.handle_free(p);
        Ok(Some((r, ps == 3)))
    }

    fn promise_state(&mut self, h: u32) -> SResult<u32> {
        self.call_u_s(
            "vm_promise_state",
            &[Val::I32(self.vm as i32), Val::I32(h as i32)],
        )
    }

    fn drop_open(&mut self) -> SResult<()> {
        self.call_u_s("vm_abort", &[Val::I32(self.vm as i32)])?;
        if let Some(run) = self.active.as_mut() {
            let open: Vec<OpenCall> = std::mem::take(&mut run.open);
            run.dropped.extend(open);
        }
        Ok(())
    }

    fn outcome(&mut self, h: u32, threw_in: bool) -> SResult<Outcome> {
        let ps = self.promise_state(h)?;
        if ps == 1 {
            self.handle_free(h);
            return Err(SandboxError::new(
                SandboxErrorKind::Stalled,
                "the result is a promise that never settles",
            ));
        }
        let (mut h, mut threw) = (h, threw_in);
        if ps >= 2 {
            let r = self.out_words(1)?[0];
            self.handle_free(h);
            h = r;
            threw = ps == 3;
        }
        if threw {
            let message = self.display(h).unwrap_or_default();
            let value = self.read_handle(h).ok();
            self.handle_free(h);
            let mut e = SandboxError::new(SandboxErrorKind::Threw, message);
            e.value = value.map(Box::new);
            Ok(Outcome::Threw(e))
        } else {
            let v = self.read_handle(h)?;
            self.handle_free(h);
            Ok(Outcome::Done(v))
        }
    }

    fn read_call(&mut self, argc: u32) -> SResult<(u32, u32, Vec<Value>, Option<String>)> {
        let mem = self.arena()?;
        self.read_call_with_mem(argc, &mem)
    }

    fn read_call_with_mem(
        &mut self,
        argc: u32,
        mem: &[u8],
    ) -> SResult<(u32, u32, Vec<Value>, Option<String>)> {
        let n = 4usize.saturating_add(2 * argc as usize);
        let w = self.out_words(n)?;
        let call_id = w[0];
        let fn_id = w[1];
        let mut args = Vec::new();
        let mut unreadable: Option<String> = None;
        for i in 0..argc as usize {
            let lo = w[4 + 2 * i];
            let hi = w[5 + 2 * i];
            match reader::read_value(mem, lo, hi, &mut self.atom_cache) {
                Ok(v) => args.push(v),
                Err(m) => {
                    if unreadable.is_none() {
                        unreadable = Some(format!("argument {}: {m}", i + 1));
                    }
                    args.push(Value::Undefined);
                }
            }
        }
        Ok((call_id, fn_id, args, unreadable))
    }

    fn call_info_with_mem(
        &mut self,
        call_id: u32,
        mem: &[u8],
    ) -> SResult<(u32, u32, Vec<Value>, Option<String>)> {
        let argc = self.call_u_s(
            "vm_host_call_info",
            &[Val::I32(self.vm as i32), Val::I32(call_id as i32)],
        )?;
        self.read_call_with_mem(argc, mem)
    }

    fn drive(
        &mut self,
        step_fuel: Option<u64>,
        deadline: Option<Instant>,
    ) -> SResult<AdvanceOutcome> {
        let slice = self.opts.fuel_slice.max(1);
        let max_fuel = self.opts.max_fuel.unwrap_or(u64::MAX);
        let budget = step_fuel.unwrap_or(u64::MAX);
        if let Some(r) = self.active.as_mut() {
            r.busy = true;
        }
        let result = self.drive_inner(slice, max_fuel, budget, deadline);
        if let Some(r) = self.active.as_mut() {
            r.busy = false;
        }
        result
    }

    fn drive_inner(
        &mut self,
        slice: u64,
        max_fuel: u64,
        budget: u64,
        deadline: Option<Instant>,
    ) -> SResult<AdvanceOutcome> {
        let start_used = self.active.as_ref().map(|r| r.used).unwrap_or(0);
        loop {
            // apply pending settlements (only reachable if settle raced a busy step)
            let pending: Vec<Pending> = {
                let run = self.active.as_mut().unwrap();
                std::mem::take(&mut run.pending)
            };
            for p in pending {
                let ok = p.ok;
                self.deliver(&p.call, ok, p.value)?;
            }
            if let Some(exit) = self.active.as_ref().and_then(|r| r.exit_value.clone()) {
                self.drop_open()?;
                return Ok(AdvanceOutcome::DoneExited(exit));
            }
            if let Some(dl) = deadline
                && Instant::now() >= dl
            {
                self.interrupt_flag.store(true, Ordering::Relaxed);
                return Err(SandboxError::new(
                    SandboxErrorKind::Aborted,
                    "the step was aborted (deadline)",
                ));
            }
            if self.interrupt_flag.load(Ordering::Relaxed)
                || (self.opts.interrupt.as_ref().map(|f| f()).unwrap_or(false))
            {
                return Err(SandboxError::new(
                    SandboxErrorKind::Aborted,
                    "the run was interrupted",
                ));
            }
            let used = self.active.as_ref().map(|r| r.used).unwrap_or(0);
            let left_by_budget = budget.saturating_sub(used.saturating_sub(start_used));
            let left_by_max = max_fuel.saturating_sub(used);
            let left = left_by_budget.min(left_by_max).max(1);
            self.set_clock()?;
            let fuel_arg = slice.min(left);
            let fut = fuel_arg as u32;
            let ft = fm(left);
            let st = self.vm_run_wrapped(fut, ft, deadline)?;
            let newly_used = if st == STATUS_OUT_OF_BUDGET {
                left
            } else {
                self.vm_fuel_used_wrapped()? as u64
            };
            if let Some(run) = self.active.as_mut() {
                run.used = run.used.saturating_add(newly_used);
            }
            let used_now = self.active.as_ref().map(|r| r.used).unwrap_or(0);

            // Collect new async host calls. The batch is capped before any
            // argument is read, the arena is copied once for the whole
            // batch, and the deadline is re-checked between calls.
            let n = self.call_u_s("vm_new_host_calls", &[Val::I32(self.vm as i32)])? as usize;
            if n > MAX_NEW_CALLS_PER_STEP {
                return Err(SandboxError::new(
                    SandboxErrorKind::Misuse,
                    "too many pending host calls in one step",
                ));
            }
            let ids = self.out_words(n)?;
            let mem = if ids.is_empty() {
                Vec::new()
            } else {
                self.arena()?
            };
            let mut rejected = false;
            for call_id in ids {
                if let Some(dl) = deadline
                    && Instant::now() >= dl
                {
                    self.interrupt_flag.store(true, Ordering::Relaxed);
                    return Err(SandboxError::new(
                        SandboxErrorKind::Aborted,
                        "the step was aborted (deadline)",
                    ));
                }
                let (cid, fn_id, cargs, unreadable) = self.call_info_with_mem(call_id, &mem)?;
                if let Some(u) = unreadable {
                    self.complete(cid, false, Err(HostError::type_error(u)))?;
                    rejected = true;
                    continue;
                }
                let fn_name = self
                    .fn_names
                    .get((fn_id.wrapping_sub(1)) as usize)
                    .cloned()
                    .unwrap_or_else(|| format!("#{fn_id}"));
                let call = OpenCall {
                    id: cid,
                    fn_name,
                    args: cargs,
                };
                if let Some(run) = self.active.as_mut() {
                    if let Some(existing) = run.open.iter_mut().find(|c| c.id == cid) {
                        *existing = call;
                    } else {
                        run.open.push(call);
                    }
                }
            }

            match st {
                STATUS_DONE | STATUS_THREW => {
                    let h = self.call_u_s("vm_result", &[Val::I32(self.vm as i32)])?;
                    let threw = st == STATUS_THREW;
                    return match self.outcome(h, threw)? {
                        Outcome::Done(v) => Ok(AdvanceOutcome::Done(v)),
                        Outcome::Threw(e) => Ok(AdvanceOutcome::Threw(e)),
                    };
                }
                STATUS_INTERRUPTED => {
                    return Err(SandboxError::new(
                        SandboxErrorKind::Aborted,
                        "the run was interrupted",
                    ));
                }
                STATUS_OUT_OF_FUEL | STATUS_OUT_OF_BUDGET => {
                    if used_now >= max_fuel {
                        return Err(SandboxError::new(
                            SandboxErrorKind::Fuel,
                            format!("out of fuel after {used_now} units"),
                        ));
                    }
                    if used_now.saturating_sub(start_used) >= budget {
                        return Err(SandboxError::new(
                            SandboxErrorKind::Fuel,
                            format!("the step ran out of its fuel ({budget} units)"),
                        ));
                    }
                    continue;
                }
                STATUS_HOST_OUT_OF_MEMORY => {
                    return Err(SandboxError::new(
                        SandboxErrorKind::Memory,
                        "out of host memory",
                    ));
                }
                STATUS_IDLE => {
                    if rejected {
                        continue;
                    }
                    match self.settled_result()? {
                        None => return Ok(AdvanceOutcome::Idle),
                        Some((h, threw)) => {
                            self.drop_open()?;
                            return match self.outcome(h, threw)? {
                                Outcome::Done(v) => Ok(AdvanceOutcome::Done(v)),
                                Outcome::Threw(e) => Ok(AdvanceOutcome::Threw(e)),
                            };
                        }
                    }
                }
                STATUS_HOST_CALL => {
                    if used_now >= max_fuel {
                        return Err(SandboxError::new(
                            SandboxErrorKind::Fuel,
                            format!("out of fuel after {used_now} units"),
                        ));
                    }
                    let argc = self.call_u_s("vm_host_call", &[Val::I32(self.vm as i32)])?;
                    let (call_id, fn_id, cargs, unreadable) = self.read_call(argc)?;
                    if let Some(u) = unreadable {
                        self.complete(call_id, false, Err(HostError::type_error(u)))?;
                        continue;
                    }
                    let handler = self.sync_handlers.get(&fn_id).cloned();
                    match handler {
                        Some(f) => {
                            let res =
                                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                                    f(&cargs)
                                }));
                            let outcome = match res {
                                Ok(r) => r,
                                Err(_) => Err(HostError::new("host function panicked")),
                            };
                            match outcome {
                                Ok(v) => self.complete(call_id, true, Ok(v))?,
                                Err(e) if e.kind_err == -1 => {
                                    let val = e
                                        .props
                                        .into_iter()
                                        .find(|(k, _)| k == "value")
                                        .map(|(_, v)| v)
                                        .unwrap_or(Value::Undefined);
                                    if let Some(run) = self.active.as_mut() {
                                        run.exit_value = Some(val);
                                    }
                                    continue;
                                }
                                Err(e) => self.complete(call_id, false, Err(e))?,
                            }
                        }
                        None => {
                            self.complete(
                                call_id,
                                false,
                                Err(HostError::type_error(format!(
                                    "unknown host function {fn_id}"
                                ))),
                            )?;
                        }
                    }
                    continue;
                }
                _ => {
                    // JS drive returns undefined here; mirror as Done(undefined).
                    return Ok(AdvanceOutcome::Done(Value::Undefined));
                }
            }
        }
    }

    /// Convenience: begin + drive to completion, invoking async handlers as
    /// calls open. `deadline` bounds compute between slices; if the run goes
    /// idle with open calls whose handler is absent, it returns Idle-handled
    /// by the caller via host-driven `begin`; here absent handlers settle as
    /// a TypeError so the loop cannot spin.
    pub fn run_to_completion(
        &mut self,
        code: &str,
        params: &[(String, Value)],
        deadline: Option<Instant>,
    ) -> SResult<Value> {
        self.begin(code, params)?;
        loop {
            match self.advance_with(None, deadline)? {
                AdvanceOutcome::Done(v) => return Ok(v),
                AdvanceOutcome::DoneExited(v) => return Ok(v),
                AdvanceOutcome::Threw(e) => return Err(e),
                AdvanceOutcome::Idle => {
                    let calls = self.calls();
                    if calls.is_empty() {
                        // Waiting on nothing (JS: run ends undefined).
                        self.end_active();
                        return Ok(Value::Undefined);
                    }
                    let mut progressed = false;
                    for call in &calls {
                        if let Some(f) = self.async_handlers.get(&call.fn_name).cloned() {
                            if let Some(dl) = deadline
                                && Instant::now() >= dl
                            {
                                self.interrupt_flag.store(true, Ordering::Relaxed);
                                let e = SandboxError::new(
                                    SandboxErrorKind::Aborted,
                                    "deadline waiting for async host calls",
                                );
                                self.abandon(&e);
                                return Err(e);
                            }
                            let outcome = f(&call.args);
                            self.settle(call.id, outcome)?;
                            progressed = true;
                        } else {
                            self.settle(
                                call.id,
                                Err(HostError::type_error(format!(
                                    "unknown host function {}",
                                    call.fn_name
                                ))),
                            )?;
                            progressed = true;
                        }
                    }
                    if !progressed {
                        let e = SandboxError::new(
                            SandboxErrorKind::Stalled,
                            "waiting on open calls with no handler",
                        );
                        self.abandon(&e);
                        return Err(e);
                    }
                }
            }
        }
    }

    pub fn debug_vm_abort(&mut self) -> SResult<u32> {
        self.call_u_s("vm_abort", &[Val::I32(self.vm as i32)])
    }

    pub fn set_outer_fuel_cap(&mut self, cap: Option<u64>) {
        self.opts.outer_fuel_cap = cap;
    }
}

enum Outcome {
    Done(Value),
    Threw(SandboxError),
}

fn fm(left: u64) -> f64 {
    if left == u64::MAX {
        f64::INFINITY
    } else {
        left as f64
    }
}

pub fn float_arg_pos(name: &str) -> usize {
    match name {
        "vm_set_now" | "vm_set_time_origin" => 1,
        "vm_run" => 2,
        "vm_resolve_host_call_at" => 4,
        _ => 0,
    }
}

pub fn is_identifier(s: &str) -> bool {
    let mut chars = s.chars();
    match chars.next() {
        Some(c) if c.is_ascii_alphabetic() || c == '_' || c == '$' => {}
        _ => return false,
    }
    s.chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '$')
}
