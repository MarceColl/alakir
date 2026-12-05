//! Elm-Wasm Durable Object & Worker execution engine (`wasmtime`), actor scheduler,
//! 1-RTT HTTP/Call update & lock-free `view` paths, durable outbox `EffectRunner`,
//! structured log ring buffer, `DestroySelf` lifecycle GC, and idle hibernation.
//!
//! Because `Actor::update(state, msg, ctx) -> (state', Vec<Cmd>)` is 100% pure with zero host imports:
//! - Every step runs on a blocking pool with strict `wasmtime` fuel & memory caps.
//! - Wasm ABI v1 (CBOR) is negotiated automatically via `alakir_abi_version() -> 1` with v0 JSON fallback.
//! - Clock (`now_ms`), entropy (`rng_seed`), resolved `env`/secrets, and `logs` flow through `Ctx`.
//! - Slow effects (`HttpFetch`, `QueryDb`, cross-shard `CallDo`/`CastDo`/`SendDo`) run outside
//!   the DO lock with strict single-flight tracking (`Running` vs `CooldownUntil`).

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use alakir_core::capabilities::{Capabilities, CasOp, DoOp};
use alakir_core::do_shard::{
    EffectKind, ObjectKey, PendingEffect, ShardCmd, ShardOutcome, ShardState, StepCommit,
};
use alakir_core::safekeeper::Lsn;
use alakir_core::types::{
    BlobRef, CAS_SPILL_THRESHOLD_BYTES, CasDigest, DbName, DoClassSpec, NodeId, ShardId,
    WorkerName, WorkerSpec,
};
use alakir_sdk::{
    Cmd, EffectOutput, HttpRequest, HttpResponse, LogEntry, Msg, ObjectKey as SdkObjectKey,
    SqlParam, StepContext, StepInput, StepOutput, ViewContext, ViewInput, ViewOutput, decode_cbor,
    encode_cbor,
};
use serde::Deserialize;
use tokio::sync::{Mutex, oneshot};
use tokio::task::JoinSet;
use wasmtime::{Config, Engine, Instance, Module, Store, StoreLimits, StoreLimitsBuilder, Trap};

use crate::api::WorkerLogEntryView;
use crate::do_shard::diff_state_pages;
use crate::runtime::BoxFuture;

pub const DEFAULT_DO_LEASE_TTL_MS: u64 = 4_000;
pub const DEFAULT_DO_FENCE_MARGIN_MS: u64 = 800;
pub const DEFAULT_DO_REPLY_TIMEOUT_MS: u64 = 5_000;
pub const MAX_REQUEST_WORKER_TURNS: usize = 32;
const DEFAULT_REQUEST_WORKER_TIMEOUT_MS: u64 = 30_000;
const DEFAULT_MAX_FUEL: u64 = 10_000_000;
const DEFAULT_MAX_MEMORY_MB: u32 = 32;
const DEFAULT_MAX_OUTPUT_BYTES: usize = 8 * 1024 * 1024;
const EFFECT_RETRY_COOLDOWN_MS: u64 = 750;
const MAX_LOGS_PER_WORKER: usize = 500;

#[derive(Debug, Deserialize)]
struct AssetManifestEntry {
    digest: CasDigest,
    #[serde(default)]
    content_type: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WasmExecError {
    Compile(String),
    OutOfFuel,
    Trap(String),
    InvalidOutput(String),
}

impl std::fmt::Display for WasmExecError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Compile(e) => write!(f, "wasm compile error: {e}"),
            Self::OutOfFuel => write!(f, "wasm fuel exhausted"),
            Self::Trap(e) => write!(f, "wasm trap: {e}"),
            Self::InvalidOutput(e) => write!(f, "invalid wasm output: {e}"),
        }
    }
}

impl std::error::Error for WasmExecError {}

struct WasmStoreData {
    limits: StoreLimits,
}

/// Compiled Wasmtime module paired with its detected Alakir ABI version (`0` = JSON, `1` = CBOR).
#[derive(Clone)]
pub struct CompiledModule {
    pub module: Arc<Module>,
    pub abi_version: u32,
}

/// Shared `wasmtime` engine caching compiled `CompiledModule`s once per content-addressed `CasDigest`.
///
/// Uses a single-flight `compile_lock` so a burst of concurrent cold requests after a node reboot
/// compiles each `CasDigest` strictly once instead of triggering a Cranelift CPU thundering herd.
pub struct WasmActorEngine {
    engine: Engine,
    cache: RwLock<BTreeMap<CasDigest, CompiledModule>>,
    compile_lock: std::sync::Mutex<()>,
}

impl WasmActorEngine {
    pub fn new() -> Result<Self, WasmExecError> {
        let mut cfg = Config::new();
        cfg.consume_fuel(true);
        let engine = Engine::new(&cfg).map_err(|e| WasmExecError::Compile(e.to_string()))?;
        Ok(Self {
            engine,
            cache: RwLock::new(BTreeMap::new()),
            compile_lock: std::sync::Mutex::new(()),
        })
    }

    /// Return an already-compiled `CompiledModule` for `digest` if present in RAM (zero CAS/disk I/O).
    pub fn get_cached(&self, digest: &CasDigest) -> Option<CompiledModule> {
        self.cache.read().unwrap().get(digest).cloned()
    }

    /// Return a cached compiled `CompiledModule` for `digest`, compiling & probing ABI version once on miss.
    pub fn get_or_compile(
        &self,
        digest: &CasDigest,
        wasm_bytes: &[u8],
    ) -> Result<CompiledModule, WasmExecError> {
        if let Some(m) = self.cache.read().unwrap().get(digest).cloned() {
            return Ok(m);
        }
        let _compile_guard = self
            .compile_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // Double-checked cache lookup after acquiring the single-flight compile lock.
        if let Some(m) = self.cache.read().unwrap().get(digest).cloned() {
            return Ok(m);
        }
        let module = Arc::new(
            Module::new(&self.engine, wasm_bytes)
                .map_err(|e| WasmExecError::Compile(e.to_string()))?,
        );
        let abi_version = self.probe_abi_version(&module)?;
        let compiled = CompiledModule {
            module,
            abi_version,
        };
        self.cache
            .write()
            .unwrap()
            .insert(digest.clone(), compiled.clone());
        Ok(compiled)
    }

    fn probe_abi_version(&self, module: &Module) -> Result<u32, WasmExecError> {
        if module.get_export("alakir_abi_version").is_none() {
            return Ok(0);
        }
        let limits = StoreLimitsBuilder::new()
            .memory_size(4 * 1024 * 1024)
            .instances(1)
            .memories(1)
            .build();
        let mut store = Store::new(&self.engine, WasmStoreData { limits });
        store.limiter(|d| &mut d.limits);
        store
            .set_fuel(100_000)
            .map_err(|e| WasmExecError::Trap(e.to_string()))?;
        let instance = Instance::new(&mut store, module, &[]).map_err(classify_wasm_err)?;
        let func = instance
            .get_typed_func::<(), u32>(&mut store, "alakir_abi_version")
            .map_err(|e| WasmExecError::InvalidOutput(format!("bad alakir_abi_version: {e}")))?;
        let v = func.call(&mut store, ()).map_err(classify_wasm_err)?;
        if v > 1 {
            return Err(WasmExecError::InvalidOutput(format!(
                "unsupported alakir_abi_version {v} (host supports 0..=1)"
            )));
        }
        Ok(v)
    }

    pub fn run_step(
        &self,
        compiled: &CompiledModule,
        input: &StepInput,
        max_fuel: u64,
        max_memory_mb: u32,
    ) -> Result<StepOutput, WasmExecError> {
        let raw_in = if compiled.abi_version >= 1 {
            encode_cbor(input).map_err(WasmExecError::InvalidOutput)?
        } else {
            serde_json::to_vec(input).map_err(|e| WasmExecError::InvalidOutput(e.to_string()))?
        };
        let raw_out = self.invoke_abi(
            &compiled.module,
            "alakir_step",
            &raw_in,
            max_fuel,
            max_memory_mb,
        )?;
        if compiled.abi_version >= 1 {
            decode_cbor(&raw_out).map_err(WasmExecError::InvalidOutput)
        } else {
            serde_json::from_slice(&raw_out)
                .map_err(|e| WasmExecError::InvalidOutput(e.to_string()))
        }
    }

    pub fn run_view(
        &self,
        compiled: &CompiledModule,
        input: &ViewInput,
        max_fuel: u64,
        max_memory_mb: u32,
    ) -> Result<ViewOutput, WasmExecError> {
        let raw_in = if compiled.abi_version >= 1 {
            encode_cbor(input).map_err(WasmExecError::InvalidOutput)?
        } else {
            serde_json::to_vec(input).map_err(|e| WasmExecError::InvalidOutput(e.to_string()))?
        };
        let raw_out = self.invoke_abi(
            &compiled.module,
            "alakir_view",
            &raw_in,
            max_fuel,
            max_memory_mb,
        )?;
        if compiled.abi_version >= 1 {
            decode_cbor(&raw_out).map_err(WasmExecError::InvalidOutput)
        } else {
            serde_json::from_slice(&raw_out)
                .map_err(|e| WasmExecError::InvalidOutput(e.to_string()))
        }
    }

    fn invoke_abi(
        &self,
        module: &Module,
        export_name: &str,
        input_bytes: &[u8],
        max_fuel: u64,
        max_memory_mb: u32,
    ) -> Result<Vec<u8>, WasmExecError> {
        let mem_limit = (max_memory_mb.max(1) as usize).saturating_mul(1024 * 1024);
        let limits = StoreLimitsBuilder::new()
            .memory_size(mem_limit)
            .instances(1)
            .memories(1)
            .build();
        let mut store = Store::new(&self.engine, WasmStoreData { limits });
        store.limiter(|d| &mut d.limits);
        store
            .set_fuel(max_fuel.max(1))
            .map_err(|e| WasmExecError::Trap(e.to_string()))?;

        let instance = Instance::new(&mut store, module, &[]).map_err(classify_wasm_err)?;
        let memory = instance
            .get_memory(&mut store, "memory")
            .ok_or_else(|| WasmExecError::InvalidOutput("wasm module missing `memory`".into()))?;
        let alloc = instance
            .get_typed_func::<u32, u32>(&mut store, "alakir_alloc")
            .map_err(|e| WasmExecError::InvalidOutput(format!("missing alakir_alloc: {e}")))?;
        let func = instance
            .get_typed_func::<(u32, u32), u64>(&mut store, export_name)
            .map_err(|e| WasmExecError::InvalidOutput(format!("missing {export_name}: {e}")))?;

        let in_len = u32::try_from(input_bytes.len())
            .map_err(|_| WasmExecError::InvalidOutput("input exceeds u32".into()))?;
        let in_ptr = alloc.call(&mut store, in_len).map_err(classify_wasm_err)?;
        memory
            .write(&mut store, in_ptr as usize, input_bytes)
            .map_err(|e| WasmExecError::Trap(format!("memory write failed: {e}")))?;

        let packed = func
            .call(&mut store, (in_ptr, in_len))
            .map_err(classify_wasm_err)?;
        let out_ptr = (packed >> 32) as usize;
        let out_len = (packed & 0xFFFF_FFFF) as usize;
        if out_len > DEFAULT_MAX_OUTPUT_BYTES {
            return Err(WasmExecError::InvalidOutput(format!(
                "output {out_len} bytes exceeds limit"
            )));
        }
        let mut out_bytes = vec![0u8; out_len];
        memory
            .read(&store, out_ptr, &mut out_bytes)
            .map_err(|e| WasmExecError::InvalidOutput(format!("memory read failed: {e}")))?;
        Ok(out_bytes)
    }
}

fn classify_wasm_err(err: wasmtime::Error) -> WasmExecError {
    if let Some(trap) = err.downcast_ref::<Trap>()
        && *trap == Trap::OutOfFuel
    {
        return WasmExecError::OutOfFuel;
    }
    if err.to_string().contains("all fuel consumed") {
        return WasmExecError::OutOfFuel;
    }
    WasmExecError::Trap(err.to_string())
}

#[derive(Debug, Default)]
pub struct ClassifiedCmds {
    pub http_replies: Vec<(u64, HttpResponse)>,
    pub call_replies: Vec<(u64, Vec<u8>)>,
    pub new_effects: Vec<EffectKind>,
    pub set_alarms: Vec<(u64, String)>,
    pub cancel_alarms: Vec<String>,
    pub destroy_self: bool,
}

/// Partition pure `alakir_sdk::Cmd`s into immediate replies vs durable shard outbox/alarms/destroy.
pub fn classify_cmds(cmds: Vec<Cmd>) -> ClassifiedCmds {
    let mut out = ClassifiedCmds::default();
    for cmd in cmds {
        match cmd {
            Cmd::ReplyHttp { req_id, response } => out.http_replies.push((req_id, response)),
            Cmd::ReplyCall { call_id, payload } => out.call_replies.push((call_id, payload)),
            Cmd::SendDo { target, payload } => out.new_effects.push(EffectKind::SendDo {
                target: sdk_to_core_key(&target),
                payload: BlobRef::Inline(payload),
            }),
            Cmd::CastDo { target, payload } => out.new_effects.push(EffectKind::CastDo {
                target: sdk_to_core_key(&target),
                payload: BlobRef::Inline(payload),
            }),
            Cmd::CallDo {
                id,
                target,
                payload,
                timeout_ms,
            } => out.new_effects.push(EffectKind::CallDo {
                target: sdk_to_core_key(&target),
                payload: BlobRef::Inline(payload),
                user_cmd_id: id,
                timeout_ms,
            }),
            ext @ (Cmd::HttpFetch { .. }
            | Cmd::QueryDb { .. }
            | Cmd::CasPut { .. }
            | Cmd::CasGet { .. }
            | Cmd::ReadAsset { .. }
            | Cmd::AcquireLease { .. }
            | Cmd::RenewLease { .. }
            | Cmd::ReleaseLease { .. }) => {
                if let Ok(payload) = encode_cbor(&ext) {
                    out.new_effects.push(EffectKind::External {
                        payload: BlobRef::Inline(payload),
                    });
                }
            }
            Cmd::SetAlarm { fire_at_ms, tag } => out.set_alarms.push((fire_at_ms, tag)),
            Cmd::CancelAlarm { tag } => out.cancel_alarms.push(tag),
            Cmd::DestroySelf => out.destroy_self = true,
        }
    }
    out
}

pub fn sdk_to_core_key(k: &SdkObjectKey) -> ObjectKey {
    ObjectKey::new(k.worker.clone(), k.class.clone(), k.id.clone())
}

pub fn core_to_sdk_key(k: &ObjectKey) -> SdkObjectKey {
    SdkObjectKey::new(k.worker.0.clone(), k.class.clone(), k.id.clone())
}

/// Routing/storage error surfaced by `DoClusterBridge`.
#[derive(Debug, Clone)]
pub enum DoRouteError {
    NotLeader {
        shard: ShardId,
        leader_hint: Option<NodeId>,
    },
    NotFound(String),
    Unavailable(String),
}

/// High-level execution error returned by `DoRuntime`.
#[derive(Debug, Clone)]
pub enum DoExecError {
    NotFound(String),
    NotLeader {
        shard: ShardId,
        leader_hint: Option<NodeId>,
    },
    Wasm(WasmExecError),
    Conflict(String),
    Unavailable(String),
}

impl std::fmt::Display for DoExecError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotFound(s) => write!(f, "not found: {s}"),
            Self::NotLeader { shard, leader_hint } => {
                write!(f, "not leader for shard {} (hint={leader_hint:?})", shard.0)
            }
            Self::Wasm(e) => write!(f, "{e}"),
            Self::Conflict(s) => write!(f, "conflict: {s}"),
            Self::Unavailable(s) => write!(f, "unavailable: {s}"),
        }
    }
}

/// HTTP header carrying the daemon's per-process random loopback secret, attached ONLY by
/// `DaemonDoBridge::exec_http_fetch` for verified built-in native workers (`_ci`, `_temporal`)
/// targeting `http://alakir.internal/...`.
pub const INTERNAL_LOOPBACK_HEADER: &str = "x-alakir-internal-secret";

/// Returns `true` only for built-in daemon-compiled native actors (never user-deployed Wasm).
pub fn is_builtin_native_worker(worker: &WorkerName) -> bool {
    matches!(worker.0.as_str(), "_ci" | "_temporal")
}

/// Narrow async bridge decoupling `DoRuntime` from daemon internals so it runs identically
/// in unit tests, multi-node E2E tests, and the full Alakir daemon.
pub trait DoClusterBridge: Send + Sync {
    fn node_id(&self) -> NodeId;

    fn get_worker(&self, name: &WorkerName) -> Option<(u64, WorkerSpec)>;

    /// Return resolved environment variables + decrypted secrets for `worker` (`Ctx::env`).
    fn resolve_worker_env(&self, name: &WorkerName) -> BTreeMap<String, String> {
        self.get_worker(name)
            .map(|(_, s)| s.env)
            .unwrap_or_default()
    }

    fn shard_for(&self, key: &ObjectKey) -> Option<ShardId>;

    fn propose<'a>(
        &'a self,
        shard: ShardId,
        cmd: ShardCmd,
    ) -> BoxFuture<'a, Result<ShardOutcome, DoRouteError>>;

    fn read_state<'a>(
        &'a self,
        shard: ShardId,
        key: &'a ObjectKey,
        lsn: Option<Lsn>,
    ) -> BoxFuture<'a, io::Result<(Lsn, Vec<u8>)>>;

    fn fetch_s3_lsn<'a>(
        &'a self,
        shard: ShardId,
        key: &'a ObjectKey,
    ) -> BoxFuture<'a, io::Result<Option<Lsn>>>;

    fn flush_object<'a>(
        &'a self,
        shard: ShardId,
        key: &'a ObjectKey,
    ) -> BoxFuture<'a, io::Result<Lsn>>;

    fn evict_local_timeline<'a>(
        &'a self,
        shard: ShardId,
        key: &'a ObjectKey,
    ) -> BoxFuture<'a, bool>;

    /// Permanently delete a destroyed DO's timeline from local PageServer RAM and S3.
    fn delete_object_timeline<'a>(
        &'a self,
        _shard: ShardId,
        _key: &'a ObjectKey,
    ) -> BoxFuture<'a, io::Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn enqueue_remote<'a>(
        &'a self,
        target_shard: ShardId,
        target_key: ObjectKey,
        dedup: (ObjectKey, u64),
        payload: BlobRef,
    ) -> BoxFuture<'a, Result<(), String>>;

    /// Forward an Elixir-style `CallDo` RPC to a remote shard leader owning `target`.
    fn call_do_remote<'a>(
        &'a self,
        _target_shard: ShardId,
        _target: ObjectKey,
        _from: Option<ObjectKey>,
        _payload: Vec<u8>,
        _timeout: Duration,
    ) -> BoxFuture<'a, Result<Vec<u8>, String>> {
        Box::pin(async { Err("remote call_do not configured".into()) })
    }

    fn cas_get<'a>(&'a self, digest: &'a CasDigest) -> BoxFuture<'a, io::Result<Vec<u8>>>;

    fn cas_put<'a>(&'a self, bytes: Vec<u8>) -> BoxFuture<'a, io::Result<CasDigest>>;

    fn exec_http_fetch<'a>(
        &'a self,
        worker: WorkerName,
        method: String,
        url: String,
        headers: BTreeMap<String, String>,
        body: Vec<u8>,
        timeout_ms: Option<u64>,
    ) -> BoxFuture<'a, EffectOutput>;

    fn exec_query_db<'a>(
        &'a self,
        db: String,
        branch: Option<String>,
        sql: String,
        params: Vec<SqlParam>,
    ) -> BoxFuture<'a, EffectOutput>;

    fn exec_acquire_lease<'a>(
        &'a self,
        _name: String,
        _holder: String,
        _ttl_ms: u64,
    ) -> BoxFuture<'a, EffectOutput> {
        Box::pin(async { EffectOutput::LeaseErr("leases not configured on bridge".into()) })
    }

    fn exec_renew_lease<'a>(
        &'a self,
        _name: String,
        _holder: String,
        _fence_token: u64,
        _ttl_ms: u64,
    ) -> BoxFuture<'a, EffectOutput> {
        Box::pin(async { EffectOutput::LeaseErr("leases not configured on bridge".into()) })
    }

    fn exec_release_lease<'a>(
        &'a self,
        _name: String,
        _holder: String,
        _fence_token: u64,
    ) -> BoxFuture<'a, EffectOutput> {
        Box::pin(async { EffectOutput::LeaseErr("leases not configured on bridge".into()) })
    }
}

#[derive(Debug, Clone)]
struct LocalClaim {
    fence_token: u64,
    monotonic_deadline: Instant,
    last_activity: Instant,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EffectFlight {
    /// Actively executing right now — `pump_shard` MUST NEVER duplicate-fire it!
    Running,
    /// Finished (or failed transiently); do not retry until `now_ms >= until`.
    CooldownUntil(u64),
}

/// Output of one atomic `DoRuntime::execute_step` invocation.
pub struct StepExecResult {
    pub lsn: Lsn,
    pub http_replies: Vec<(u64, HttpResponse)>,
    pub call_replies: Vec<(u64, Vec<u8>)>,
    pub destroyed: bool,
}

/// Native in-process system worker (e.g. `_temporal`) sharing `DoRuntime`'s Multi-Raft,
/// S3 PageServer, fencing, cross-shard `SendDo`, and durable alarm machinery without Wasm overhead.
pub trait NativeWorker: Send + Sync {
    fn step(&self, input: &StepInput) -> Result<StepOutput, String>;
    fn view(&self, input: &ViewInput) -> Result<ViewOutput, String>;
    fn idle_hibernate_ms(&self, _class: &str) -> u64 {
        60_000
    }
}

struct TemporalWorkerAdapter;

impl NativeWorker for TemporalWorkerAdapter {
    fn step(&self, input: &StepInput) -> Result<StepOutput, String> {
        alakir_temporal::TemporalNativeActor.step(input)
    }

    fn view(&self, input: &ViewInput) -> Result<ViewOutput, String> {
        alakir_temporal::TemporalNativeActor.view(input)
    }

    fn idle_hibernate_ms(&self, class: &str) -> u64 {
        if class == alakir_temporal::protocol::CLASS_TASK_QUEUE {
            300_000
        } else {
            60_000
        }
    }
}

/// Full Elm-Wasm Durable Object & Worker host runtime (1-RTT HTTP/Call, lock-free `view`,
/// sequential per-DO execution, self-fencing, single-flight durable outbox runner, alarms,
/// `DestroySelf` GC, structured worker logs, and idle hibernation).
pub struct DoRuntime {
    wasm: Arc<WasmActorEngine>,
    native_workers: RwLock<BTreeMap<WorkerName, Arc<dyn NativeWorker>>>,
    bridge: Arc<dyn DoClusterBridge>,
    next_req_id: AtomicU64,
    claims: Mutex<BTreeMap<ObjectKey, LocalClaim>>,
    object_locks: Mutex<BTreeMap<ObjectKey, Arc<Mutex<()>>>>,
    http_waiters: Mutex<BTreeMap<u64, oneshot::Sender<HttpResponse>>>,
    call_waiters: Mutex<BTreeMap<u64, oneshot::Sender<Vec<u8>>>>,
    /// Single-flight tracker for pending outbox effects (`Running` prevents duplicate firing
    /// regardless of how long an effect takes; `CooldownUntil` throttles retries after failure).
    inflight_effects: Mutex<BTreeMap<(ObjectKey, u64), EffectFlight>>,
    /// Tracks currently running inbox/alarm/purge pumps per object so periodic ticks never overlap.
    pumping_objects: Mutex<BTreeSet<ObjectKey>>,
    /// Bounded in-memory structured log ring buffer per worker (never persisted in Raft/DO state).
    worker_logs: std::sync::Mutex<BTreeMap<WorkerName, VecDeque<WorkerLogEntryView>>>,
    /// Async single-flight gate around cold CAS fetch + Wasmtime compilation (zero blocking-pool storm!).
    module_load_lock: Mutex<()>,
    /// Event-driven wakeup signaled whenever a step commits outbox effects or delivers an inbox msg
    /// so `pump_shard` dispatches the next workflow hop immediately (<1ms instead of 80ms tick!).
    pub pump_notify: Arc<tokio::sync::Notify>,
    /// Shards with freshly committed work so `pump_notify` only clones & pumps dirty shards.
    dirty_shards: std::sync::Mutex<BTreeSet<ShardId>>,
}

impl DoRuntime {
    pub fn new(wasm: Arc<WasmActorEngine>, bridge: Arc<dyn DoClusterBridge>) -> Self {
        let mut natives: BTreeMap<WorkerName, Arc<dyn NativeWorker>> = BTreeMap::new();
        natives.insert(
            WorkerName(alakir_temporal::protocol::TEMPORAL_WORKER.to_string()),
            Arc::new(TemporalWorkerAdapter),
        );
        natives.insert(
            WorkerName(alakir_core::ci::CI_WORKER.to_string()),
            Arc::new(crate::ci::CiNativeActor),
        );
        Self {
            wasm,
            native_workers: RwLock::new(natives),
            bridge,
            next_req_id: AtomicU64::new(1),
            claims: Mutex::new(BTreeMap::new()),
            object_locks: Mutex::new(BTreeMap::new()),
            http_waiters: Mutex::new(BTreeMap::new()),
            call_waiters: Mutex::new(BTreeMap::new()),
            inflight_effects: Mutex::new(BTreeMap::new()),
            pumping_objects: Mutex::new(BTreeSet::new()),
            worker_logs: std::sync::Mutex::new(BTreeMap::new()),
            module_load_lock: Mutex::new(()),
            pump_notify: Arc::new(tokio::sync::Notify::new()),
            dirty_shards: std::sync::Mutex::new(BTreeSet::new()),
        }
    }

    pub fn notify_shard_dirty(&self, shard: ShardId) {
        self.dirty_shards.lock().unwrap().insert(shard);
        self.pump_notify.notify_one();
    }

    pub fn take_dirty_shards(&self) -> Vec<ShardId> {
        let mut g = self.dirty_shards.lock().unwrap();
        std::mem::take(&mut *g).into_iter().collect()
    }

    pub fn register_native_worker(&self, name: WorkerName, worker: Arc<dyn NativeWorker>) {
        self.native_workers.write().unwrap().insert(name, worker);
    }

    pub fn native_worker(&self, name: &WorkerName) -> Option<Arc<dyn NativeWorker>> {
        self.native_workers.read().unwrap().get(name).cloned()
    }

    pub fn wasm_engine(&self) -> &Arc<WasmActorEngine> {
        &self.wasm
    }

    pub fn next_request_id(&self) -> u64 {
        self.next_req_id.fetch_add(1, Ordering::Relaxed)
    }

    pub fn now_ms() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64
    }

    fn fresh_rng_seed(&self, now_ms: u64) -> Vec<u8> {
        let mut seed = [0u8; 16];
        if getrandom::getrandom(&mut seed).is_err() {
            let seq = self.next_request_id();
            seed[..8].copy_from_slice(&now_ms.to_le_bytes());
            seed[8..].copy_from_slice(&seq.to_le_bytes());
        }
        seed.to_vec()
    }

    fn record_logs(
        &self,
        worker: &WorkerName,
        class: &str,
        object_id: Option<&str>,
        ts_ms: u64,
        logs: Vec<LogEntry>,
    ) {
        if logs.is_empty() {
            return;
        }
        let mut guard = self.worker_logs.lock().unwrap();
        let buf = guard.entry(worker.clone()).or_default();
        for entry in logs {
            buf.push_back(WorkerLogEntryView {
                ts_ms,
                worker: worker.clone(),
                class: class.to_string(),
                object_id: object_id.map(str::to_string),
                level: entry.level,
                message: entry.message,
            });
            while buf.len() > MAX_LOGS_PER_WORKER {
                buf.pop_front();
            }
        }
    }

    /// Read recent structured logs captured for `worker` (optionally filtered by `class`/`object_id`).
    pub fn read_worker_logs(
        &self,
        worker: &WorkerName,
        lines: usize,
        class: Option<&str>,
        object_id: Option<&str>,
    ) -> Vec<WorkerLogEntryView> {
        let guard = self.worker_logs.lock().unwrap();
        let Some(buf) = guard.get(worker) else {
            return Vec::new();
        };
        let filtered: Vec<WorkerLogEntryView> = buf
            .iter()
            .filter(|e| class.is_none_or(|c| e.class == c))
            .filter(|e| object_id.is_none_or(|id| e.object_id.as_deref() == Some(id)))
            .cloned()
            .collect();
        let cap = lines.clamp(1, MAX_LOGS_PER_WORKER);
        let start = filtered.len().saturating_sub(cap);
        filtered[start..].to_vec()
    }

    async fn object_lock(&self, key: &ObjectKey) -> Arc<Mutex<()>> {
        let mut guard = self.object_locks.lock().await;
        guard
            .entry(key.clone())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }

    fn class_limits(spec: &WorkerSpec, class: &str) -> (u64, u32, u64) {
        if let Some(cls) = spec.do_classes.iter().find(|c| c.name == class) {
            (cls.max_fuel, cls.max_memory_mb, cls.idle_hibernate_ms)
        } else {
            let def = DoClassSpec::new(class);
            (
                spec.max_fuel.unwrap_or(def.max_fuel).max(DEFAULT_MAX_FUEL),
                spec.max_memory_mb
                    .unwrap_or(def.max_memory_mb)
                    .max(DEFAULT_MAX_MEMORY_MB),
                def.idle_hibernate_ms,
            )
        }
    }

    /// Ensure this node holds a valid, self-fenced claim on `key`, seeding `restored_lsn` from S3
    /// on cold wake after `EvictDormant`.
    async fn ensure_local_claim(
        &self,
        shard: ShardId,
        key: &ObjectKey,
        now_ms: u64,
    ) -> Result<(u64, Lsn), DoExecError> {
        let now_inst = Instant::now();
        let cached_token = {
            let guard = self.claims.lock().await;
            match guard.get(key) {
                Some(c)
                    if c.monotonic_deadline.saturating_duration_since(now_inst)
                        > Duration::from_millis(DEFAULT_DO_LEASE_TTL_MS / 3) =>
                {
                    Some(c.fence_token)
                }
                _ => None,
            }
        };
        if let Some(tok) = cached_token {
            return match self.bridge.read_state(shard, key, None).await {
                Ok((lsn, _)) => Ok((tok, lsn)),
                Err(_) => Ok((tok, 0)),
            };
        }

        // Fail closed on transient S3 outages so waking an evicted DO NEVER resets `committed_lsn` to 0!
        // Note: `ErrorKind::NotFound` means this node does not host `shard` locally (e.g. stateless worker) -> NotLeader!
        let restored_lsn = self.bridge.fetch_s3_lsn(shard, key).await.map_err(|e| {
            if e.kind() == io::ErrorKind::NotFound {
                DoExecError::NotLeader {
                    shard,
                    leader_hint: None,
                }
            } else {
                DoExecError::Unavailable(format!("S3 unavailable waking {key}: {e}"))
            }
        })?;
        let t_send = Instant::now();
        let outcome = self
            .bridge
            .propose(
                shard,
                ShardCmd::Claim {
                    key: key.clone(),
                    node: self.bridge.node_id(),
                    ttl_ms: DEFAULT_DO_LEASE_TTL_MS,
                    now_ms,
                    restored_lsn,
                },
            )
            .await
            .map_err(map_route_err)?;

        match outcome {
            ShardOutcome::Claimed {
                fence_token,
                committed_lsn,
                ..
            } => {
                let safe_ttl = DEFAULT_DO_LEASE_TTL_MS.saturating_sub(DEFAULT_DO_FENCE_MARGIN_MS);
                let deadline = t_send + Duration::from_millis(safe_ttl);
                self.claims.lock().await.insert(
                    key.clone(),
                    LocalClaim {
                        fence_token,
                        monotonic_deadline: deadline,
                        last_activity: Instant::now(),
                    },
                );
                Ok((fence_token, committed_lsn))
            }
            ShardOutcome::ClaimConflict { owner, .. } => Err(DoExecError::Conflict(format!(
                "object {key} currently claimed by node {}",
                owner.0
            ))),
            other => Err(DoExecError::Unavailable(format!(
                "unexpected claim outcome: {other:?}"
            ))),
        }
    }

    pub async fn load_worker_module_by_digest(
        &self,
        digest: &CasDigest,
    ) -> Result<CompiledModule, DoExecError> {
        if let Some(m) = self.wasm.get_cached(digest) {
            return Ok(m);
        }
        let _guard = self.module_load_lock.lock().await;
        if let Some(m) = self.wasm.get_cached(digest) {
            return Ok(m);
        }
        let wasm_bytes = self
            .bridge
            .cas_get(digest)
            .await
            .map_err(|e| DoExecError::Unavailable(format!("CAS fetch {digest}: {e}")))?;
        let wasm = self.wasm.clone();
        let digest_c = digest.clone();
        tokio::task::spawn_blocking(move || wasm.get_or_compile(&digest_c, &wasm_bytes))
            .await
            .map_err(|e| DoExecError::Unavailable(e.to_string()))?
            .map_err(DoExecError::Wasm)
    }

    async fn load_worker_module(&self, spec: &WorkerSpec) -> Result<CompiledModule, DoExecError> {
        self.load_worker_module_by_digest(&spec.wasm_digest).await
    }

    async fn spill_blob(&self, bytes: Vec<u8>) -> Result<BlobRef, DoExecError> {
        if bytes.len() <= CAS_SPILL_THRESHOLD_BYTES {
            return Ok(BlobRef::Inline(bytes));
        }
        let len = bytes.len() as u64;
        let digest = self
            .bridge
            .cas_put(bytes)
            .await
            .map_err(|e| DoExecError::Unavailable(format!("CAS spill failed: {e}")))?;
        Ok(BlobRef::Cas { digest, len })
    }

    async fn hydrate_blob(&self, blob: &BlobRef) -> io::Result<Vec<u8>> {
        match blob {
            BlobRef::Inline(b) => Ok(b.clone()),
            BlobRef::Cas { digest, .. } => self.bridge.cas_get(digest).await,
        }
    }

    /// Execute a multi-turn ephemeral Request Worker (0 Raft writes on the worker itself!).
    ///
    /// Starts with empty in-memory `state`, runs `alakir_step`, fans out any emitted effects
    /// (`HttpFetch`, `QueryDb`, `CallDo`, `CasPut`, `CasGet`, `ReadAsset`) concurrently, and
    /// feeds `Msg::EffectResult`s back into `alakir_step` until `Cmd::ReplyHttp` (or max turns).
    pub async fn handle_stateless_worker(
        self: &Arc<Self>,
        worker: &WorkerName,
        mut req: HttpRequest,
    ) -> Result<HttpResponse, DoExecError> {
        let (_, spec) = self
            .bridge
            .get_worker(worker)
            .ok_or_else(|| DoExecError::NotFound(format!("worker {}", worker.0)))?;
        if req.id == 0 {
            req.id = self.next_request_id();
        }
        let compiled = self.load_worker_module(&spec).await?;
        let req_id = req.id;
        let max_fuel = spec.max_fuel.unwrap_or(DEFAULT_MAX_FUEL);
        let max_memory_mb = spec.max_memory_mb.unwrap_or(DEFAULT_MAX_MEMORY_MB);
        let env = self.bridge.resolve_worker_env(worker);
        let overall_timeout = Duration::from_millis(
            spec.reply_timeout_ms
                .unwrap_or(DEFAULT_REQUEST_WORKER_TIMEOUT_MS)
                .clamp(100, 300_000),
        );
        let deadline = tokio::time::Instant::now() + overall_timeout;

        let mut state: Vec<u8> = Vec::new();
        let mut inbox: VecDeque<Msg> = VecDeque::from([Msg::Http(req)]);
        let mut inflight: JoinSet<(u64, EffectOutput)> = JoinSet::new();

        for _turn in 0..MAX_REQUEST_WORKER_TURNS {
            let msg = if let Some(m) = inbox.pop_front() {
                m
            } else if !inflight.is_empty() {
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() {
                    inflight.abort_all();
                    return Err(DoExecError::Unavailable(format!(
                        "request worker {} timed out after {}ms",
                        worker.0,
                        overall_timeout.as_millis()
                    )));
                }
                match tokio::time::timeout(remaining, inflight.join_next()).await {
                    Ok(Some(Ok((id, result)))) => Msg::EffectResult { id, result },
                    Ok(Some(Err(e))) => {
                        inflight.abort_all();
                        return Err(DoExecError::Unavailable(format!(
                            "request worker effect task failed: {e}"
                        )));
                    }
                    Ok(None) => return Ok(HttpResponse::status(204)),
                    Err(_) => {
                        inflight.abort_all();
                        return Err(DoExecError::Unavailable(format!(
                            "request worker {} timed out after {}ms",
                            worker.0,
                            overall_timeout.as_millis()
                        )));
                    }
                }
            } else {
                return Ok(HttpResponse::status(204));
            };

            let now_ms = Self::now_ms();
            let input = StepInput {
                class: String::new(),
                state,
                msg,
                ctx: StepContext {
                    now_ms,
                    rng_seed: self.fresh_rng_seed(now_ms),
                    env: env.clone(),
                    self_key: None,
                },
            };
            let wasm = self.wasm.clone();
            let mod_clone = compiled.clone();
            let step_out = tokio::task::spawn_blocking(move || {
                wasm.run_step(&mod_clone, &input, max_fuel, max_memory_mb)
            })
            .await
            .map_err(|e| DoExecError::Unavailable(e.to_string()))?
            .map_err(DoExecError::Wasm)?;

            self.record_logs(worker, "", None, now_ms, step_out.logs);
            state = step_out.state;

            let mut final_reply: Option<HttpResponse> = None;
            for cmd in step_out.cmds {
                match cmd {
                    Cmd::ReplyHttp {
                        req_id: rid,
                        response,
                    } if rid == req_id || rid == 0 => {
                        final_reply = Some(response);
                    }
                    Cmd::HttpFetch {
                        id,
                        method,
                        url,
                        headers,
                        body,
                        timeout_ms,
                        detached,
                    } => {
                        let rt = self.clone();
                        let w = worker.clone();
                        if let Err(reason) = rt.check_http_cap(&w, &url) {
                            if !detached {
                                inflight.spawn(async move { (id, EffectOutput::HttpErr(reason)) });
                            }
                        } else if detached {
                            tokio::spawn(async move {
                                let _ = rt
                                    .bridge
                                    .exec_http_fetch(w, method, url, headers, body, timeout_ms)
                                    .await;
                            });
                        } else {
                            inflight.spawn(async move {
                                let out = rt
                                    .bridge
                                    .exec_http_fetch(w, method, url, headers, body, timeout_ms)
                                    .await;
                                (id, out)
                            });
                        }
                    }
                    Cmd::QueryDb {
                        id,
                        db,
                        branch,
                        sql,
                        params,
                    } => {
                        let rt = self.clone();
                        if let Err(reason) = rt.check_db_cap(worker, &db) {
                            inflight.spawn(async move { (id, EffectOutput::DbErr(reason)) });
                        } else {
                            inflight.spawn(async move {
                                let out = rt.bridge.exec_query_db(db, branch, sql, params).await;
                                (id, out)
                            });
                        }
                    }
                    Cmd::CallDo {
                        id,
                        target,
                        payload,
                        timeout_ms,
                    } => {
                        let rt = self.clone();
                        let core_target = sdk_to_core_key(&target);
                        if let Err(reason) = rt.check_do_cap(worker, &core_target, DoOp::Call) {
                            inflight.spawn(async move { (id, EffectOutput::DoErr(reason)) });
                        } else {
                            inflight.spawn(async move {
                                let out = rt
                                    .exec_call_do_effect(None, core_target, payload, timeout_ms)
                                    .await;
                                (id, out)
                            });
                        }
                    }
                    Cmd::CastDo { target, payload } => {
                        let rt = self.clone();
                        let core_target = sdk_to_core_key(&target);
                        if let Err(reason) = rt.check_do_cap(worker, &core_target, DoOp::Cast) {
                            rt.record_logs(
                                worker,
                                "",
                                None,
                                now_ms,
                                vec![LogEntry {
                                    level: alakir_sdk::LogLevel::Warn,
                                    message: reason,
                                }],
                            );
                        } else {
                            let msg = Msg::Cast {
                                from: None,
                                payload,
                            };
                            tokio::spawn(async move {
                                let _ = rt.enqueue_stateless_msg(core_target, msg).await;
                            });
                        }
                    }
                    Cmd::SendDo { target, payload } => {
                        let rt = self.clone();
                        let core_target = sdk_to_core_key(&target);
                        if let Err(reason) = rt.check_do_cap(worker, &core_target, DoOp::Cast) {
                            rt.record_logs(
                                worker,
                                "",
                                None,
                                now_ms,
                                vec![LogEntry {
                                    level: alakir_sdk::LogLevel::Warn,
                                    message: reason,
                                }],
                            );
                        } else {
                            let msg = Msg::Actor {
                                from: SdkObjectKey::new(worker.0.clone(), "", ""),
                                payload,
                            };
                            tokio::spawn(async move {
                                let _ = rt.enqueue_stateless_msg(core_target, msg).await;
                            });
                        }
                    }
                    Cmd::CasPut { id, data } => {
                        let rt = self.clone();
                        if let Err(reason) = rt.check_cas_cap(worker, CasOp::Write) {
                            inflight.spawn(async move { (id, EffectOutput::CasErr(reason)) });
                        } else {
                            inflight.spawn(async move { (id, rt.exec_cas_put(data).await) });
                        }
                    }
                    Cmd::CasGet { id, digest } => {
                        let rt = self.clone();
                        if let Err(reason) = rt.check_cas_cap(worker, CasOp::Read) {
                            inflight.spawn(async move { (id, EffectOutput::CasErr(reason)) });
                        } else {
                            inflight.spawn(async move { (id, rt.exec_cas_get(&digest).await) });
                        }
                    }
                    Cmd::ReadAsset { id, path } => {
                        let rt = self.clone();
                        let w = worker.clone();
                        inflight.spawn(async move { (id, rt.exec_read_asset(&w, &path).await) });
                    }
                    Cmd::AcquireLease {
                        id,
                        name,
                        holder,
                        ttl_ms,
                    } => {
                        let rt = self.clone();
                        if let Err(reason) = rt.check_lease_cap(worker, &name) {
                            inflight.spawn(async move { (id, EffectOutput::LeaseErr(reason)) });
                        } else {
                            inflight.spawn(async move {
                                let out = rt.bridge.exec_acquire_lease(name, holder, ttl_ms).await;
                                (id, out)
                            });
                        }
                    }
                    Cmd::RenewLease {
                        id,
                        name,
                        holder,
                        fence_token,
                        ttl_ms,
                    } => {
                        let rt = self.clone();
                        if let Err(reason) = rt.check_lease_cap(worker, &name) {
                            inflight.spawn(async move { (id, EffectOutput::LeaseErr(reason)) });
                        } else {
                            inflight.spawn(async move {
                                let out = rt
                                    .bridge
                                    .exec_renew_lease(name, holder, fence_token, ttl_ms)
                                    .await;
                                (id, out)
                            });
                        }
                    }
                    Cmd::ReleaseLease {
                        id,
                        name,
                        holder,
                        fence_token,
                    } => {
                        let rt = self.clone();
                        if let Err(reason) = rt.check_lease_cap(worker, &name) {
                            inflight.spawn(async move { (id, EffectOutput::LeaseErr(reason)) });
                        } else {
                            inflight.spawn(async move {
                                let out = rt
                                    .bridge
                                    .exec_release_lease(name, holder, fence_token)
                                    .await;
                                (id, out)
                            });
                        }
                    }
                    _ => {}
                }
            }

            if let Some(resp) = final_reply {
                inflight.abort_all();
                return Ok(resp);
            }
        }

        inflight.abort_all();
        Err(DoExecError::Unavailable(format!(
            "request worker {} exceeded max turns ({MAX_REQUEST_WORKER_TURNS}) without Cmd::ReplyHttp",
            worker.0
        )))
    }

    fn worker_capabilities(&self, worker: &WorkerName) -> Option<Capabilities> {
        self.bridge
            .get_worker(worker)
            .and_then(|(_, spec)| spec.capabilities)
    }

    fn check_http_cap(&self, worker: &WorkerName, url: &str) -> Result<(), String> {
        let host_lc =
            alakir_core::capabilities::extract_url_host(url).map(|h| h.to_ascii_lowercase());
        if host_lc.as_deref() == Some("alakir.internal") {
            if is_builtin_native_worker(worker) {
                return Ok(());
            }
            return Err(
                "capability denied: host 'alakir.internal' is reserved for built-in system workers"
                    .to_string(),
            );
        }
        match self.worker_capabilities(worker) {
            Some(caps) => caps.allows_http_url(url),
            None => Ok(()),
        }
    }

    fn check_db_cap(&self, worker: &WorkerName, db: &str) -> Result<(), String> {
        match self.worker_capabilities(worker) {
            Some(caps) if !caps.allows_database(&DbName(db.to_string())) => Err(format!(
                "capability denied: database '{db}' not declared in capabilities.databases"
            )),
            _ => Ok(()),
        }
    }

    fn check_do_cap(
        &self,
        worker: &WorkerName,
        target: &ObjectKey,
        op: DoOp,
    ) -> Result<(), String> {
        match self.worker_capabilities(worker) {
            Some(caps) if !caps.allows_do(Some(worker), &target.worker, &target.class, op) => {
                Err(format!(
                    "capability denied: DO {:?} on '{}/{}' not declared in capabilities.dos",
                    op, target.worker.0, target.class
                ))
            }
            _ => Ok(()),
        }
    }

    fn check_cas_cap(&self, worker: &WorkerName, op: CasOp) -> Result<(), String> {
        match self.worker_capabilities(worker) {
            Some(caps) if !caps.allows_cas(op) => Err(format!(
                "capability denied: CAS {:?} not declared in capabilities.cas",
                op
            )),
            _ => Ok(()),
        }
    }

    fn check_lease_cap(&self, worker: &WorkerName, lease_name: &str) -> Result<(), String> {
        match self.worker_capabilities(worker) {
            Some(caps) if !caps.allows_lease(lease_name) => Err(format!(
                "capability denied: lease '{lease_name}' not declared in capabilities.leases"
            )),
            _ => Ok(()),
        }
    }

    async fn exec_cas_put(&self, data: Vec<u8>) -> EffectOutput {
        match self.bridge.cas_put(data).await {
            Ok(digest) => EffectOutput::CasPutOk { digest: digest.0 },
            Err(e) => EffectOutput::CasErr(e.to_string()),
        }
    }

    async fn exec_cas_get(&self, raw_digest: &str) -> EffectOutput {
        let digest = CasDigest(raw_digest.to_string());
        if !digest.is_valid() {
            return EffectOutput::CasErr(format!("invalid CAS digest: {raw_digest}"));
        }
        match self.bridge.cas_get(&digest).await {
            Ok(data) => EffectOutput::CasBytes {
                data,
                content_type: None,
            },
            Err(e) if e.kind() == io::ErrorKind::NotFound => EffectOutput::CasNotFound,
            Err(e) => EffectOutput::CasErr(e.to_string()),
        }
    }

    async fn exec_read_asset(&self, worker: &WorkerName, path: &str) -> EffectOutput {
        let Some((_, spec)) = self.bridge.get_worker(worker) else {
            return EffectOutput::CasNotFound;
        };
        let Some(assets_digest) = spec.assets_digest else {
            return EffectOutput::CasNotFound;
        };
        let manifest_raw = match self.bridge.cas_get(&assets_digest).await {
            Ok(b) => b,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return EffectOutput::CasNotFound,
            Err(e) => return EffectOutput::CasErr(format!("asset manifest fetch failed: {e}")),
        };
        let manifest: BTreeMap<String, AssetManifestEntry> =
            match serde_json::from_slice(&manifest_raw) {
                Ok(m) => m,
                Err(e) => return EffectOutput::CasErr(format!("invalid asset manifest JSON: {e}")),
            };
        let norm = path.trim_start_matches('/');
        let entry = manifest
            .get(path)
            .or_else(|| manifest.get(norm))
            .or_else(|| manifest.get(&format!("/{norm}")));
        let Some(entry) = entry else {
            return EffectOutput::CasNotFound;
        };
        match self.bridge.cas_get(&entry.digest).await {
            Ok(data) => EffectOutput::CasBytes {
                data,
                content_type: entry.content_type.clone(),
            },
            Err(e) if e.kind() == io::ErrorKind::NotFound => EffectOutput::CasNotFound,
            Err(e) => EffectOutput::CasErr(e.to_string()),
        }
    }

    async fn exec_call_do_effect(
        &self,
        from: Option<ObjectKey>,
        target: ObjectKey,
        payload: Vec<u8>,
        timeout_ms: Option<u64>,
    ) -> EffectOutput {
        let Some(target_shard) = self.bridge.shard_for(&target) else {
            return EffectOutput::DoErr("no DO shards initialized".into());
        };
        let timeout = Duration::from_millis(
            timeout_ms
                .unwrap_or(DEFAULT_DO_REPLY_TIMEOUT_MS)
                .clamp(50, 300_000),
        );
        let deadline = tokio::time::Instant::now() + timeout;
        let sdk_from = from.as_ref().map(core_to_sdk_key);
        let mut last_err = format!("no reachable leader for target shard {}", target_shard.0);
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                break;
            }
            match self
                .handle_call(&target, sdk_from.clone(), payload.clone(), remaining)
                .await
            {
                Ok((_, reply_bytes)) => {
                    return EffectOutput::DoReply {
                        payload: reply_bytes,
                    };
                }
                Err(DoExecError::NotLeader { .. }) => {
                    let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
                    if rem.is_zero() {
                        break;
                    }
                    match self
                        .bridge
                        .call_do_remote(
                            target_shard,
                            target.clone(),
                            from.clone(),
                            payload.clone(),
                            rem,
                        )
                        .await
                    {
                        Ok(reply_bytes) => {
                            return EffectOutput::DoReply {
                                payload: reply_bytes,
                            };
                        }
                        Err(e) => {
                            if e.contains("HTTP 422:")
                                || e.contains("HTTP 404:")
                                || e.contains("HTTP 409:")
                            {
                                return EffectOutput::DoErr(e);
                            }
                            last_err = e;
                        }
                    }
                }
                Err(e) => return EffectOutput::DoErr(e.to_string()),
            }
            if tokio::time::Instant::now() >= deadline {
                break;
            }
            tokio::time::sleep(Duration::from_millis(80)).await;
        }
        EffectOutput::DoErr(last_err)
    }

    /// Enqueue a durable fire-and-forget `Msg::Cast` onto `target` from an external caller (`ALAKIR_SOCK` / API).
    pub async fn enqueue_external_cast(&self, target: ObjectKey, payload: Vec<u8>) -> bool {
        self.enqueue_stateless_msg(
            target,
            Msg::Cast {
                from: None,
                payload,
            },
        )
        .await
    }

    async fn enqueue_stateless_msg(&self, target: ObjectKey, msg: Msg) -> bool {
        let Some(target_shard) = self.bridge.shard_for(&target) else {
            return false;
        };
        let Ok(msg_bytes) = encode_cbor(&msg) else {
            return false;
        };
        let Ok(msg_blob) = self.spill_blob(msg_bytes).await else {
            return false;
        };
        let req_id = self.next_request_id();
        let dedup = (ObjectKey::new("_request", "edge", "stateless"), req_id);
        let local_outcome = match self.bridge.fetch_s3_lsn(target_shard, &target).await {
            Ok(restored_lsn) => {
                self.bridge
                    .propose(
                        target_shard,
                        ShardCmd::EnqueueMsg {
                            key: target.clone(),
                            dedup: Some(dedup.clone()),
                            payload: msg_blob.clone(),
                            restored_lsn,
                        },
                    )
                    .await
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => Err(DoRouteError::NotLeader {
                shard: target_shard,
                leader_hint: None,
            }),
            Err(_) => return false,
        };
        match local_outcome {
            Ok(ShardOutcome::Enqueued { .. }) => true,
            Err(DoRouteError::NotLeader { .. }) => self
                .bridge
                .enqueue_remote(target_shard, target, dedup, msg_blob)
                .await
                .is_ok(),
            _ => false,
        }
    }

    /// Execute a pure, lock-free `Actor::view(&state, req, ctx)` (zero Raft writes, supports `AT LSN`).
    pub async fn handle_view(
        &self,
        key: &ObjectKey,
        req: HttpRequest,
        lsn: Option<Lsn>,
    ) -> Result<(Lsn, Option<HttpResponse>), DoExecError> {
        let shard = self
            .bridge
            .shard_for(key)
            .ok_or_else(|| DoExecError::Unavailable("no DO shards initialized".into()))?;
        let native = self.native_worker(&key.worker);
        let wasm_spec = if native.is_none() {
            Some(
                self.bridge
                    .get_worker(&key.worker)
                    .ok_or_else(|| DoExecError::NotFound(format!("worker {}", key.worker.0)))?,
            )
        } else {
            None
        };
        let (resolved_lsn, state_bytes) = self
            .bridge
            .read_state(shard, key, lsn)
            .await
            .map_err(|e| DoExecError::Unavailable(e.to_string()))?;
        let now_ms = Self::now_ms();
        let input = ViewInput {
            class: key.class.clone(),
            state: state_bytes,
            req,
            ctx: ViewContext {
                now_ms,
                env: self.bridge.resolve_worker_env(&key.worker),
                self_key: Some(core_to_sdk_key(key)),
            },
        };
        let out = if let Some(native) = native {
            native
                .view(&input)
                .map_err(|e| DoExecError::Wasm(WasmExecError::InvalidOutput(e)))?
        } else {
            let (_, spec) = wasm_spec.unwrap();
            let (max_fuel, max_mem, _) = Self::class_limits(&spec, &key.class);
            let compiled = self.load_worker_module(&spec).await?;
            let wasm = self.wasm.clone();
            tokio::task::spawn_blocking(move || wasm.run_view(&compiled, &input, max_fuel, max_mem))
                .await
                .map_err(|e| DoExecError::Unavailable(e.to_string()))?
                .map_err(DoExecError::Wasm)?
        };
        self.record_logs(&key.worker, &key.class, Some(&key.id), now_ms, out.logs);
        Ok((resolved_lsn, out.response))
    }

    async fn deliver_deferred_replies(
        &self,
        http_replies: Vec<(u64, HttpResponse)>,
        call_replies: Vec<(u64, Vec<u8>)>,
    ) {
        if !http_replies.is_empty() {
            let mut waiters = self.http_waiters.lock().await;
            for (rid, resp) in http_replies {
                if let Some(tx) = waiters.remove(&rid) {
                    let _ = tx.send(resp);
                }
            }
        }
        if !call_replies.is_empty() {
            let mut waiters = self.call_waiters.lock().await;
            for (cid, payload) in call_replies {
                if let Some(tx) = waiters.remove(&cid) {
                    let _ = tx.send(payload);
                }
            }
        }
    }

    /// Execute an HTTP `update(state, Msg::Http(req), ctx)` in **1 atomic Raft RTT**!
    /// If `update` does not emit `Cmd::ReplyHttp` immediately, awaits a deferred reply from a
    /// subsequent `EffectResult` turn (up to `reply_timeout`) or returns `202 Accepted`.
    pub async fn handle_http_update(
        &self,
        key: &ObjectKey,
        mut req: HttpRequest,
        reply_timeout: Duration,
    ) -> Result<(Lsn, HttpResponse), DoExecError> {
        if req.id == 0 {
            req.id = self.next_request_id();
        }
        let req_id = req.id;
        let async_mode = req
            .query
            .get("async")
            .is_some_and(|v| v == "1" || v == "true");

        let (wait_tx, wait_rx) = oneshot::channel();
        if !async_mode {
            self.http_waiters.lock().await.insert(req_id, wait_tx);
        }

        let res = self
            .execute_step(key, Msg::Http(req), None, None, Self::now_ms())
            .await;

        let (lsn, immediate_reply) = match res {
            Ok(exec) => {
                let mut matched = None;
                let mut leftover_http = Vec::new();
                for (rid, resp) in exec.http_replies {
                    if rid == req_id {
                        matched = Some(resp);
                    } else {
                        leftover_http.push((rid, resp));
                    }
                }
                self.deliver_deferred_replies(leftover_http, exec.call_replies)
                    .await;
                (exec.lsn, matched)
            }
            Err(e) => {
                self.http_waiters.lock().await.remove(&req_id);
                return Err(e);
            }
        };

        if let Some(resp) = immediate_reply {
            self.http_waiters.lock().await.remove(&req_id);
            return Ok((lsn, resp));
        }
        if async_mode {
            return Ok((
                lsn,
                HttpResponse::json(202, &serde_json::json!({ "accepted": true, "lsn": lsn })),
            ));
        }

        match tokio::time::timeout(reply_timeout, wait_rx).await {
            Ok(Ok(resp)) => Ok((lsn, resp)),
            _ => {
                self.http_waiters.lock().await.remove(&req_id);
                Ok((
                    lsn,
                    HttpResponse::json(202, &serde_json::json!({ "accepted": true, "lsn": lsn })),
                ))
            }
        }
    }

    /// Execute an Elixir-style `Msg::Call` request/response turn on `key` (1-RTT immediate
    /// `Cmd::ReplyCall` or deferred reply from a subsequent `EffectResult` turn up to `timeout`).
    pub async fn handle_call(
        &self,
        key: &ObjectKey,
        from: Option<SdkObjectKey>,
        payload: Vec<u8>,
        timeout: Duration,
    ) -> Result<(Lsn, Vec<u8>), DoExecError> {
        let call_id = self.next_request_id();
        let (wait_tx, wait_rx) = oneshot::channel();
        self.call_waiters.lock().await.insert(call_id, wait_tx);

        let res = self
            .execute_step(
                key,
                Msg::Call {
                    from,
                    call_id,
                    payload,
                },
                None,
                None,
                Self::now_ms(),
            )
            .await;

        let (lsn, immediate_reply) = match res {
            Ok(exec) => {
                let mut matched = None;
                let mut leftover_calls = Vec::new();
                for (cid, bytes) in exec.call_replies {
                    if cid == call_id {
                        matched = Some(bytes);
                    } else {
                        leftover_calls.push((cid, bytes));
                    }
                }
                self.deliver_deferred_replies(exec.http_replies, leftover_calls)
                    .await;
                (exec.lsn, matched)
            }
            Err(e) => {
                self.call_waiters.lock().await.remove(&call_id);
                return Err(e);
            }
        };

        if let Some(bytes) = immediate_reply {
            self.call_waiters.lock().await.remove(&call_id);
            return Ok((lsn, bytes));
        }

        match tokio::time::timeout(timeout, wait_rx).await {
            Ok(Ok(bytes)) => Ok((lsn, bytes)),
            _ => {
                self.call_waiters.lock().await.remove(&call_id);
                Err(DoExecError::Unavailable(format!(
                    "call to {key} timed out after {}ms without Cmd::ReplyCall",
                    timeout.as_millis()
                )))
            }
        }
    }

    /// Core pure-step executor used by HTTP updates, Elixir Calls, inbox messages, and durable alarms.
    pub async fn execute_step(
        &self,
        key: &ObjectKey,
        msg: Msg,
        pop_inbox_seq: Option<u64>,
        fired_alarm: Option<(u64, String)>,
        now_ms: u64,
    ) -> Result<StepExecResult, DoExecError> {
        let shard = self
            .bridge
            .shard_for(key)
            .ok_or_else(|| DoExecError::Unavailable("no DO shards initialized".into()))?;
        let native = self.native_worker(&key.worker);
        let wasm_compiled = if native.is_none() {
            let (_, spec) = self
                .bridge
                .get_worker(&key.worker)
                .ok_or_else(|| DoExecError::NotFound(format!("worker {}", key.worker.0)))?;
            let (max_fuel, max_mem, _) = Self::class_limits(&spec, &key.class);
            let compiled = self.load_worker_module(&spec).await?;
            Some((compiled, max_fuel, max_mem))
        } else {
            None
        };

        let obj_lock = self.object_lock(key).await;
        let _guard = obj_lock.lock().await;
        let env = self.bridge.resolve_worker_env(&key.worker);

        for attempt in 0..4 {
            let (fence_token, _) = self.ensure_local_claim(shard, key, now_ms).await?;

            // Self-fence check before running actor!
            let still_valid = self.claims.lock().await.get(key).is_some_and(|c| {
                c.fence_token == fence_token && Instant::now() < c.monotonic_deadline
            });
            if !still_valid {
                self.claims.lock().await.remove(key);
                continue;
            }

            let (base_lsn, prev_state) = self
                .bridge
                .read_state(shard, key, None)
                .await
                .map_err(|e| DoExecError::Unavailable(e.to_string()))?;

            let input = StepInput {
                class: key.class.clone(),
                state: prev_state.clone(),
                msg: msg.clone(),
                ctx: StepContext {
                    now_ms,
                    rng_seed: self.fresh_rng_seed(now_ms),
                    env: env.clone(),
                    self_key: Some(core_to_sdk_key(key)),
                },
            };
            let step_out = if let Some(native) = &native {
                native
                    .step(&input)
                    .map_err(|e| DoExecError::Wasm(WasmExecError::InvalidOutput(e)))?
            } else {
                let (compiled, max_fuel, max_mem) = wasm_compiled.as_ref().unwrap();
                let wasm = self.wasm.clone();
                let mod_clone = compiled.clone();
                let max_fuel = *max_fuel;
                let max_mem = *max_mem;
                tokio::task::spawn_blocking(move || {
                    wasm.run_step(&mod_clone, &input, max_fuel, max_mem)
                })
                .await
                .map_err(|e| DoExecError::Unavailable(e.to_string()))?
                .map_err(DoExecError::Wasm)?
            };

            self.record_logs(
                &key.worker,
                &key.class,
                Some(&key.id),
                now_ms,
                step_out.logs,
            );

            let records = if step_out.cmds.iter().any(|c| matches!(c, Cmd::DestroySelf)) {
                Vec::new()
            } else {
                diff_state_pages(&prev_state, &step_out.state)
            };
            let mut classified = classify_cmds(step_out.cmds);
            // Spill any outbox payload > CAS_SPILL_THRESHOLD_BYTES to S3 CAS so DO shard Raft stays tiny.
            for eff in &mut classified.new_effects {
                match eff {
                    EffectKind::SendDo { payload, .. }
                    | EffectKind::CastDo { payload, .. }
                    | EffectKind::CallDo { payload, .. }
                    | EffectKind::External { payload } => {
                        if let BlobRef::Inline(bytes) = payload
                            && bytes.len() > CAS_SPILL_THRESHOLD_BYTES
                        {
                            let raw = std::mem::take(bytes);
                            *payload = self.spill_blob(raw).await?;
                        }
                    }
                }
            }

            // Fast path: pure read-only step with zero state mutation, zero effects, zero alarms, no destroy!
            if pop_inbox_seq.is_none()
                && fired_alarm.is_none()
                && !classified.destroy_self
                && records.is_empty()
                && classified.new_effects.is_empty()
                && classified.set_alarms.is_empty()
                && classified.cancel_alarms.is_empty()
            {
                if let Some(c) = self.claims.lock().await.get_mut(key) {
                    c.last_activity = Instant::now();
                }
                return Ok(StepExecResult {
                    lsn: base_lsn,
                    http_replies: classified.http_replies,
                    call_replies: classified.call_replies,
                    destroyed: false,
                });
            }

            let no_outbox_after_destroy =
                classified.destroy_self && classified.new_effects.is_empty();
            let had_new_effects = !classified.new_effects.is_empty();
            let outcome = self
                .bridge
                .propose(
                    shard,
                    ShardCmd::CommitStep(StepCommit {
                        key: key.clone(),
                        fence_token,
                        expected_lsn: base_lsn,
                        pop_inbox_seq,
                        fired_alarm: fired_alarm.clone(),
                        records,
                        new_effects: classified.new_effects,
                        set_alarms: classified.set_alarms,
                        cancel_alarms: classified.cancel_alarms,
                        destroy_self: classified.destroy_self,
                        now_ms,
                    }),
                )
                .await
                .map_err(map_route_err)?;

            match outcome {
                ShardOutcome::StepCommitted { lsn, .. } => {
                    if had_new_effects {
                        self.notify_shard_dirty(shard);
                    }
                    if classified.destroy_self {
                        self.claims.lock().await.remove(key);
                        if no_outbox_after_destroy {
                            let _ = self.purge_destroyed_locked(shard, key).await;
                        }
                    } else if let Some(c) = self.claims.lock().await.get_mut(key) {
                        c.last_activity = Instant::now();
                    }
                    return Ok(StepExecResult {
                        lsn,
                        http_replies: classified.http_replies,
                        call_replies: classified.call_replies,
                        destroyed: classified.destroy_self,
                    });
                }
                ShardOutcome::Fenced { .. } => {
                    self.claims.lock().await.remove(key);
                    if attempt == 3 {
                        return Err(DoExecError::Conflict("fenced by newer DO owner".into()));
                    }
                }
                ShardOutcome::LsnConflict { .. } => {
                    if attempt == 3 {
                        return Err(DoExecError::Conflict(
                            "concurrent DO update conflict".into(),
                        ));
                    }
                }
                other => {
                    return Err(DoExecError::Unavailable(format!(
                        "unexpected CommitStep outcome: {other:?}"
                    )));
                }
            }
        }
        Err(DoExecError::Conflict("step retries exhausted".into()))
    }

    async fn purge_destroyed_locked(&self, shard: ShardId, key: &ObjectKey) -> bool {
        let purged = match self
            .bridge
            .propose(shard, ShardCmd::PurgeDestroyed { key: key.clone() })
            .await
        {
            Ok(ShardOutcome::Purged { purged, .. }) => purged,
            _ => false,
        };
        if purged {
            self.claims.lock().await.remove(key);
            let _ = self.bridge.delete_object_timeline(shard, key).await;
        }
        purged
    }

    /// Drive pending inbox messages, due durable alarms, pending outbox effects, and destroyed-DO
    /// GC purges on a shard leader.
    pub async fn pump_shard(self: &Arc<Self>, shard: ShardId, state: &ShardState, now_ms: u64) {
        // 1. Dispatch inbox messages & due alarms for runnable DOs (non-overlapping per DO).
        for key in state.runnable_objects(now_ms) {
            let Some(meta) = state.objects.get(&key) else {
                continue;
            };
            let work = if let Some(qmsg) = meta.inbox.front() {
                let Ok(raw_payload) = self.hydrate_blob(&qmsg.payload).await else {
                    continue;
                };
                match decode_msg_payload(&raw_payload) {
                    Ok(m) => Some((m, Some(qmsg.seq), None)),
                    Err(_) => Some((
                        Msg::Actor {
                            from: core_to_sdk_key(&key),
                            payload: raw_payload,
                        },
                        Some(qmsg.seq),
                        None,
                    )),
                }
            } else if let Some((fire_at_ms, tag)) = meta.due_alarm(now_ms) {
                Some((
                    Msg::Alarm {
                        tag: tag.clone(),
                        fired_at_ms: fire_at_ms,
                    },
                    None,
                    Some((fire_at_ms, tag)),
                ))
            } else {
                None
            };

            if let Some((msg, pop_seq, fired_alarm)) = work {
                let mut pumping = self.pumping_objects.lock().await;
                if !pumping.insert(key.clone()) {
                    continue;
                }
                drop(pumping);

                let rt = self.clone();
                let k = key.clone();
                tokio::spawn(async move {
                    if let Ok(exec) = rt.execute_step(&k, msg, pop_seq, fired_alarm, now_ms).await {
                        rt.deliver_deferred_replies(exec.http_replies, exec.call_replies)
                            .await;
                    }
                    rt.pumping_objects.lock().await.remove(&k);
                });
            }
        }

        // 2. Dispatch pending outbox effects concurrently outside the DO lock with strict single-flight!
        let pending = state.pending_effects();
        let active_keys: BTreeSet<(ObjectKey, u64)> =
            pending.iter().map(|(k, e)| (k.clone(), e.id)).collect();
        {
            let mut inflight = self.inflight_effects.lock().await;
            inflight.retain(|k, st| matches!(st, EffectFlight::Running) || active_keys.contains(k));
        }

        for (src_key, eff) in pending {
            let eff_key = (src_key.clone(), eff.id);
            {
                let mut inflight = self.inflight_effects.lock().await;
                match inflight.get(&eff_key).copied() {
                    Some(EffectFlight::Running) => continue,
                    Some(EffectFlight::CooldownUntil(until)) if now_ms < until => continue,
                    _ => {}
                }
                inflight.insert(eff_key.clone(), EffectFlight::Running);
            }
            let rt = self.clone();
            tokio::spawn(async move {
                let _delivered = rt.run_pending_effect(shard, src_key, eff).await;
                // Keep a cooldown window so a stale shard state snapshot cannot immediately re-fire
                // before the ack/delivery Raft entry is visible in the next tick; if delivery failed
                // transiently, it will retry cleanly after `EFFECT_RETRY_COOLDOWN_MS`.
                let until = Self::now_ms().saturating_add(EFFECT_RETRY_COOLDOWN_MS);
                rt.inflight_effects
                    .lock()
                    .await
                    .insert(eff_key, EffectFlight::CooldownUntil(until));
            });
        }

        // 3. Purge destroyed DOs whose outbox has fully drained (reclaims Raft + S3 storage!).
        for key in state.purgeable_destroyed_objects() {
            let mut pumping = self.pumping_objects.lock().await;
            if !pumping.insert(key.clone()) {
                continue;
            }
            drop(pumping);

            let rt = self.clone();
            let k = key.clone();
            tokio::spawn(async move {
                let lock = rt.object_lock(&k).await;
                let _guard = lock.lock().await;
                let _ = rt.purge_destroyed_locked(shard, &k).await;
                rt.pumping_objects.lock().await.remove(&k);
            });
        }
    }

    async fn deliver_cross_do_msg(
        &self,
        shard: ShardId,
        src_key: ObjectKey,
        eff_id: u64,
        target: ObjectKey,
        msg: Msg,
    ) -> bool {
        let Some(target_shard) = self.bridge.shard_for(&target) else {
            return false;
        };
        let Ok(msg_bytes) = encode_cbor(&msg) else {
            return false;
        };
        let Ok(msg_blob) = self.spill_blob(msg_bytes).await else {
            return false;
        };
        let dedup = (src_key.clone(), eff_id);
        let local_outcome = match self.bridge.fetch_s3_lsn(target_shard, &target).await {
            Ok(restored_lsn) => {
                self.bridge
                    .propose(
                        target_shard,
                        ShardCmd::EnqueueMsg {
                            key: target.clone(),
                            dedup: Some(dedup.clone()),
                            payload: msg_blob.clone(),
                            restored_lsn,
                        },
                    )
                    .await
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => Err(DoRouteError::NotLeader {
                shard: target_shard,
                leader_hint: None,
            }),
            Err(_) => return false,
        };
        let delivered = match local_outcome {
            Ok(ShardOutcome::Enqueued { .. }) => {
                self.notify_shard_dirty(target_shard);
                true
            }
            Err(DoRouteError::NotLeader { .. }) => self
                .bridge
                .enqueue_remote(target_shard, target, dedup, msg_blob)
                .await
                .is_ok(),
            _ => false,
        };
        if delivered {
            return self
                .bridge
                .propose(
                    shard,
                    ShardCmd::AckOutbox {
                        key: src_key,
                        effect_id: eff_id,
                    },
                )
                .await
                .is_ok();
        }
        false
    }

    async fn run_pending_effect(
        &self,
        shard: ShardId,
        src_key: ObjectKey,
        eff: PendingEffect,
    ) -> bool {
        match eff.kind {
            EffectKind::SendDo { target, payload } => {
                if let Err(reason) = self.check_do_cap(&src_key.worker, &target, DoOp::Cast) {
                    self.record_logs(
                        &src_key.worker,
                        &src_key.class,
                        Some(&src_key.id),
                        Self::now_ms(),
                        vec![LogEntry {
                            level: alakir_sdk::LogLevel::Warn,
                            message: reason,
                        }],
                    );
                    return self
                        .bridge
                        .propose(
                            shard,
                            ShardCmd::AckOutbox {
                                key: src_key,
                                effect_id: eff.id,
                            },
                        )
                        .await
                        .is_ok();
                }
                let Ok(raw_payload) = self.hydrate_blob(&payload).await else {
                    return false;
                };
                let msg = Msg::Actor {
                    from: core_to_sdk_key(&src_key),
                    payload: raw_payload,
                };
                self.deliver_cross_do_msg(shard, src_key, eff.id, target, msg)
                    .await
            }
            EffectKind::CastDo { target, payload } => {
                if let Err(reason) = self.check_do_cap(&src_key.worker, &target, DoOp::Cast) {
                    self.record_logs(
                        &src_key.worker,
                        &src_key.class,
                        Some(&src_key.id),
                        Self::now_ms(),
                        vec![LogEntry {
                            level: alakir_sdk::LogLevel::Warn,
                            message: reason,
                        }],
                    );
                    return self
                        .bridge
                        .propose(
                            shard,
                            ShardCmd::AckOutbox {
                                key: src_key,
                                effect_id: eff.id,
                            },
                        )
                        .await
                        .is_ok();
                }
                let Ok(raw_payload) = self.hydrate_blob(&payload).await else {
                    return false;
                };
                let msg = Msg::Cast {
                    from: Some(core_to_sdk_key(&src_key)),
                    payload: raw_payload,
                };
                self.deliver_cross_do_msg(shard, src_key, eff.id, target, msg)
                    .await
            }
            EffectKind::CallDo {
                target,
                payload,
                user_cmd_id,
                timeout_ms,
            } => {
                let effect_output = if let Err(reason) =
                    self.check_do_cap(&src_key.worker, &target, DoOp::Call)
                {
                    EffectOutput::DoErr(reason)
                } else {
                    let Ok(raw_payload) = self.hydrate_blob(&payload).await else {
                        return false;
                    };
                    self.exec_call_do_effect(Some(src_key.clone()), target, raw_payload, timeout_ms)
                        .await
                };
                let result_msg = Msg::EffectResult {
                    id: user_cmd_id,
                    result: effect_output,
                };
                if let Ok(result_bytes) = encode_cbor(&result_msg)
                    && let Ok(result_payload) = self.spill_blob(result_bytes).await
                {
                    let ok = self
                        .bridge
                        .propose(
                            shard,
                            ShardCmd::DeliverEffect {
                                key: src_key,
                                effect_id: eff.id,
                                result_payload,
                            },
                        )
                        .await
                        .is_ok();
                    if ok {
                        self.notify_shard_dirty(shard);
                    }
                    return ok;
                }
                false
            }
            EffectKind::External { payload } => {
                let Ok(raw_payload) = self.hydrate_blob(&payload).await else {
                    return false;
                };
                let Ok(cmd) = decode_cmd_payload(&raw_payload) else {
                    return false;
                };
                let (user_cmd_id, detached, result) = match cmd {
                    Cmd::HttpFetch {
                        id,
                        method,
                        url,
                        headers,
                        body,
                        timeout_ms,
                        detached,
                    } => {
                        let res = match self.check_http_cap(&src_key.worker, &url) {
                            Err(reason) => EffectOutput::HttpErr(reason),
                            Ok(()) => {
                                self.bridge
                                    .exec_http_fetch(
                                        src_key.worker.clone(),
                                        method,
                                        url,
                                        headers,
                                        body,
                                        timeout_ms,
                                    )
                                    .await
                            }
                        };
                        (id, detached, res)
                    }
                    Cmd::QueryDb {
                        id,
                        db,
                        branch,
                        sql,
                        params,
                    } => {
                        let res = match self.check_db_cap(&src_key.worker, &db) {
                            Err(reason) => EffectOutput::DbErr(reason),
                            Ok(()) => self.bridge.exec_query_db(db, branch, sql, params).await,
                        };
                        (id, false, res)
                    }
                    Cmd::CasPut { id, data } => {
                        let res = match self.check_cas_cap(&src_key.worker, CasOp::Write) {
                            Err(reason) => EffectOutput::CasErr(reason),
                            Ok(()) => self.exec_cas_put(data).await,
                        };
                        (id, false, res)
                    }
                    Cmd::CasGet { id, digest } => {
                        let res = match self.check_cas_cap(&src_key.worker, CasOp::Read) {
                            Err(reason) => EffectOutput::CasErr(reason),
                            Ok(()) => self.exec_cas_get(&digest).await,
                        };
                        (id, false, res)
                    }
                    Cmd::ReadAsset { id, path } => {
                        let res = self.exec_read_asset(&src_key.worker, &path).await;
                        (id, false, res)
                    }
                    Cmd::AcquireLease {
                        id,
                        name,
                        holder,
                        ttl_ms,
                    } => {
                        let res = match self.check_lease_cap(&src_key.worker, &name) {
                            Err(reason) => EffectOutput::LeaseErr(reason),
                            Ok(()) => self.bridge.exec_acquire_lease(name, holder, ttl_ms).await,
                        };
                        (id, false, res)
                    }
                    Cmd::RenewLease {
                        id,
                        name,
                        holder,
                        fence_token,
                        ttl_ms,
                    } => {
                        let res = match self.check_lease_cap(&src_key.worker, &name) {
                            Err(reason) => EffectOutput::LeaseErr(reason),
                            Ok(()) => {
                                self.bridge
                                    .exec_renew_lease(name, holder, fence_token, ttl_ms)
                                    .await
                            }
                        };
                        (id, false, res)
                    }
                    Cmd::ReleaseLease {
                        id,
                        name,
                        holder,
                        fence_token,
                    } => {
                        let res = match self.check_lease_cap(&src_key.worker, &name) {
                            Err(reason) => EffectOutput::LeaseErr(reason),
                            Ok(()) => {
                                self.bridge
                                    .exec_release_lease(name, holder, fence_token)
                                    .await
                            }
                        };
                        (id, false, res)
                    }
                    _ => return false,
                };
                if detached {
                    return self
                        .bridge
                        .propose(
                            shard,
                            ShardCmd::AckOutbox {
                                key: src_key,
                                effect_id: eff.id,
                            },
                        )
                        .await
                        .is_ok();
                }
                let result_msg = Msg::EffectResult {
                    id: user_cmd_id,
                    result,
                };
                if let Ok(result_bytes) = encode_cbor(&result_msg)
                    && let Ok(result_payload) = self.spill_blob(result_bytes).await
                {
                    let ok = self
                        .bridge
                        .propose(
                            shard,
                            ShardCmd::DeliverEffect {
                                key: src_key,
                                effect_id: eff.id,
                                result_payload,
                            },
                        )
                        .await
                        .is_ok();
                    if ok {
                        self.notify_shard_dirty(shard);
                    }
                    return ok;
                }
                false
            }
        }
    }

    /// Flush a DO to S3, release its lease, and evict it from both `ShardState.objects` and
    /// `PageServerCore.timelines` (scale-to-zero hibernation / `O(active DOs)` RAM bound).
    pub async fn hibernate_and_evict(&self, key: &ObjectKey) -> Result<bool, DoExecError> {
        let shard = self
            .bridge
            .shard_for(key)
            .ok_or_else(|| DoExecError::Unavailable("no DO shards initialized".into()))?;
        let obj_lock = self.object_lock(key).await;
        let _guard = obj_lock.lock().await;

        let flushed_lsn = self
            .bridge
            .flush_object(shard, key)
            .await
            .map_err(|e| DoExecError::Unavailable(e.to_string()))?;

        if flushed_lsn > 0 {
            let _ = self
                .bridge
                .propose(
                    shard,
                    ShardCmd::AdvanceS3Horizon {
                        key: key.clone(),
                        flushed_lsn,
                    },
                )
                .await
                .map_err(map_route_err)?;
        }

        let removed_claim = self.claims.lock().await.remove(key);
        if let Some(claim) = removed_claim {
            let _ = self
                .bridge
                .propose(
                    shard,
                    ShardCmd::Release {
                        key: key.clone(),
                        node: self.bridge.node_id(),
                        fence_token: claim.fence_token,
                    },
                )
                .await
                .map_err(map_route_err)?;
        }

        let evicted = match self
            .bridge
            .propose(shard, ShardCmd::EvictDormant { key: key.clone() })
            .await
            .map_err(map_route_err)?
        {
            ShardOutcome::Evicted { evicted, .. } => evicted,
            _ => false,
        };
        if evicted {
            let _ = self.bridge.evict_local_timeline(shard, key).await;
        }
        Ok(evicted)
    }

    /// Sweep locally claimed DOs that have exceeded their class's `idle_hibernate_ms` and hibernate them.
    pub async fn sweep_idle_hibernation(self: &Arc<Self>) {
        let candidates: Vec<(ObjectKey, Duration)> = {
            let now = Instant::now();
            self.claims
                .lock()
                .await
                .iter()
                .map(|(k, c)| (k.clone(), now.saturating_duration_since(c.last_activity)))
                .collect()
        };
        for (key, idle_for) in candidates {
            let idle_ms = if let Some(native) = self.native_worker(&key.worker) {
                native.idle_hibernate_ms(&key.class)
            } else if let Some((_, spec)) = self.bridge.get_worker(&key.worker) {
                Self::class_limits(&spec, &key.class).2
            } else {
                continue;
            };
            if idle_ms > 0 && idle_for >= Duration::from_millis(idle_ms) {
                let _ = self.hibernate_and_evict(&key).await;
            }
        }
    }
}

fn decode_msg_payload(raw: &[u8]) -> Result<Msg, String> {
    if let Ok(m) = decode_cbor::<Msg>(raw) {
        return Ok(m);
    }
    serde_json::from_slice::<Msg>(raw).map_err(|e| e.to_string())
}

fn decode_cmd_payload(raw: &[u8]) -> Result<Cmd, String> {
    if let Ok(c) = decode_cbor::<Cmd>(raw) {
        return Ok(c);
    }
    serde_json::from_slice::<Cmd>(raw).map_err(|e| e.to_string())
}

fn map_route_err(e: DoRouteError) -> DoExecError {
    match e {
        DoRouteError::NotLeader { shard, leader_hint } => {
            DoExecError::NotLeader { shard, leader_hint }
        }
        DoRouteError::NotFound(s) => DoExecError::NotFound(s),
        DoRouteError::Unavailable(s) => DoExecError::Unavailable(s),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn encode_leb_u32(mut v: u32, out: &mut Vec<u8>) {
        loop {
            let mut b = (v & 0x7F) as u8;
            v >>= 7;
            if v != 0 {
                b |= 0x80;
            }
            out.push(b);
            if v == 0 {
                break;
            }
        }
    }

    fn encode_leb_i64(mut v: i64, out: &mut Vec<u8>) {
        loop {
            let b = (v & 0x7F) as u8;
            v >>= 7;
            let done = (v == 0 && (b & 0x40) == 0) || (v == -1 && (b & 0x40) != 0);
            out.push(if done { b } else { b | 0x80 });
            if done {
                break;
            }
        }
    }

    fn push_section(wasm: &mut Vec<u8>, id: u8, body: &[u8]) {
        wasm.push(id);
        encode_leb_u32(body.len() as u32, wasm);
        wasm.extend_from_slice(body);
    }

    /// Build a minimal valid Wasm ABI v0 module (NO `alakir_abi_version` export) that returns a
    /// static JSON `StepOutput` from linear memory offset 1024.
    fn build_minimal_v0_json_wasm(json_out: &[u8]) -> Vec<u8> {
        let mut wasm = vec![0x00, 0x61, 0x73, 0x6D, 0x01, 0x00, 0x00, 0x00];
        let out_ptr: u64 = 1024;
        let packed: i64 = ((out_ptr << 32) | (json_out.len() as u64)) as i64;

        // Type section (id=1): [0]: (i32)->i32, [1]: (i32,i32)->i64
        let mut sec = Vec::new();
        encode_leb_u32(2, &mut sec);
        sec.extend_from_slice(&[0x60, 1, 0x7F, 1, 0x7F]);
        sec.extend_from_slice(&[0x60, 2, 0x7F, 0x7F, 1, 0x7E]);
        push_section(&mut wasm, 1, &sec);

        // Function section (id=3): func 0 = type 0 (alloc), func 1 = type 1 (step)
        push_section(&mut wasm, 3, &[2, 0, 1]);

        // Memory section (id=5): 1 page (64 KiB)
        push_section(&mut wasm, 5, &[1, 0x00, 1]);

        // Export section (id=7): memory, alakir_alloc, alakir_step (NO alakir_abi_version!)
        let mut exp = Vec::new();
        encode_leb_u32(3, &mut exp);
        for (name, kind, idx) in [
            ("memory", 0x02u8, 0u32),
            ("alakir_alloc", 0x00u8, 0u32),
            ("alakir_step", 0x00u8, 1u32),
        ] {
            encode_leb_u32(name.len() as u32, &mut exp);
            exp.extend_from_slice(name.as_bytes());
            exp.push(kind);
            encode_leb_u32(idx, &mut exp);
        }
        push_section(&mut wasm, 7, &exp);

        // Code section (id=10):
        //   func 0 (alakir_alloc): returns i32.const 4096
        //   func 1 (alakir_step):  returns i64.const packed
        let mut f0 = vec![0x00, 0x41]; // 0 locals, i32.const
        encode_leb_i64(4096, &mut f0);
        f0.push(0x0B);

        let mut f1 = vec![0x00, 0x42]; // 0 locals, i64.const
        encode_leb_i64(packed, &mut f1);
        f1.push(0x0B);

        let mut code = Vec::new();
        encode_leb_u32(2, &mut code);
        for f in [&f0, &f1] {
            encode_leb_u32(f.len() as u32, &mut code);
            code.extend_from_slice(f);
        }
        push_section(&mut wasm, 10, &code);

        // Data section (id=11): active segment placing `json_out` at offset 1024.
        let mut data = Vec::new();
        encode_leb_u32(1, &mut data);
        data.push(0x00); // memory 0
        data.push(0x41); // i32.const
        encode_leb_i64(out_ptr as i64, &mut data);
        data.push(0x0B);
        encode_leb_u32(json_out.len() as u32, &mut data);
        data.extend_from_slice(json_out);
        push_section(&mut wasm, 11, &data);

        wasm
    }

    #[test]
    fn wasm_abi_v0_json_backwards_compatibility() {
        let engine = WasmActorEngine::new().unwrap();
        let expected_out = StepOutput {
            state: b"legacy-v0-state".to_vec(),
            cmds: vec![Cmd::reply_http(1, HttpResponse::text(200, "hello-v0"))],
            logs: Vec::new(),
        };
        let json_bytes = serde_json::to_vec(&expected_out).unwrap();
        let wasm_bytes = build_minimal_v0_json_wasm(&json_bytes);
        let digest = CasDigest::from_hex("0".repeat(64)).unwrap();

        let compiled = engine.get_or_compile(&digest, &wasm_bytes).unwrap();
        assert_eq!(
            compiled.abi_version, 0,
            "module without alakir_abi_version must negotiate ABI v0 (JSON)"
        );

        let step_in = StepInput {
            class: String::new(),
            state: Vec::new(),
            msg: Msg::Http(HttpRequest::get(1, "/")),
            ctx: StepContext::default(),
        };
        let got = engine.run_step(&compiled, &step_in, 1_000_000, 8).unwrap();
        assert_eq!(got.state, b"legacy-v0-state");
        assert_eq!(got.cmds.len(), 1);
    }
}
