//! Elm-Wasm Durable Object & Worker execution engine (`wasmtime`), actor scheduler,
//! 1-RTT HTTP update / lock-free `view` paths, durable outbox `EffectRunner`, and idle hibernation.
//!
//! Because `Actor::update(state, msg) -> (state', Vec<Cmd>)` is 100% pure with zero host imports:
//! - Every step runs on a blocking pool with strict `wasmtime` fuel & memory caps.
//! - A trap / OOM / infinite loop aborts only that step without crashing the daemon or mutating state.
//! - Slow effects (`HttpFetch`, `QueryDb`, cross-shard `SendDo`) run outside the DO lock and deliver
//!   results back via `ShardCmd::DeliverEffect`, surviving node crashes and hibernations.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use alakir_core::do_shard::{
    EffectKind, ObjectKey, PendingEffect, ShardCmd, ShardOutcome, ShardState, StepCommit,
};
use alakir_core::safekeeper::Lsn;
use alakir_core::types::{
    BlobRef, CAS_SPILL_THRESHOLD_BYTES, CasDigest, DoClassSpec, NodeId, ShardId, WorkerName,
    WorkerSpec,
};
use alakir_sdk::{
    Cmd, EffectOutput, HttpRequest, HttpResponse, Msg, ObjectKey as SdkObjectKey, StepInput,
    StepOutput, ViewInput, ViewOutput,
};
use tokio::sync::{Mutex, oneshot};
use wasmtime::{Config, Engine, Instance, Module, Store, StoreLimits, StoreLimitsBuilder, Trap};

use crate::do_shard::diff_state_pages;
use crate::runtime::BoxFuture;

pub const DEFAULT_DO_LEASE_TTL_MS: u64 = 4_000;
pub const DEFAULT_DO_FENCE_MARGIN_MS: u64 = 800;
const DEFAULT_MAX_FUEL: u64 = 10_000_000;
const DEFAULT_MAX_MEMORY_MB: u32 = 32;
const DEFAULT_MAX_OUTPUT_BYTES: usize = 8 * 1024 * 1024;
const EFFECT_RETRY_COOLDOWN_MS: u64 = 750;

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

/// Shared `wasmtime` engine caching compiled `Arc<Module>`s once per content-addressed `CasDigest`.
pub struct WasmActorEngine {
    engine: Engine,
    cache: RwLock<BTreeMap<CasDigest, Arc<Module>>>,
}

impl WasmActorEngine {
    pub fn new() -> Result<Self, WasmExecError> {
        let mut cfg = Config::new();
        cfg.consume_fuel(true);
        let engine = Engine::new(&cfg).map_err(|e| WasmExecError::Compile(e.to_string()))?;
        Ok(Self {
            engine,
            cache: RwLock::new(BTreeMap::new()),
        })
    }

    /// Return an already-compiled `Module` for `digest` if present in RAM (zero CAS/disk I/O).
    pub fn get_cached(&self, digest: &CasDigest) -> Option<Arc<Module>> {
        self.cache.read().unwrap().get(digest).cloned()
    }

    /// Return a cached compiled `Module` for `digest`, compiling once on miss.
    pub fn get_or_compile(
        &self,
        digest: &CasDigest,
        wasm_bytes: &[u8],
    ) -> Result<Arc<Module>, WasmExecError> {
        if let Some(m) = self.cache.read().unwrap().get(digest).cloned() {
            return Ok(m);
        }
        let compiled = Arc::new(
            Module::new(&self.engine, wasm_bytes)
                .map_err(|e| WasmExecError::Compile(e.to_string()))?,
        );
        self.cache
            .write()
            .unwrap()
            .insert(digest.clone(), compiled.clone());
        Ok(compiled)
    }

    pub fn run_step(
        &self,
        module: &Module,
        input: &StepInput,
        max_fuel: u64,
        max_memory_mb: u32,
    ) -> Result<StepOutput, WasmExecError> {
        let raw_in =
            serde_json::to_vec(input).map_err(|e| WasmExecError::InvalidOutput(e.to_string()))?;
        let raw_out = self.invoke_abi(module, "alakir_step", &raw_in, max_fuel, max_memory_mb)?;
        serde_json::from_slice(&raw_out).map_err(|e| WasmExecError::InvalidOutput(e.to_string()))
    }

    pub fn run_view(
        &self,
        module: &Module,
        input: &ViewInput,
        max_fuel: u64,
        max_memory_mb: u32,
    ) -> Result<ViewOutput, WasmExecError> {
        let raw_in =
            serde_json::to_vec(input).map_err(|e| WasmExecError::InvalidOutput(e.to_string()))?;
        let raw_out = self.invoke_abi(module, "alakir_view", &raw_in, max_fuel, max_memory_mb)?;
        serde_json::from_slice(&raw_out).map_err(|e| WasmExecError::InvalidOutput(e.to_string()))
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
    pub new_effects: Vec<EffectKind>,
    pub set_alarms: Vec<(u64, String)>,
    pub cancel_alarms: Vec<String>,
}

/// Partition pure `alakir_sdk::Cmd`s into immediate HTTP replies vs durable shard outbox/alarms.
pub fn classify_cmds(cmds: Vec<Cmd>) -> ClassifiedCmds {
    let mut out = ClassifiedCmds::default();
    for cmd in cmds {
        match cmd {
            Cmd::ReplyHttp { req_id, response } => out.http_replies.push((req_id, response)),
            Cmd::SendDo { target, payload } => out.new_effects.push(EffectKind::SendDo {
                target: sdk_to_core_key(&target),
                payload: BlobRef::Inline(payload),
            }),
            ext @ (Cmd::HttpFetch { .. } | Cmd::QueryDb { .. }) => {
                if let Ok(payload) = serde_json::to_vec(&ext) {
                    out.new_effects.push(EffectKind::External {
                        payload: BlobRef::Inline(payload),
                    });
                }
            }
            Cmd::SetAlarm { fire_at_ms, tag } => out.set_alarms.push((fire_at_ms, tag)),
            Cmd::CancelAlarm { tag } => out.cancel_alarms.push(tag),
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

/// Narrow async bridge decoupling `DoRuntime` from daemon internals so it runs identically
/// in unit tests, multi-node E2E tests, and the full Alakir daemon.
pub trait DoClusterBridge: Send + Sync {
    fn node_id(&self) -> NodeId;

    fn get_worker(&self, name: &WorkerName) -> Option<(u64, WorkerSpec)>;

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

    fn enqueue_remote<'a>(
        &'a self,
        target_shard: ShardId,
        target_key: ObjectKey,
        dedup: (ObjectKey, u64),
        payload: BlobRef,
    ) -> BoxFuture<'a, Result<(), String>>;

    fn cas_get<'a>(&'a self, digest: &'a CasDigest) -> BoxFuture<'a, io::Result<Vec<u8>>>;

    fn cas_put<'a>(&'a self, bytes: Vec<u8>) -> BoxFuture<'a, io::Result<CasDigest>>;

    fn exec_http_fetch<'a>(
        &'a self,
        method: String,
        url: String,
        headers: BTreeMap<String, String>,
        body: Vec<u8>,
    ) -> BoxFuture<'a, EffectOutput>;

    fn exec_query_db<'a>(&'a self, db: String, sql: String) -> BoxFuture<'a, EffectOutput>;
}

#[derive(Debug, Clone)]
struct LocalClaim {
    fence_token: u64,
    monotonic_deadline: Instant,
    last_activity: Instant,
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
        // Keep active task queues hot longer; hibernate idle workflows/schedules after 60s.
        if class == alakir_temporal::protocol::CLASS_TASK_QUEUE {
            300_000
        } else {
            60_000
        }
    }
}

/// Full Elm-Wasm Durable Object & Worker host runtime (1-RTT HTTP, lock-free `view`,
/// sequential per-DO execution, self-fencing, durable outbox runner, alarms & hibernation).
pub struct DoRuntime {
    wasm: Arc<WasmActorEngine>,
    native_workers: RwLock<BTreeMap<WorkerName, Arc<dyn NativeWorker>>>,
    bridge: Arc<dyn DoClusterBridge>,
    next_req_id: AtomicU64,
    claims: Mutex<BTreeMap<ObjectKey, LocalClaim>>,
    object_locks: Mutex<BTreeMap<ObjectKey, Arc<Mutex<()>>>>,
    http_waiters: Mutex<BTreeMap<u64, oneshot::Sender<HttpResponse>>>,
    /// Tracks effects currently running or in retry cooldown: `(key, effect_id) -> last_attempt_ms`.
    inflight_effects: Mutex<BTreeMap<(ObjectKey, u64), u64>>,
    /// Tracks currently running inbox/alarm pumps per object so periodic ticks never overlap.
    pumping_objects: Mutex<BTreeSet<ObjectKey>>,
}

impl DoRuntime {
    pub fn new(wasm: Arc<WasmActorEngine>, bridge: Arc<dyn DoClusterBridge>) -> Self {
        let mut natives: BTreeMap<WorkerName, Arc<dyn NativeWorker>> = BTreeMap::new();
        natives.insert(
            WorkerName(alakir_temporal::protocol::TEMPORAL_WORKER.to_string()),
            Arc::new(TemporalWorkerAdapter),
        );
        Self {
            wasm,
            native_workers: RwLock::new(natives),
            bridge,
            next_req_id: AtomicU64::new(1),
            claims: Mutex::new(BTreeMap::new()),
            object_locks: Mutex::new(BTreeMap::new()),
            http_waiters: Mutex::new(BTreeMap::new()),
            inflight_effects: Mutex::new(BTreeMap::new()),
            pumping_objects: Mutex::new(BTreeSet::new()),
        }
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
                def.max_fuel.max(DEFAULT_MAX_FUEL),
                def.max_memory_mb.max(DEFAULT_MAX_MEMORY_MB),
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
            // Still well inside our monotonic self-fence window; read current LSN without holding `claims` lock.
            return match self.bridge.read_state(shard, key, None).await {
                Ok((lsn, _)) => Ok((tok, lsn)),
                Err(_) => Ok((tok, 0)),
            };
        }

        // Fail closed on transient S3 outages so waking an evicted DO NEVER resets `committed_lsn` to 0!
        let restored_lsn =
            self.bridge.fetch_s3_lsn(shard, key).await.map_err(|e| {
                DoExecError::Unavailable(format!("S3 unavailable waking {key}: {e}"))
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

    async fn load_worker_module(&self, spec: &WorkerSpec) -> Result<Arc<Module>, DoExecError> {
        if let Some(m) = self.wasm.get_cached(&spec.wasm_digest) {
            return Ok(m);
        }
        let wasm_bytes = self.bridge.cas_get(&spec.wasm_digest).await.map_err(|e| {
            DoExecError::Unavailable(format!("CAS fetch {}: {e}", spec.wasm_digest))
        })?;
        let wasm = self.wasm.clone();
        let digest = spec.wasm_digest.clone();
        tokio::task::spawn_blocking(move || wasm.get_or_compile(&digest, &wasm_bytes))
            .await
            .map_err(|e| DoExecError::Unavailable(e.to_string()))?
            .map_err(DoExecError::Wasm)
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

    /// Execute a stateless Worker (`State = ()`, zero Raft writes) directly on this node.
    pub async fn handle_stateless_worker(
        &self,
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
        let module = self.load_worker_module(&spec).await?;
        let wasm = self.wasm.clone();
        let req_id = req.id;
        let input = StepInput {
            class: String::new(),
            state: Vec::new(),
            msg: Msg::Http(req),
        };
        let step_out = tokio::task::spawn_blocking(move || {
            wasm.run_step(&module, &input, DEFAULT_MAX_FUEL, DEFAULT_MAX_MEMORY_MB)
        })
        .await
        .map_err(|e| DoExecError::Unavailable(e.to_string()))?
        .map_err(DoExecError::Wasm)?;

        for cmd in step_out.cmds {
            if let Cmd::ReplyHttp {
                req_id: rid,
                response,
            } = cmd
                && (rid == req_id || rid == 0)
            {
                return Ok(response);
            }
        }
        Ok(HttpResponse::status(204))
    }

    /// Execute a pure, lock-free `Actor::view(&state, req)` (zero Raft writes, supports `AT LSN`).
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
        let input = ViewInput {
            class: key.class.clone(),
            state: state_bytes,
            req,
        };
        let out = if let Some(native) = native {
            native
                .view(&input)
                .map_err(|e| DoExecError::Wasm(WasmExecError::InvalidOutput(e)))?
        } else {
            let (_, spec) = wasm_spec.unwrap();
            let (max_fuel, max_mem, _) = Self::class_limits(&spec, &key.class);
            let module = self.load_worker_module(&spec).await?;
            let wasm = self.wasm.clone();
            tokio::task::spawn_blocking(move || wasm.run_view(&module, &input, max_fuel, max_mem))
                .await
                .map_err(|e| DoExecError::Unavailable(e.to_string()))?
                .map_err(DoExecError::Wasm)?
        };
        Ok((resolved_lsn, out.response))
    }

    /// Execute an HTTP `update(state, Msg::Http(req))` in **1 atomic Raft RTT**!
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
            Ok((lsn, replies)) => {
                let mut matched = None;
                for (rid, resp) in replies {
                    if rid == req_id {
                        matched = Some(resp);
                    } else if let Some(tx) = self.http_waiters.lock().await.remove(&rid) {
                        let _ = tx.send(resp);
                    }
                }
                (lsn, matched)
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

    /// Core pure-step executor used by HTTP updates, inbox messages, and durable alarms.
    pub async fn execute_step(
        &self,
        key: &ObjectKey,
        msg: Msg,
        pop_inbox_seq: Option<u64>,
        fired_alarm: Option<(u64, String)>,
        now_ms: u64,
    ) -> Result<(Lsn, Vec<(u64, HttpResponse)>), DoExecError> {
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
            let module = self.load_worker_module(&spec).await?;
            Some((module, max_fuel, max_mem))
        } else {
            None
        };

        let obj_lock = self.object_lock(key).await;
        let _guard = obj_lock.lock().await;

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
            };
            let step_out = if let Some(native) = &native {
                native
                    .step(&input)
                    .map_err(|e| DoExecError::Wasm(WasmExecError::InvalidOutput(e)))?
            } else {
                let (module, max_fuel, max_mem) = wasm_compiled.as_ref().unwrap();
                let wasm = self.wasm.clone();
                let mod_clone = module.clone();
                let max_fuel = *max_fuel;
                let max_mem = *max_mem;
                tokio::task::spawn_blocking(move || {
                    wasm.run_step(&mod_clone, &input, max_fuel, max_mem)
                })
                .await
                .map_err(|e| DoExecError::Unavailable(e.to_string()))?
                .map_err(DoExecError::Wasm)?
            };

            let records = diff_state_pages(&prev_state, &step_out.state);
            let mut classified = classify_cmds(step_out.cmds);
            // Spill any outbox payload > CAS_SPILL_THRESHOLD_BYTES to S3 CAS so DO shard Raft stays tiny.
            for eff in &mut classified.new_effects {
                match eff {
                    EffectKind::SendDo { payload, .. } | EffectKind::External { payload } => {
                        if let BlobRef::Inline(bytes) = payload
                            && bytes.len() > CAS_SPILL_THRESHOLD_BYTES
                        {
                            let raw = std::mem::take(bytes);
                            *payload = self.spill_blob(raw).await?;
                        }
                    }
                }
            }

            // Fast path: pure read-only HTTP step with zero state mutation, zero effects, zero alarms!
            if pop_inbox_seq.is_none()
                && fired_alarm.is_none()
                && records.is_empty()
                && classified.new_effects.is_empty()
                && classified.set_alarms.is_empty()
                && classified.cancel_alarms.is_empty()
            {
                if let Some(c) = self.claims.lock().await.get_mut(key) {
                    c.last_activity = Instant::now();
                }
                return Ok((base_lsn, classified.http_replies));
            }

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
                        now_ms,
                    }),
                )
                .await
                .map_err(map_route_err)?;

            match outcome {
                ShardOutcome::StepCommitted { lsn, .. } => {
                    if let Some(c) = self.claims.lock().await.get_mut(key) {
                        c.last_activity = Instant::now();
                    }
                    return Ok((lsn, classified.http_replies));
                }
                ShardOutcome::Fenced { .. } => {
                    // Self-fence immediately and drop local claim cache!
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

    /// Drive pending inbox messages, due durable alarms, and pending outbox effects on a shard leader.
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
                match serde_json::from_slice::<Msg>(&raw_payload) {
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
                    if let Ok((_, replies)) =
                        rt.execute_step(&k, msg, pop_seq, fired_alarm, now_ms).await
                    {
                        for (rid, resp) in replies {
                            if let Some(tx) = rt.http_waiters.lock().await.remove(&rid) {
                                let _ = tx.send(resp);
                            }
                        }
                    }
                    rt.pumping_objects.lock().await.remove(&k);
                });
            }
        }

        // 2. Dispatch pending outbox effects concurrently outside the DO lock!
        for (src_key, eff) in state.pending_effects() {
            let eff_key = (src_key.clone(), eff.id);
            {
                let mut inflight = self.inflight_effects.lock().await;
                if let Some(&last_try) = inflight.get(&eff_key)
                    && now_ms.saturating_sub(last_try) < EFFECT_RETRY_COOLDOWN_MS
                {
                    continue;
                }
                inflight.insert(eff_key.clone(), now_ms);
            }
            let rt = self.clone();
            tokio::spawn(async move {
                rt.run_pending_effect(shard, src_key, eff).await;
                rt.inflight_effects.lock().await.remove(&eff_key);
            });
        }
    }

    async fn run_pending_effect(&self, shard: ShardId, src_key: ObjectKey, eff: PendingEffect) {
        match eff.kind {
            EffectKind::SendDo { target, payload } => {
                let Some(target_shard) = self.bridge.shard_for(&target) else {
                    return;
                };
                let Ok(raw_payload) = self.hydrate_blob(&payload).await else {
                    return;
                };
                let msg = Msg::Actor {
                    from: core_to_sdk_key(&src_key),
                    payload: raw_payload,
                };
                let Ok(msg_bytes) = serde_json::to_vec(&msg) else {
                    return;
                };
                let Ok(msg_blob) = self.spill_blob(msg_bytes).await else {
                    return;
                };
                let dedup = (src_key.clone(), eff.id);
                // Fast path: try local propose if target shard leader is on this node,
                // else forward over peer mesh! Fail closed on S3 errors so evicted targets keep RPO=0.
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
                    Err(_) => return,
                };
                let delivered = match local_outcome {
                    Ok(ShardOutcome::Enqueued { .. }) => true,
                    Err(DoRouteError::NotLeader { .. }) => self
                        .bridge
                        .enqueue_remote(target_shard, target, dedup, msg_blob)
                        .await
                        .is_ok(),
                    _ => false,
                };
                if delivered {
                    let _ = self
                        .bridge
                        .propose(
                            shard,
                            ShardCmd::AckOutbox {
                                key: src_key,
                                effect_id: eff.id,
                            },
                        )
                        .await;
                }
            }
            EffectKind::External { payload } => {
                let Ok(raw_payload) = self.hydrate_blob(&payload).await else {
                    return;
                };
                let Ok(cmd) = serde_json::from_slice::<Cmd>(&raw_payload) else {
                    return;
                };
                let (user_cmd_id, result) = match cmd {
                    Cmd::HttpFetch {
                        id,
                        method,
                        url,
                        headers,
                        body,
                    } => (
                        id,
                        self.bridge
                            .exec_http_fetch(method, url, headers, body)
                            .await,
                    ),
                    Cmd::QueryDb { id, db, sql } => (id, self.bridge.exec_query_db(db, sql).await),
                    _ => return,
                };
                let result_msg = Msg::EffectResult {
                    id: user_cmd_id,
                    result,
                };
                if let Ok(result_bytes) = serde_json::to_vec(&result_msg)
                    && let Ok(result_payload) = self.spill_blob(result_bytes).await
                {
                    let _ = self
                        .bridge
                        .propose(
                            shard,
                            ShardCmd::DeliverEffect {
                                key: src_key,
                                effect_id: eff.id,
                                result_payload,
                            },
                        )
                        .await;
                }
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

fn map_route_err(e: DoRouteError) -> DoExecError {
    match e {
        DoRouteError::NotLeader { shard, leader_hint } => {
            DoExecError::NotLeader { shard, leader_hint }
        }
        DoRouteError::NotFound(s) => DoExecError::NotFound(s),
        DoRouteError::Unavailable(s) => DoExecError::Unavailable(s),
    }
}
