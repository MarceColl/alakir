//! Bridges `DoRuntime` (Elm-Wasm actors) with the Alakir daemon's `DoShardManager`,
//! `NeonCompute`, peer HTTP mesh, and outbound `hyper` HTTP client — completely non-blocking.

use std::collections::BTreeMap;
use std::io;
use std::sync::Arc;
use std::time::Duration;

use alakir_core::do_shard::{ObjectKey, ShardCmd, ShardOutcome, StepCommit, shard_for_key};
use alakir_core::safekeeper::Lsn;
use alakir_core::state::ClusterState;
use alakir_core::types::{
    BlobRef, BranchName, CasDigest, DbName, DoShardSpec, NodeId, ShardId, WorkerName, WorkerSpec,
};
use alakir_sdk::{EffectOutput, HttpRequest as SdkHttpRequest, HttpResponse as SdkHttpResponse};
use base64::Engine as _;
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::header::{HeaderName, HeaderValue};
use hyper::{Method, Request};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use tokio::sync::{mpsc, oneshot, watch};

use crate::api::{
    ApiClient, DoEnqueueRequest, DoEvictResponse, DoForkResponse, DoHttpCallRequest,
    DoHttpCallResponse, DoStateResponse,
};
use crate::cas::CasStore;
use crate::do_runtime::{DoClusterBridge, DoExecError, DoRouteError, DoRuntime, WasmActorEngine};
use crate::do_shard::{DoShardProposalResult, SharedDoShardManager, diff_state_pages};
use crate::neon_compute::NeonCompute;
use crate::runtime::BoxFuture;

/// Lock-free snapshot of `ClusterState` fields needed by `DoRuntime` & `DoGateway`.
#[derive(Debug, Clone)]
pub struct DoClusterSnapshot {
    pub node_id: NodeId,
    pub api_token: Option<String>,
    pub api_addrs: BTreeMap<NodeId, String>,
    pub workers: BTreeMap<WorkerName, (u64, WorkerSpec)>,
    pub do_shards: BTreeMap<ShardId, DoShardSpec>,
}

impl DoClusterSnapshot {
    pub fn from_state(node_id: NodeId, api_token: Option<String>, state: &ClusterState) -> Self {
        let mut api_addrs = BTreeMap::new();
        for node in state.nodes.values() {
            if let Some(addr) = node.labels.get("_api_addr") {
                api_addrs.insert(node.id, addr.clone());
            }
        }
        let workers = state
            .workers
            .iter()
            .map(|(k, w)| (k.clone(), (w.generation, w.spec.clone())))
            .collect();
        Self {
            node_id,
            api_token,
            api_addrs,
            workers,
            do_shards: state.do_shards.clone(),
        }
    }
}

/// Async requests sent from `DaemonDoBridge` / HTTP API handlers into the daemon loop.
#[allow(clippy::large_enum_variant)]
pub enum DoDaemonReq {
    Propose {
        shard: ShardId,
        cmd: ShardCmd,
        reply: oneshot::Sender<DoShardProposalResult>,
    },
    ProposeBatch {
        shard: ShardId,
        cmds: Vec<ShardCmd>,
        reply: oneshot::Sender<Result<Vec<ShardOutcome>, DoShardProposalResult>>,
    },
    ReadIndex {
        shard: ShardId,
        reply: oneshot::Sender<Result<u64, (Option<NodeId>, String)>>,
    },
    EnsureDoShards {
        reply: oneshot::Sender<Result<(), String>>,
    },
}

pub type DoWakeupMap = Arc<std::sync::Mutex<BTreeMap<ObjectKey, Arc<tokio::sync::Notify>>>>;

pub fn percent_encode_segment(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

pub fn percent_decode_segment(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2]))
        {
            out.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8(out).unwrap_or_else(|_| s.to_string())
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

pub fn notify_wakeup(map: &DoWakeupMap, key: &ObjectKey) {
    if let Some(n) = map.lock().unwrap().get(key).cloned() {
        n.notify_waiters();
    }
}

pub struct DaemonDoBridge {
    shards: SharedDoShardManager,
    snap_rx: watch::Receiver<Arc<DoClusterSnapshot>>,
    req_tx: mpsc::Sender<DoDaemonReq>,
    neon_compute: Arc<NeonCompute>,
    cas: Arc<CasStore>,
    http_client: Client<HttpConnector, Full<Bytes>>,
    wakeups: DoWakeupMap,
}

impl DaemonDoBridge {
    pub fn new(
        shards: SharedDoShardManager,
        snap_rx: watch::Receiver<Arc<DoClusterSnapshot>>,
        req_tx: mpsc::Sender<DoDaemonReq>,
        neon_compute: Arc<NeonCompute>,
        cas: Arc<CasStore>,
        wakeups: DoWakeupMap,
    ) -> Self {
        let mut connector = HttpConnector::new();
        connector.enforce_http(false);
        let http_client = Client::builder(TokioExecutor::new()).build(connector);
        Self {
            shards,
            snap_rx,
            req_tx,
            neon_compute,
            cas,
            http_client,
            wakeups,
        }
    }

    fn peer_client(&self, node_id: NodeId) -> Option<ApiClient> {
        let snap = self.snap_rx.borrow().clone();
        let addr = snap.api_addrs.get(&node_id)?.clone();
        Some(ApiClient::new(addr).with_token(snap.api_token.clone()))
    }

    fn shard_peer_candidates(&self, shard: ShardId, hint: Option<NodeId>) -> Vec<NodeId> {
        let snap = self.snap_rx.borrow().clone();
        let my_id = snap.node_id;
        let mut out = Vec::new();
        if let Some(h) = hint
            && h != my_id
        {
            out.push(h);
        }
        if let Some(spec) = snap.do_shards.get(&shard) {
            for &m in &spec.members {
                if m != my_id && !out.contains(&m) {
                    out.push(m);
                }
            }
        }
        for &id in snap.api_addrs.keys() {
            if id != my_id && !out.contains(&id) {
                out.push(id);
            }
        }
        out
    }
}

impl DoClusterBridge for DaemonDoBridge {
    fn node_id(&self) -> NodeId {
        self.snap_rx.borrow().node_id
    }

    fn get_worker(&self, name: &WorkerName) -> Option<(u64, WorkerSpec)> {
        self.snap_rx.borrow().workers.get(name).cloned()
    }

    fn shard_for(&self, key: &ObjectKey) -> Option<ShardId> {
        shard_for_key(&self.snap_rx.borrow().do_shards, key)
    }

    fn propose<'a>(
        &'a self,
        shard: ShardId,
        cmd: ShardCmd,
    ) -> BoxFuture<'a, Result<ShardOutcome, DoRouteError>> {
        let notify_key = match &cmd {
            ShardCmd::CommitStep(sc) => Some(sc.key.clone()),
            ShardCmd::EnqueueMsg { key, .. } => Some(key.clone()),
            ShardCmd::DeliverEffect { key, .. } => Some(key.clone()),
            _ => None,
        };
        Box::pin(async move {
            let (tx, rx) = oneshot::channel();
            if self
                .req_tx
                .send(DoDaemonReq::Propose {
                    shard,
                    cmd,
                    reply: tx,
                })
                .await
                .is_err()
            {
                return Err(DoRouteError::Unavailable("daemon shutting down".into()));
            }
            match tokio::time::timeout(Duration::from_secs(5), rx).await {
                Ok(Ok(DoShardProposalResult::Applied(out))) => {
                    if let Some(k) = notify_key {
                        notify_wakeup(&self.wakeups, &k);
                    }
                    Ok(out)
                }
                Ok(Ok(DoShardProposalResult::NotLeader { leader_id })) => {
                    Err(DoRouteError::NotLeader {
                        shard,
                        leader_hint: leader_id,
                    })
                }
                Ok(Ok(DoShardProposalResult::Error(e))) => Err(DoRouteError::Unavailable(e)),
                _ => Err(DoRouteError::Unavailable(format!(
                    "timed out proposing to do shard {}",
                    shard.0
                ))),
            }
        })
    }

    fn read_state<'a>(
        &'a self,
        shard: ShardId,
        key: &'a ObjectKey,
        lsn: Option<Lsn>,
    ) -> BoxFuture<'a, io::Result<(Lsn, Vec<u8>)>> {
        Box::pin(async move {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
            let mut path = format!(
                "/v1/do/{}/{}/{}/state",
                key.worker.0,
                key.class,
                percent_encode_segment(&key.id)
            );
            if let Some(l) = lsn {
                path.push_str(&format!("?lsn={l}"));
            }
            loop {
                // Fast path: if this node hosts `shard`:
                // - For latest reads (`lsn == None`), require linearizable `ReadIndex` on the shard leader
                //   so we NEVER serve stale follower/deposed-leader state!
                // - For historical `AT LSN` reads (`lsn == Some(k)`), any replica with `>= k` is exact.
                let is_local_leader = self.shards.lock().await.is_shard_leader(shard);
                if lsn.is_none() && is_local_leader {
                    let (tx, rx) = oneshot::channel();
                    if self
                        .req_tx
                        .send(DoDaemonReq::ReadIndex { shard, reply: tx })
                        .await
                        .is_ok()
                        && matches!(
                            tokio::time::timeout(Duration::from_millis(900), rx).await,
                            Ok(Ok(Ok(_)))
                        )
                    {
                        let res = self.shards.lock().await.read_state(shard, key, None).await;
                        if res.is_ok() {
                            return res;
                        }
                    }
                } else if lsn.is_some() && self.shards.lock().await.has_shard(shard) {
                    let res = self.shards.lock().await.read_state(shard, key, lsn).await;
                    if res.is_ok() {
                        return res;
                    }
                }
                // Fallback (stateless worker `n4` or shard follower): fetch linearizable state from shard leader!
                let hint = self.shards.lock().await.shard_leader(shard);
                let mut last_peer_err = String::new();
                for peer in self.shard_peer_candidates(shard, hint) {
                    if let Some(client) = self.peer_client(peer) {
                        match tokio::time::timeout(
                            Duration::from_millis(1200),
                            client.get::<DoStateResponse>(&path),
                        )
                        .await
                        {
                            Ok(Ok(resp)) => {
                                if let Ok(bytes) = base64::engine::general_purpose::STANDARD
                                    .decode(&resp.state_b64)
                                {
                                    return Ok((resp.lsn, bytes));
                                }
                            }
                            Ok(Err(e)) => last_peer_err = format!("peer {peer:?}: {e}"),
                            Err(_) => last_peer_err = format!("peer {peer:?}: timeout"),
                        }
                    }
                }
                if tokio::time::Instant::now() >= deadline {
                    return Err(io::Error::new(
                        io::ErrorKind::NotFound,
                        format!("unable to read linearizable state for {key} ({last_peer_err})"),
                    ));
                }
                tokio::time::sleep(Duration::from_millis(60)).await;
            }
        })
    }

    fn fetch_s3_lsn<'a>(
        &'a self,
        shard: ShardId,
        key: &'a ObjectKey,
    ) -> BoxFuture<'a, io::Result<Option<Lsn>>> {
        Box::pin(async move { self.shards.lock().await.fetch_s3_lsn(shard, key).await })
    }

    fn flush_object<'a>(
        &'a self,
        shard: ShardId,
        key: &'a ObjectKey,
    ) -> BoxFuture<'a, io::Result<Lsn>> {
        Box::pin(async move {
            self.shards
                .lock()
                .await
                .flush_object_to_s3(shard, key)
                .await
        })
    }

    fn evict_local_timeline<'a>(
        &'a self,
        shard: ShardId,
        key: &'a ObjectKey,
    ) -> BoxFuture<'a, bool> {
        Box::pin(async move { self.shards.lock().await.evict_local_timeline(shard, key) })
    }

    fn enqueue_remote<'a>(
        &'a self,
        target_shard: ShardId,
        target_key: ObjectKey,
        dedup: (ObjectKey, u64),
        payload: BlobRef,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            let path = format!("/v1/do/shards/{}/enqueue", target_shard.0);
            let req = match payload {
                BlobRef::Inline(bytes) => DoEnqueueRequest {
                    key: target_key,
                    dedup: Some(dedup),
                    payload_b64: Some(base64::engine::general_purpose::STANDARD.encode(&bytes)),
                    payload_cas: None,
                    payload_len: Some(bytes.len() as u64),
                },
                BlobRef::Cas { digest, len } => DoEnqueueRequest {
                    key: target_key,
                    dedup: Some(dedup),
                    payload_b64: None,
                    payload_cas: Some(digest),
                    payload_len: Some(len),
                },
            };
            let hint = self.shards.lock().await.shard_leader(target_shard);
            for peer in self.shard_peer_candidates(target_shard, hint) {
                if let Some(client) = self.peer_client(peer)
                    && let Ok(Ok(_)) = tokio::time::timeout(
                        Duration::from_millis(1500),
                        client.post::<DoEnqueueRequest, serde_json::Value>(&path, &req),
                    )
                    .await
                {
                    return Ok(());
                }
            }
            Err(format!(
                "no reachable leader for target shard {}",
                target_shard.0
            ))
        })
    }

    fn cas_get<'a>(&'a self, digest: &'a CasDigest) -> BoxFuture<'a, io::Result<Vec<u8>>> {
        Box::pin(async move { self.cas.get(digest).await })
    }

    fn cas_put<'a>(&'a self, bytes: Vec<u8>) -> BoxFuture<'a, io::Result<CasDigest>> {
        Box::pin(async move { self.cas.put(&bytes).await })
    }

    fn exec_http_fetch<'a>(
        &'a self,
        method: String,
        url: String,
        headers: BTreeMap<String, String>,
        body: Vec<u8>,
    ) -> BoxFuture<'a, EffectOutput> {
        Box::pin(async move {
            let Ok(m) = Method::from_bytes(method.as_bytes()) else {
                return EffectOutput::HttpErr(format!("invalid method: {method}"));
            };
            let mut builder = Request::builder().method(m).uri(&url);
            for (k, v) in &headers {
                if let (Ok(hn), Ok(hv)) = (
                    HeaderName::from_bytes(k.as_bytes()),
                    HeaderValue::from_str(v),
                ) {
                    builder = builder.header(hn, hv);
                }
            }
            let Ok(req) = builder.body(Full::new(Bytes::from(body))) else {
                return EffectOutput::HttpErr(format!("invalid request url: {url}"));
            };
            match tokio::time::timeout(Duration::from_secs(4), self.http_client.request(req)).await
            {
                Ok(Ok(resp)) => {
                    let status = resp.status().as_u16();
                    let mut resp_headers = BTreeMap::new();
                    for (k, v) in resp.headers() {
                        if let Ok(s) = v.to_str() {
                            resp_headers.insert(k.as_str().to_string(), s.to_string());
                        }
                    }
                    let body = match resp.into_body().collect().await {
                        Ok(c) => c.to_bytes().to_vec(),
                        Err(e) => return EffectOutput::HttpErr(e.to_string()),
                    };
                    EffectOutput::Http {
                        status,
                        headers: resp_headers,
                        body,
                    }
                }
                Ok(Err(e)) => EffectOutput::HttpErr(e.to_string()),
                Err(_) => EffectOutput::HttpErr("http fetch timed out".into()),
            }
        })
    }

    fn exec_query_db<'a>(&'a self, db: String, sql: String) -> BoxFuture<'a, EffectOutput> {
        Box::pin(async move {
            let db_name = DbName(db);
            let branch = BranchName::main();
            match self.neon_compute.execute_sql(&db_name, &branch, &sql).await {
                Ok(res) => EffectOutput::DbRows {
                    columns: res.columns,
                    rows: res.rows,
                },
                Err(e) => EffectOutput::DbErr(e),
            }
        })
    }
}

/// High-level cluster-aware DO/Worker gateway shared by Edge Ingress and the Control API.
///
/// Provides 0-hop local execution when this node is the shard leader, and transparent 1-hop
/// forwarding over the peer HTTP mesh from any edge or stateless worker node!
pub struct DoGateway {
    pub runtime: Arc<DoRuntime>,
    pub bridge: Arc<DaemonDoBridge>,
    pub shards: SharedDoShardManager,
    pub cas: Arc<CasStore>,
    pub snap_rx: watch::Receiver<Arc<DoClusterSnapshot>>,
    pub wakeups: DoWakeupMap,
    req_tx: mpsc::Sender<DoDaemonReq>,
}

impl DoGateway {
    pub fn new(
        shards: SharedDoShardManager,
        snap_rx: watch::Receiver<Arc<DoClusterSnapshot>>,
        req_tx: mpsc::Sender<DoDaemonReq>,
        neon_compute: Arc<NeonCompute>,
        cas: Arc<CasStore>,
    ) -> io::Result<Arc<Self>> {
        let wasm = Arc::new(WasmActorEngine::new().map_err(io::Error::other)?);
        let wakeups: DoWakeupMap = Arc::new(std::sync::Mutex::new(BTreeMap::new()));
        let bridge = Arc::new(DaemonDoBridge::new(
            shards.clone(),
            snap_rx.clone(),
            req_tx.clone(),
            neon_compute,
            cas.clone(),
            wakeups.clone(),
        ));
        let runtime = Arc::new(DoRuntime::new(wasm, bridge.clone()));
        Ok(Arc::new(Self {
            runtime,
            bridge,
            shards,
            cas,
            snap_rx,
            wakeups,
            req_tx,
        }))
    }

    pub fn wakeup_notify(&self, key: &ObjectKey) -> Arc<tokio::sync::Notify> {
        let mut guard = self.wakeups.lock().unwrap();
        guard
            .entry(key.clone())
            .or_insert_with(|| Arc::new(tokio::sync::Notify::new()))
            .clone()
    }

    pub fn notify_object(&self, key: &ObjectKey) {
        notify_wakeup(&self.wakeups, key);
    }

    /// Ensure the cluster's 8 Multi-Raft DO storage shards are bootstrapped (auto-initializes
    /// lazily on first Temporal RPC even when no user Wasm workers have been deployed).
    pub async fn ensure_shards_ready(&self) -> Result<(), String> {
        if !self.snap_rx.borrow().do_shards.is_empty() {
            return Ok(());
        }
        let (tx, rx) = oneshot::channel();
        self.req_tx
            .send(DoDaemonReq::EnsureDoShards { reply: tx })
            .await
            .map_err(|_| "daemon shutting down".to_string())?;
        match tokio::time::timeout(Duration::from_secs(5), rx).await {
            Ok(Ok(Ok(()))) => {}
            Ok(Ok(Err(e))) => return Err(e),
            _ => return Err("timed out bootstrapping DO shards".into()),
        }
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while self.snap_rx.borrow().do_shards.is_empty() {
            if tokio::time::Instant::now() >= deadline {
                return Err("DO shards did not materialize in snapshot".into());
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
        // Wait briefly for initial shard Raft elections to settle on newly created shards.
        while tokio::time::Instant::now() < deadline {
            let statuses = self.shards.lock().await.shard_statuses();
            if !statuses.is_empty() && statuses.iter().all(|s| s.leader.is_some()) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Ok(())
    }

    /// Pre-compile all deployed worker Wasm modules from CAS in the background so failover has 0ms compile lag.
    pub fn prewarm_workers(&self) {
        let digests: Vec<CasDigest> = self
            .snap_rx
            .borrow()
            .workers
            .values()
            .map(|(_, s)| s.wasm_digest.clone())
            .collect();
        if digests.is_empty() {
            return;
        }
        let wasm = self.runtime.wasm_engine().clone();
        let cas = self.cas.clone();
        tokio::spawn(async move {
            for digest in digests {
                if wasm.get_cached(&digest).is_some() {
                    continue;
                }
                if let Ok(bytes) = cas.get(&digest).await {
                    let wasm_c = wasm.clone();
                    let _ = tokio::task::spawn_blocking(move || {
                        let _ = wasm_c.get_or_compile(&digest, &bytes);
                    })
                    .await;
                }
            }
        });
    }

    pub async fn invoke_stateless(
        &self,
        worker: &WorkerName,
        req: SdkHttpRequest,
    ) -> Result<SdkHttpResponse, DoExecError> {
        self.runtime.handle_stateless_worker(worker, req).await
    }

    /// Execute `Actor::view(&state, req)` locally on THIS node (including stateless worker `n4`!).
    /// If `lsn` is `None` and `linearizable` is true, obtains a fresh linearizable LSN via shard leader.
    pub async fn invoke_view(
        &self,
        key: &ObjectKey,
        req: SdkHttpRequest,
        lsn: Option<Lsn>,
    ) -> Result<(Lsn, Option<SdkHttpResponse>), DoExecError> {
        self.runtime.handle_view(key, req, lsn).await
    }

    /// Execute `update(state, Msg::Http(req))` on the DO's shard leader (0-hop if local, 1-hop forward if remote).
    pub async fn invoke_http(
        &self,
        key: &ObjectKey,
        req: SdkHttpRequest,
        timeout: Duration,
        allow_forward: bool,
    ) -> Result<(Lsn, SdkHttpResponse), DoExecError> {
        let Some(shard) = self.bridge.shard_for(key) else {
            return Err(DoExecError::Unavailable("no DO shards initialized".into()));
        };

        // Try locally first if we host the shard and are (or might be) leader.
        let try_local = self.shards.lock().await.is_shard_leader(shard);
        if try_local || !allow_forward {
            match self
                .runtime
                .handle_http_update(key, req.clone(), timeout)
                .await
            {
                Ok(res) => return Ok(res),
                Err(DoExecError::NotLeader { .. }) if allow_forward => {}
                Err(e) => return Err(e),
            }
        }

        // Transparent 1-hop forward to the shard leader (with bounded retry across brief elections).
        let path = format!(
            "/v1/do/{}/{}/{}/http?local_only=1",
            key.worker.0,
            key.class,
            percent_encode_segment(&key.id)
        );
        let body = DoHttpCallRequest {
            request: req,
            timeout_ms: Some(timeout.as_millis() as u64),
        };
        let retry_deadline = tokio::time::Instant::now() + timeout.min(Duration::from_secs(4));
        let mut last_err =
            DoExecError::Unavailable(format!("no reachable leader for do shard {}", shard.0));
        loop {
            let hint = self.shards.lock().await.shard_leader(shard);
            for peer in self.bridge.shard_peer_candidates(shard, hint) {
                let remaining =
                    retry_deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() {
                    break;
                }
                if let Some(client) = self.bridge.peer_client(peer) {
                    let res = tokio::time::timeout(
                        remaining,
                        client.post::<DoHttpCallRequest, DoHttpCallResponse>(&path, &body),
                    )
                    .await;
                    match res {
                        Ok(Ok(resp)) => return Ok((resp.lsn, resp.response)),
                        Ok(Err(e)) => {
                            let s = e.to_string();
                            if s.contains("HTTP 422:") {
                                return Err(DoExecError::Wasm(
                                    crate::do_runtime::WasmExecError::Trap(s),
                                ));
                            }
                            if s.contains("HTTP 404:") {
                                return Err(DoExecError::NotFound(s));
                            }
                            if s.contains("HTTP 409:") {
                                return Err(DoExecError::Conflict(s));
                            }
                            last_err = DoExecError::Unavailable(format!("peer {peer:?}: {s}"));
                        }
                        Err(_) => {
                            last_err = DoExecError::Unavailable(format!(
                                "peer {peer:?} DO forward timed out on shard {}",
                                shard.0
                            ));
                        }
                    }
                }
            }
            if tokio::time::Instant::now() >= retry_deadline {
                break;
            }
            tokio::time::sleep(Duration::from_millis(80)).await;
        }
        Err(last_err)
    }

    /// Force-evict a DO to S3 on its shard leader (0-hop if local, 1-hop forward if remote).
    pub async fn evict(&self, key: &ObjectKey, allow_forward: bool) -> Result<bool, DoExecError> {
        let Some(shard) = self.bridge.shard_for(key) else {
            return Err(DoExecError::Unavailable("no DO shards initialized".into()));
        };
        if self.shards.lock().await.is_shard_leader(shard) || !allow_forward {
            return self.runtime.hibernate_and_evict(key).await;
        }
        let hint = self.shards.lock().await.shard_leader(shard);
        let path = format!(
            "/v1/do/{}/{}/{}/evict?local_only=1",
            key.worker.0,
            key.class,
            percent_encode_segment(&key.id)
        );
        for peer in self.bridge.shard_peer_candidates(shard, hint) {
            if let Some(client) = self.bridge.peer_client(peer)
                && let Ok(Ok(resp)) = tokio::time::timeout(
                    Duration::from_secs(4),
                    client
                        .post::<serde_json::Value, DoEvictResponse>(&path, &serde_json::json!({})),
                )
                .await
            {
                return Ok(resp.evicted);
            }
        }
        Err(DoExecError::Unavailable(format!(
            "no reachable leader to evict {key}"
        )))
    }

    /// Clone a DO's exact serialized `State` at `lsn` into `dst_id` (works across shards!).
    pub async fn fork(
        &self,
        src: &ObjectKey,
        dst_id: String,
        lsn: Option<Lsn>,
    ) -> Result<DoForkResponse, DoExecError> {
        let src_shard = self
            .bridge
            .shard_for(src)
            .ok_or_else(|| DoExecError::Unavailable("no DO shards initialized".into()))?;
        let (src_lsn, state_bytes) = self
            .bridge
            .read_state(src_shard, src, lsn)
            .await
            .map_err(|e| DoExecError::Unavailable(e.to_string()))?;

        let dst = ObjectKey::new(src.worker.0.clone(), src.class.clone(), dst_id);
        let dst_shard = self
            .bridge
            .shard_for(&dst)
            .ok_or_else(|| DoExecError::Unavailable("no DO shards initialized".into()))?;
        let now_ms = DoRuntime::now_ms();

        // If `dst_shard` is led locally, write directly; else forward via `/v1/do/shards/{shard}/step`!
        let records = diff_state_pages(b"", &state_bytes);
        if self.shards.lock().await.is_shard_leader(dst_shard) {
            let claimed = self
                .bridge
                .propose(
                    dst_shard,
                    ShardCmd::Claim {
                        key: dst.clone(),
                        node: self.bridge.node_id(),
                        ttl_ms: 10_000,
                        now_ms,
                        restored_lsn: None,
                    },
                )
                .await
                .map_err(|e| DoExecError::Unavailable(format!("{e:?}")))?;
            let (tok, exp_lsn) = match claimed {
                ShardOutcome::Claimed {
                    fence_token,
                    committed_lsn,
                    ..
                } => (fence_token, committed_lsn),
                other => {
                    return Err(DoExecError::Conflict(format!(
                        "fork target claim failed: {other:?}"
                    )));
                }
            };
            let dst_lsn = if records.is_empty() {
                exp_lsn
            } else {
                match self
                    .bridge
                    .propose(
                        dst_shard,
                        ShardCmd::CommitStep(StepCommit {
                            key: dst.clone(),
                            fence_token: tok,
                            expected_lsn: exp_lsn,
                            pop_inbox_seq: None,
                            fired_alarm: None,
                            records,
                            new_effects: Vec::new(),
                            set_alarms: Vec::new(),
                            cancel_alarms: Vec::new(),
                            now_ms,
                        }),
                    )
                    .await
                    .map_err(|e| DoExecError::Unavailable(format!("{e:?}")))?
                {
                    ShardOutcome::StepCommitted { lsn, .. } => lsn,
                    other => {
                        return Err(DoExecError::Conflict(format!(
                            "fork commit failed: {other:?}"
                        )));
                    }
                }
            };
            return Ok(DoForkResponse {
                src: src.clone(),
                dst,
                src_lsn,
                dst_lsn,
            });
        }

        // Forward fork onto `dst_shard`'s leader!
        let hint = self.shards.lock().await.shard_leader(dst_shard);
        let path = format!(
            "/v1/do/{}/{}/{}/fork",
            src.worker.0,
            src.class,
            percent_encode_segment(&src.id)
        );
        let body = crate::api::DoForkRequest {
            dst_id: dst.id.clone(),
            lsn: Some(src_lsn),
        };
        for peer in self.bridge.shard_peer_candidates(dst_shard, hint) {
            if let Some(client) = self.bridge.peer_client(peer)
                && let Ok(Ok(resp)) = tokio::time::timeout(
                    Duration::from_secs(4),
                    client.post::<crate::api::DoForkRequest, DoForkResponse>(&path, &body),
                )
                .await
            {
                return Ok(resp);
            }
        }
        Err(DoExecError::Unavailable(format!(
            "no reachable leader for fork target shard {}",
            dst_shard.0
        )))
    }
}
