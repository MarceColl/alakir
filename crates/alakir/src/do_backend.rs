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
    BlobRef, BranchName, CasDigest, DbName, DoShardSpec, NodeId, SecretName, ShardId, WorkerName,
    WorkerSpec,
};
use alakir_sdk::{EffectOutput, HttpRequest as SdkHttpRequest, HttpResponse as SdkHttpResponse};
use base64::Engine as _;
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::header::{HeaderName, HeaderValue};
use hyper::{Method, Request};
use hyper_rustls::{HttpsConnector, HttpsConnectorBuilder};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use tokio::sync::{mpsc, oneshot, watch};

use crate::api::{
    ApiClient, DoCallRequest, DoCallResponse, DoEnqueueRequest, DoEvictResponse, DoForkResponse,
    DoHttpCallRequest, DoHttpCallResponse, DoStateResponse,
};
use crate::cas::CasStore;
use crate::crypto::SecretKey;
use crate::do_runtime::{
    DEFAULT_DO_REPLY_TIMEOUT_MS, DoClusterBridge, DoExecError, DoRouteError, DoRuntime,
    WasmActorEngine, core_to_sdk_key,
};
use crate::do_shard::{DoShardProposalResult, SharedDoShardManager, diff_state_pages};
use crate::neon_compute::NeonCompute;
use crate::pg_archive::system_tls_client_config;
use crate::runtime::BoxFuture;

/// Lock-free snapshot of `ClusterState` fields needed by `DoRuntime` & `DoGateway`.
#[derive(Debug, Clone)]
pub struct DoClusterSnapshot {
    pub node_id: NodeId,
    pub api_token: Option<String>,
    pub api_addrs: BTreeMap<NodeId, String>,
    pub workers: BTreeMap<WorkerName, (u64, WorkerSpec)>,
    pub worker_envs: BTreeMap<WorkerName, BTreeMap<String, String>>,
    pub do_shards: BTreeMap<ShardId, DoShardSpec>,
}

impl DoClusterSnapshot {
    pub fn from_state(
        node_id: NodeId,
        api_token: Option<String>,
        state: &ClusterState,
        secret_key: &SecretKey,
    ) -> Self {
        let mut api_addrs = BTreeMap::new();
        for node in state.nodes.values() {
            if let Some(addr) = node.labels.get("_api_addr") {
                api_addrs.insert(node.id, addr.clone());
            }
        }
        let mut workers = BTreeMap::new();
        let mut worker_envs = BTreeMap::new();
        for (k, w) in &state.workers {
            workers.insert(k.clone(), (w.generation, w.spec.clone()));
            let mut env = w.spec.env.clone();
            let caps = w.spec.capabilities.as_ref();
            // Inject auto-bound `DATABASE_URL` / `<DB>_DATABASE_URL` secrets if allowed & present.
            for (idx, db) in w.spec.databases.iter().enumerate() {
                if caps.is_some_and(|c| !c.allows_database(db)) {
                    continue;
                }
                let sec_name = SecretName(format!("pg-{}-url", db.0));
                if let Some(entry) = state.secrets.get(&sec_name) {
                    let aad = format!("secret:{}", sec_name.0);
                    if let Ok(plain) = secret_key.decrypt(aad.as_bytes(), &entry.ciphertext)
                        && let Ok(val) = String::from_utf8(plain)
                    {
                        if idx == 0 {
                            env.entry("DATABASE_URL".into())
                                .or_insert_with(|| val.clone());
                        }
                        let key_name = format!(
                            "{}_DATABASE_URL",
                            db.0.to_ascii_uppercase().replace('-', "_")
                        );
                        env.entry(key_name).or_insert(val);
                    }
                }
            }
            for (env_var, sec_name) in &w.spec.secret_env {
                if caps.is_some_and(|c| !c.allows_secret(sec_name)) {
                    continue;
                }
                if let Some(entry) = state.secrets.get(sec_name) {
                    let aad = format!("secret:{}", sec_name.0);
                    if let Ok(plain) = secret_key.decrypt(aad.as_bytes(), &entry.ciphertext)
                        && let Ok(val) = String::from_utf8(plain)
                    {
                        env.insert(env_var.clone(), val);
                    }
                }
            }
            worker_envs.insert(k.clone(), env);
        }
        Self {
            node_id,
            api_token,
            api_addrs,
            workers,
            worker_envs,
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
    ProposeControl {
        cmd: alakir_core::state::Command,
        reply: oneshot::Sender<crate::http::HttpResponse>,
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
    percent_decode_impl(s, false)
}

/// Decode a single `application/x-www-form-urlencoded` query component
/// (`+` -> space, `%XX` -> raw UTF-8 byte).
pub fn percent_decode_query_component(s: &str) -> String {
    percent_decode_impl(s, true)
}

/// Parse an HTTP query string (`a=1&b=%E9%A3%B2%E3%82%80`) into decoded key/value pairs.
pub fn parse_query_string(query_str: &str) -> std::collections::BTreeMap<String, String> {
    let mut query = std::collections::BTreeMap::new();
    for pair in query_str.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        if !k.is_empty() {
            query.insert(
                percent_decode_query_component(k),
                percent_decode_query_component(v),
            );
        }
    }
    query
}

fn percent_decode_impl(s: &str, plus_as_space: bool) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if plus_as_space && bytes[i] == b'+' {
            out.push(b' ');
            i += 1;
            continue;
        }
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

enum OutboundHttpClient {
    Https(Client<HttpsConnector<HttpConnector>, Full<Bytes>>),
    HttpOnly(Client<HttpConnector, Full<Bytes>>),
}

impl OutboundHttpClient {
    fn build() -> Self {
        let mut http = HttpConnector::new();
        http.enforce_http(false);
        if let Ok(tls_cfg) = system_tls_client_config() {
            let https = HttpsConnectorBuilder::new()
                .with_tls_config((*tls_cfg).clone())
                .https_or_http()
                .enable_http1()
                .enable_http2()
                .wrap_connector(http);
            return Self::Https(Client::builder(TokioExecutor::new()).build(https));
        }
        Self::HttpOnly(Client::builder(TokioExecutor::new()).build(http))
    }

    async fn request(
        &self,
        req: Request<Full<Bytes>>,
    ) -> Result<hyper::Response<hyper::body::Incoming>, hyper_util::client::legacy::Error> {
        match self {
            Self::Https(c) => c.request(req).await,
            Self::HttpOnly(c) => c.request(req).await,
        }
    }
}

pub struct DaemonDoBridge {
    shards: SharedDoShardManager,
    snap_rx: watch::Receiver<Arc<DoClusterSnapshot>>,
    req_tx: mpsc::Sender<DoDaemonReq>,
    neon_compute: Arc<NeonCompute>,
    cas: Arc<CasStore>,
    http_client: OutboundHttpClient,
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
        Self {
            shards,
            snap_rx,
            req_tx,
            neon_compute,
            cas,
            http_client: OutboundHttpClient::build(),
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

    fn resolve_worker_env(&self, name: &WorkerName) -> BTreeMap<String, String> {
        self.snap_rx
            .borrow()
            .worker_envs
            .get(name)
            .cloned()
            .unwrap_or_default()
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
                "/v1/do/{}/{}/{}/state?local_only=1",
                key.worker.0,
                key.class,
                percent_encode_segment(&key.id)
            );
            if let Some(l) = lsn {
                path.push_str(&format!("&lsn={l}"));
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
                        let res = crate::do_shard::DoShardManager::read_state(
                            &self.shards,
                            shard,
                            key,
                            None,
                        )
                        .await;
                        if res.is_ok() {
                            return res;
                        }
                    }
                } else if lsn.is_some() && self.shards.lock().await.has_shard(shard) {
                    let res =
                        crate::do_shard::DoShardManager::read_state(&self.shards, shard, key, lsn)
                            .await;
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
        Box::pin(async move {
            crate::do_shard::DoShardManager::fetch_s3_lsn(&self.shards, shard, key).await
        })
    }

    fn flush_object<'a>(
        &'a self,
        shard: ShardId,
        key: &'a ObjectKey,
    ) -> BoxFuture<'a, io::Result<Lsn>> {
        Box::pin(async move {
            crate::do_shard::DoShardManager::flush_object_to_s3(&self.shards, shard, key).await
        })
    }

    fn evict_local_timeline<'a>(
        &'a self,
        shard: ShardId,
        key: &'a ObjectKey,
    ) -> BoxFuture<'a, bool> {
        Box::pin(async move { self.shards.lock().await.evict_local_timeline(shard, key) })
    }

    fn delete_object_timeline<'a>(
        &'a self,
        shard: ShardId,
        key: &'a ObjectKey,
    ) -> BoxFuture<'a, io::Result<()>> {
        Box::pin(async move {
            crate::do_shard::DoShardManager::delete_object_timeline(&self.shards, shard, key).await
        })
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

    fn call_do_remote<'a>(
        &'a self,
        target_shard: ShardId,
        target: ObjectKey,
        from: Option<ObjectKey>,
        payload: Vec<u8>,
        timeout: Duration,
    ) -> BoxFuture<'a, Result<Vec<u8>, String>> {
        Box::pin(async move {
            let path = format!(
                "/v1/do/{}/{}/{}/call?local_only=1",
                target.worker.0,
                target.class,
                percent_encode_segment(&target.id)
            );
            let body = DoCallRequest {
                from,
                payload_b64: base64::engine::general_purpose::STANDARD.encode(&payload),
                timeout_ms: Some(timeout.as_millis() as u64),
            };
            let deadline = tokio::time::Instant::now() + timeout;
            let mut last_err = format!("no reachable leader for target shard {}", target_shard.0);
            let hint = self.shards.lock().await.shard_leader(target_shard);
            let members: Vec<NodeId> = {
                let snap = self.snap_rx.borrow().clone();
                let my_id = snap.node_id;
                let mut out = Vec::new();
                if let Some(h) = hint
                    && h != my_id
                {
                    out.push(h);
                }
                if let Some(spec) = snap.do_shards.get(&target_shard) {
                    for &m in &spec.members {
                        if m != my_id && !out.contains(&m) {
                            out.push(m);
                        }
                    }
                }
                if out.is_empty() {
                    self.shard_peer_candidates(target_shard, hint)
                } else {
                    out
                }
            };
            for peer in members {
                let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
                if rem.is_zero() {
                    break;
                }
                if let Some(client) = self.peer_client(peer) {
                    match tokio::time::timeout(
                        rem.min(Duration::from_secs(3)),
                        client.post::<DoCallRequest, DoCallResponse>(&path, &body),
                    )
                    .await
                    {
                        Ok(Ok(resp)) => {
                            return base64::engine::general_purpose::STANDARD
                                .decode(&resp.payload_b64)
                                .map_err(|e| format!("invalid reply payload_b64: {e}"));
                        }
                        Ok(Err(e)) => last_err = format!("peer {peer:?}: {e}"),
                        Err(_) => last_err = format!("peer {peer:?}: call_do timed out"),
                    }
                }
            }
            Err(last_err)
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
        timeout_ms: Option<u64>,
    ) -> BoxFuture<'a, EffectOutput> {
        Box::pin(async move {
            let Ok(m) = Method::from_bytes(method.as_bytes()) else {
                return EffectOutput::HttpErr(format!("invalid method: {method}"));
            };
            let (resolved_url, orig_host, internal_bearer): (
                String,
                Option<String>,
                Option<String>,
            ) = if let Some(rest) = url.strip_prefix("http://alakir.internal") {
                let snap = self.snap_rx.borrow().clone();
                let Some(local_addr) = snap.api_addrs.get(&snap.node_id).cloned() else {
                    return EffectOutput::HttpErr("local node API address unavailable".into());
                };
                (
                    format!("http://{local_addr}{rest}"),
                    None,
                    snap.api_token.clone(),
                )
            } else {
                let (u, h) = rewrite_alakir_service_url(&url);
                (u, h, None)
            };
            let mut builder = Request::builder().method(m).uri(&resolved_url);
            let mut has_host = false;
            let mut has_auth = false;
            for (k, v) in &headers {
                if k.eq_ignore_ascii_case("host") {
                    has_host = true;
                }
                if k.eq_ignore_ascii_case("authorization") {
                    has_auth = true;
                }
                if let (Ok(hn), Ok(hv)) = (
                    HeaderName::from_bytes(k.as_bytes()),
                    HeaderValue::from_str(v),
                ) {
                    builder = builder.header(hn, hv);
                }
            }
            if !has_auth
                && let Some(tok) = internal_bearer
                && let Ok(hv) = HeaderValue::from_str(&format!("Bearer {tok}"))
            {
                builder = builder.header("authorization", hv);
            }
            if !has_host
                && let Some(h) = orig_host
                && let Ok(hv) = HeaderValue::from_str(&h)
            {
                builder = builder.header("host", hv);
            }
            let Ok(req) = builder.body(Full::new(Bytes::from(body))) else {
                return EffectOutput::HttpErr(format!("invalid request url: {url}"));
            };
            let timeout = Duration::from_millis(timeout_ms.unwrap_or(15_000).clamp(50, 300_000));
            match tokio::time::timeout(timeout, self.http_client.request(req)).await {
                Ok(Ok(resp)) => {
                    let status = resp.status().as_u16();
                    let mut resp_headers = BTreeMap::new();
                    for (k, v) in resp.headers() {
                        if let Ok(s) = v.to_str() {
                            resp_headers.insert(k.as_str().to_string(), s.to_string());
                        }
                    }
                    let body = match tokio::time::timeout(timeout, resp.into_body().collect()).await
                    {
                        Ok(Ok(c)) => c.to_bytes().to_vec(),
                        Ok(Err(e)) => return EffectOutput::HttpErr(e.to_string()),
                        Err(_) => return EffectOutput::HttpErr("http fetch body timed out".into()),
                    };
                    EffectOutput::Http {
                        status,
                        headers: resp_headers,
                        body,
                    }
                }
                Ok(Err(e)) => EffectOutput::HttpErr(e.to_string()),
                Err(_) => EffectOutput::HttpErr(format!(
                    "http fetch timed out after {}ms",
                    timeout.as_millis()
                )),
            }
        })
    }

    fn exec_query_db<'a>(
        &'a self,
        db: String,
        branch: Option<String>,
        sql: String,
        params: Vec<alakir_sdk::SqlParam>,
    ) -> BoxFuture<'a, EffectOutput> {
        Box::pin(async move {
            let db_name = DbName(db);
            let branch = branch.map(BranchName).unwrap_or_else(BranchName::main);
            match self
                .neon_compute
                .execute_sql_with_params(&db_name, &branch, &sql, &params)
                .await
            {
                Ok(res) => EffectOutput::DbRows {
                    columns: res.columns,
                    rows: res.rows,
                },
                Err(e) => EffectOutput::DbErr(e),
            }
        })
    }

    fn exec_acquire_lease<'a>(
        &'a self,
        name: String,
        holder: String,
        ttl_ms: u64,
    ) -> BoxFuture<'a, EffectOutput> {
        Box::pin(async move {
            let now_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis() as u64)
                .unwrap_or(0);
            let (tx, rx) = oneshot::channel();
            if self
                .req_tx
                .send(DoDaemonReq::ProposeControl {
                    cmd: alakir_core::state::Command::AcquireLease {
                        name: name.clone(),
                        holder: holder.clone(),
                        ttl_ms,
                        now_ms,
                    },
                    reply: tx,
                })
                .await
                .is_err()
            {
                return EffectOutput::LeaseErr("daemon shutting down".into());
            }
            let mut last_err = match tokio::time::timeout(Duration::from_secs(5), rx).await {
                Ok(Ok(resp)) if resp.status == 200 => {
                    return match serde_json::from_slice::<alakir_core::types::Lease>(&resp.body) {
                        Ok(l) => EffectOutput::LeaseOk {
                            name: l.name,
                            holder: l.holder,
                            fence_token: l.fence_token,
                            expires_at_ms: l.expires_at_ms,
                        },
                        Err(e) => EffectOutput::LeaseErr(format!("decode lease: {e}")),
                    };
                }
                Ok(Ok(resp)) if resp.status == 409 => return EffectOutput::LeaseConflict,
                Ok(Ok(resp)) => format!(
                    "lease acquire HTTP {}: {}",
                    resp.status,
                    String::from_utf8_lossy(&resp.body)
                ),
                _ => "lease acquire timed out".into(),
            };
            // If this DO shard leader is a Core Raft follower, forward to a peer API.
            let snap = self.snap_rx.borrow().clone();
            let req = crate::api::LeaseAcquireRequest {
                name,
                holder,
                ttl_ms,
            };
            for (&nid, addr) in &snap.api_addrs {
                if nid == snap.node_id || addr.is_empty() {
                    continue;
                }
                match crate::api::ApiClient::new(addr)
                    .with_token(snap.api_token.clone())
                    .post::<_, alakir_core::types::Lease>("/v1/leases/acquire", &req)
                    .await
                {
                    Ok(l) => {
                        return EffectOutput::LeaseOk {
                            name: l.name,
                            holder: l.holder,
                            fence_token: l.fence_token,
                            expires_at_ms: l.expires_at_ms,
                        };
                    }
                    Err(e) if e.to_string().contains("HTTP 409:") => {
                        return EffectOutput::LeaseConflict;
                    }
                    Err(e) => last_err = e.to_string(),
                }
            }
            EffectOutput::LeaseErr(last_err)
        })
    }

    fn exec_renew_lease<'a>(
        &'a self,
        name: String,
        holder: String,
        fence_token: u64,
        ttl_ms: u64,
    ) -> BoxFuture<'a, EffectOutput> {
        Box::pin(async move {
            let now_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis() as u64)
                .unwrap_or(0);
            let (tx, rx) = oneshot::channel();
            if self
                .req_tx
                .send(DoDaemonReq::ProposeControl {
                    cmd: alakir_core::state::Command::RenewLease {
                        name: name.clone(),
                        holder: holder.clone(),
                        fence_token,
                        ttl_ms,
                        now_ms,
                    },
                    reply: tx,
                })
                .await
                .is_err()
            {
                return EffectOutput::LeaseErr("daemon shutting down".into());
            }
            let mut last_err = match tokio::time::timeout(Duration::from_secs(5), rx).await {
                Ok(Ok(resp)) if resp.status == 200 => {
                    return match serde_json::from_slice::<alakir_core::types::Lease>(&resp.body) {
                        Ok(l) => EffectOutput::LeaseOk {
                            name: l.name,
                            holder: l.holder,
                            fence_token: l.fence_token,
                            expires_at_ms: l.expires_at_ms,
                        },
                        Err(e) => EffectOutput::LeaseErr(format!("decode lease: {e}")),
                    };
                }
                Ok(Ok(resp)) if resp.status == 409 => return EffectOutput::LeaseConflict,
                Ok(Ok(resp)) => format!(
                    "lease renew HTTP {}: {}",
                    resp.status,
                    String::from_utf8_lossy(&resp.body)
                ),
                _ => "lease renew timed out".into(),
            };
            let snap = self.snap_rx.borrow().clone();
            let req = crate::api::LeaseRenewRequest {
                name,
                holder,
                fence_token,
                ttl_ms,
            };
            for (&nid, addr) in &snap.api_addrs {
                if nid == snap.node_id || addr.is_empty() {
                    continue;
                }
                match crate::api::ApiClient::new(addr)
                    .with_token(snap.api_token.clone())
                    .post::<_, alakir_core::types::Lease>("/v1/leases/renew", &req)
                    .await
                {
                    Ok(l) => {
                        return EffectOutput::LeaseOk {
                            name: l.name,
                            holder: l.holder,
                            fence_token: l.fence_token,
                            expires_at_ms: l.expires_at_ms,
                        };
                    }
                    Err(e) if e.to_string().contains("HTTP 409:") => {
                        return EffectOutput::LeaseConflict;
                    }
                    Err(e) => last_err = e.to_string(),
                }
            }
            EffectOutput::LeaseErr(last_err)
        })
    }

    fn exec_release_lease<'a>(
        &'a self,
        name: String,
        holder: String,
        fence_token: u64,
    ) -> BoxFuture<'a, EffectOutput> {
        Box::pin(async move {
            let (tx, rx) = oneshot::channel();
            if self
                .req_tx
                .send(DoDaemonReq::ProposeControl {
                    cmd: alakir_core::state::Command::ReleaseLease {
                        name: name.clone(),
                        holder: holder.clone(),
                        fence_token,
                    },
                    reply: tx,
                })
                .await
                .is_err()
            {
                return EffectOutput::LeaseErr("daemon shutting down".into());
            }
            let mut last_err = match tokio::time::timeout(Duration::from_secs(5), rx).await {
                Ok(Ok(resp)) if resp.status == 200 => return EffectOutput::LeaseReleased,
                Ok(Ok(resp)) if resp.status == 409 => return EffectOutput::LeaseConflict,
                Ok(Ok(resp)) => format!(
                    "lease release HTTP {}: {}",
                    resp.status,
                    String::from_utf8_lossy(&resp.body)
                ),
                _ => "lease release timed out".into(),
            };
            let snap = self.snap_rx.borrow().clone();
            let req = crate::api::LeaseReleaseRequest {
                name,
                holder,
                fence_token,
            };
            for (&nid, addr) in &snap.api_addrs {
                if nid == snap.node_id || addr.is_empty() {
                    continue;
                }
                match crate::api::ApiClient::new(addr)
                    .with_token(snap.api_token.clone())
                    .post::<_, serde_json::Value>("/v1/leases/release", &req)
                    .await
                {
                    Ok(_) => return EffectOutput::LeaseReleased,
                    Err(e) if e.to_string().contains("HTTP 409:") => {
                        return EffectOutput::LeaseConflict;
                    }
                    Err(e) => last_err = e.to_string(),
                }
            }
            EffectOutput::LeaseErr(last_err)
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
    prewarming: Arc<std::sync::Mutex<std::collections::BTreeSet<CasDigest>>>,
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
            prewarming: Arc::new(std::sync::Mutex::new(std::collections::BTreeSet::new())),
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

    /// Pre-compile all deployed worker Wasm modules from CAS in the background (deduplicated
    /// single-flight per digest so rapid Raft replays on reboot never trigger a compile storm).
    pub fn prewarm_workers(&self) {
        let wasm = self.runtime.wasm_engine();
        let digests: Vec<CasDigest> = {
            let mut inflight = self.prewarming.lock().unwrap();
            self.snap_rx
                .borrow()
                .workers
                .values()
                .map(|(_, s)| s.wasm_digest.clone())
                .filter(|d| {
                    d.is_valid() && wasm.get_cached(d).is_none() && inflight.insert(d.clone())
                })
                .collect()
        };
        if digests.is_empty() {
            return;
        }
        let runtime = self.runtime.clone();
        let prewarming = self.prewarming.clone();
        tokio::spawn(async move {
            for digest in digests {
                let _ = runtime.load_worker_module_by_digest(&digest).await;
                prewarming.lock().unwrap().remove(&digest);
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

    pub fn worker_reply_timeout(&self, worker: &WorkerName) -> Duration {
        let ms = self
            .snap_rx
            .borrow()
            .workers
            .get(worker)
            .and_then(|(_, s)| s.reply_timeout_ms)
            .unwrap_or(DEFAULT_DO_REPLY_TIMEOUT_MS)
            .clamp(50, 300_000);
        Duration::from_millis(ms)
    }

    /// Enqueue a fire-and-forget Elixir-style `Msg::Cast` onto a Durable Object or Workflow.
    pub async fn invoke_cast(&self, key: &ObjectKey, payload: Vec<u8>) -> Result<(), DoExecError> {
        if self
            .runtime
            .enqueue_external_cast(key.clone(), payload)
            .await
        {
            Ok(())
        } else {
            Err(DoExecError::Unavailable(format!(
                "failed to enqueue cast to {}/{}/{}",
                key.worker.0, key.class, key.id
            )))
        }
    }

    /// Execute an Elixir-style `Msg::Call` on the DO's shard leader (0-hop if local, 1-hop forward if remote).
    pub async fn invoke_call(
        &self,
        key: &ObjectKey,
        from: Option<ObjectKey>,
        payload: Vec<u8>,
        timeout: Duration,
        allow_forward: bool,
    ) -> Result<(Lsn, Vec<u8>), DoExecError> {
        let Some(shard) = self.bridge.shard_for(key) else {
            return Err(DoExecError::Unavailable("no DO shards initialized".into()));
        };
        let sdk_from = from.as_ref().map(core_to_sdk_key);
        let try_local = self.shards.lock().await.is_shard_leader(shard);
        if try_local || !allow_forward {
            match self
                .runtime
                .handle_call(key, sdk_from.clone(), payload.clone(), timeout)
                .await
            {
                Ok(res) => return Ok(res),
                Err(DoExecError::NotLeader { .. }) if allow_forward => {}
                Err(e) => return Err(e),
            }
        }
        let path = format!(
            "/v1/do/{}/{}/{}/call?local_only=1",
            key.worker.0,
            key.class,
            percent_encode_segment(&key.id)
        );
        let body = DoCallRequest {
            from,
            payload_b64: base64::engine::general_purpose::STANDARD.encode(&payload),
            timeout_ms: Some(timeout.as_millis() as u64),
        };
        let retry_deadline = tokio::time::Instant::now() + timeout.min(Duration::from_secs(4));
        let mut last_err =
            DoExecError::Unavailable(format!("no reachable leader for do shard {}", shard.0));
        loop {
            if self.shards.lock().await.is_shard_leader(shard) {
                match self
                    .runtime
                    .handle_call(key, sdk_from.clone(), payload.clone(), timeout)
                    .await
                {
                    Ok(res) => return Ok(res),
                    Err(DoExecError::NotLeader { .. }) => {}
                    Err(e) => return Err(e),
                }
            }
            let hint = self.shards.lock().await.shard_leader(shard);
            for peer in self.bridge.shard_peer_candidates(shard, hint) {
                let remaining =
                    retry_deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() {
                    break;
                }
                if let Some(client) = self.bridge.peer_client(peer) {
                    match tokio::time::timeout(
                        remaining,
                        client.post::<DoCallRequest, DoCallResponse>(&path, &body),
                    )
                    .await
                    {
                        Ok(Ok(resp)) => {
                            let bytes = base64::engine::general_purpose::STANDARD
                                .decode(&resp.payload_b64)
                                .map_err(|e| DoExecError::Unavailable(e.to_string()))?;
                            return Ok((resp.lsn, bytes));
                        }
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
                                "peer {peer:?} DO call forward timed out on shard {}",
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
            request: req.clone(),
            timeout_ms: Some(timeout.as_millis() as u64),
        };
        let retry_deadline = tokio::time::Instant::now() + timeout.min(Duration::from_secs(4));
        let mut last_err =
            DoExecError::Unavailable(format!("no reachable leader for do shard {}", shard.0));
        loop {
            if self.shards.lock().await.is_shard_leader(shard) {
                match self
                    .runtime
                    .handle_http_update(key, req.clone(), timeout)
                    .await
                {
                    Ok(res) => return Ok(res),
                    Err(DoExecError::NotLeader { .. }) => {}
                    Err(e) => return Err(e),
                }
            }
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

    /// Replace a DO's serialized `State` with `new_state` in 1 atomic Multi-Raft `CommitStep`
    /// (0-hop if shard leader, 1-hop forward if follower). Used by the DO State Explorer.
    pub async fn put_state(
        &self,
        key: &ObjectKey,
        new_state: Vec<u8>,
        expected_lsn: Option<u64>,
        allow_forward: bool,
    ) -> Result<DoStateResponse, DoExecError> {
        let Some(shard) = self.bridge.shard_for(key) else {
            return Err(DoExecError::Unavailable("no DO shards initialized".into()));
        };
        if self.shards.lock().await.is_shard_leader(shard) || !allow_forward {
            let now_ms = DoRuntime::now_ms();
            let claimed = self
                .bridge
                .propose(
                    shard,
                    ShardCmd::Claim {
                        key: key.clone(),
                        node: self.bridge.node_id(),
                        ttl_ms: 10_000,
                        now_ms,
                        restored_lsn: None,
                    },
                )
                .await
                .map_err(|e| DoExecError::Unavailable(format!("{e:?}")))?;
            let (tok, cur_lsn) = match claimed {
                ShardOutcome::Claimed {
                    fence_token,
                    committed_lsn,
                    ..
                } => (fence_token, committed_lsn),
                other => {
                    return Err(DoExecError::Conflict(format!(
                        "state edit claim failed: {other:?}"
                    )));
                }
            };
            if let Some(exp) = expected_lsn
                && exp != cur_lsn
            {
                return Err(DoExecError::Conflict(format!(
                    "state changed concurrently (expected LSN {exp}, current LSN {cur_lsn})"
                )));
            }
            let (_, prev_state) = self
                .bridge
                .read_state(shard, key, None)
                .await
                .unwrap_or((cur_lsn, Vec::new()));
            let records = diff_state_pages(&prev_state, &new_state);
            let next_lsn = if records.is_empty() {
                cur_lsn
            } else {
                match self
                    .bridge
                    .propose(
                        shard,
                        ShardCmd::CommitStep(StepCommit {
                            key: key.clone(),
                            fence_token: tok,
                            expected_lsn: cur_lsn,
                            pop_inbox_seq: None,
                            fired_alarm: None,
                            records,
                            new_effects: Vec::new(),
                            set_alarms: Vec::new(),
                            cancel_alarms: Vec::new(),
                            destroy_self: false,
                            now_ms,
                        }),
                    )
                    .await
                    .map_err(|e| DoExecError::Unavailable(format!("{e:?}")))?
                {
                    ShardOutcome::StepCommitted { lsn, .. } => lsn,
                    other => {
                        return Err(DoExecError::Conflict(format!(
                            "state edit commit failed: {other:?}"
                        )));
                    }
                }
            };
            return Ok(DoStateResponse {
                lsn: next_lsn,
                state_b64: base64::engine::general_purpose::STANDARD.encode(new_state),
            });
        }

        let hint = self.shards.lock().await.shard_leader(shard);
        let path = format!(
            "/v1/do/{}/{}/{}/state?local_only=1",
            key.worker.0,
            key.class,
            percent_encode_segment(&key.id)
        );
        let body = crate::api::DoPutStateRequest {
            state_b64: base64::engine::general_purpose::STANDARD.encode(&new_state),
            expected_lsn,
        };
        for peer in self.bridge.shard_peer_candidates(shard, hint) {
            if let Some(client) = self.bridge.peer_client(peer) {
                match tokio::time::timeout(
                    Duration::from_secs(4),
                    client.put_res::<crate::api::DoPutStateRequest, DoStateResponse>(&path, &body),
                )
                .await
                {
                    Ok(Ok(resp)) => return Ok(resp),
                    Ok(Err(e)) => {
                        let msg = e.to_string();
                        if msg.contains("HTTP 409") {
                            return Err(DoExecError::Conflict(msg));
                        }
                        if msg.contains("HTTP 404") {
                            return Err(DoExecError::NotFound(msg));
                        }
                    }
                    Err(_) => {}
                }
            }
        }
        Err(DoExecError::Unavailable(format!(
            "no reachable leader for state edit on shard {}",
            shard.0
        )))
    }

    /// Clone a DO's exact serialized `State` at `lsn` into `dst_id` (works across shards; strictly
    /// 1-hop forwarded via `?local_only=1` so unreachable shard leaders can never cause a fork loop),
    /// optionally applying `override_state` atomically for Fork & Modify.
    pub async fn fork(
        &self,
        src: &ObjectKey,
        dst_id: String,
        lsn: Option<Lsn>,
        override_state: Option<Vec<u8>>,
        allow_forward: bool,
    ) -> Result<DoForkResponse, DoExecError> {
        let src_shard = self
            .bridge
            .shard_for(src)
            .ok_or_else(|| DoExecError::Unavailable("no DO shards initialized".into()))?;
        let dst = ObjectKey::new(src.worker.0.clone(), src.class.clone(), dst_id);
        let dst_shard = self
            .bridge
            .shard_for(&dst)
            .ok_or_else(|| DoExecError::Unavailable("no DO shards initialized".into()))?;

        // Fail fast before any S3/peer state read when `local_only=1` and we do not lead `dst_shard`.
        if !allow_forward && !self.shards.lock().await.is_shard_leader(dst_shard) {
            let leader_hint = self.shards.lock().await.shard_leader(dst_shard);
            return Err(DoExecError::NotLeader {
                shard: dst_shard,
                leader_hint,
            });
        }

        let (src_lsn, src_state_bytes) = self
            .bridge
            .read_state(src_shard, src, lsn)
            .await
            .map_err(|e| DoExecError::Unavailable(e.to_string()))?;
        let state_bytes = override_state.clone().unwrap_or(src_state_bytes);

        let now_ms = DoRuntime::now_ms();

        // If `dst_shard` is led locally, write directly; else forward via `/v1/do/.../fork`!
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
                            destroy_self: false,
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

        if !allow_forward {
            let leader_hint = self.shards.lock().await.shard_leader(dst_shard);
            return Err(DoExecError::NotLeader {
                shard: dst_shard,
                leader_hint,
            });
        }

        // Transparent 1-hop forward fork onto `dst_shard`'s leader (`local_only=1` prevents loops!).
        let hint = self.shards.lock().await.shard_leader(dst_shard);
        let path = format!(
            "/v1/do/{}/{}/{}/fork?local_only=1",
            src.worker.0,
            src.class,
            percent_encode_segment(&src.id)
        );
        let body = crate::api::DoForkRequest {
            dst_id: dst.id.clone(),
            lsn: Some(src_lsn),
            override_state_b64: override_state
                .map(|b| base64::engine::general_purpose::STANDARD.encode(b)),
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

/// Resolve internal `<service>.alakir` HTTP URLs directly to their deterministic cluster VIP
/// (`alakir_core::diff::service_vip`) so Wasm `Cmd::HttpFetch` never depends on host `/etc/resolv.conf`.
fn rewrite_alakir_service_url(url: &str) -> (String, Option<String>) {
    let Some((scheme, rest)) = url.split_once("://") else {
        return (url.to_string(), None);
    };
    let (authority, suffix) = match rest.find(['/', '?', '#']) {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, ""),
    };
    let (host, port_part) = match authority.rsplit_once(':') {
        Some((h, p)) if p.bytes().all(|b| b.is_ascii_digit()) => (h, Some(p)),
        _ => (authority, None),
    };
    let host_lc = host.to_ascii_lowercase();
    let Some(svc_name) = host_lc.strip_suffix(".alakir") else {
        return (url.to_string(), None);
    };
    if svc_name.is_empty() {
        return (url.to_string(), None);
    }
    let vip =
        alakir_core::diff::service_vip(&alakir_core::types::ServiceName(svc_name.to_string()));
    let rewritten = match port_part {
        Some(port) => format!("{scheme}://{vip}:{port}{suffix}"),
        None => format!("{scheme}://{vip}{suffix}"),
    };
    (rewritten, Some(authority.to_string()))
}

#[cfg(test)]
mod query_parse_tests {
    use super::*;
    use alakir_core::types::{BlobRef, WorkerSpec};

    #[test]
    fn parse_query_string_decodes_utf8_and_plus() {
        let q = parse_query_string(
            "expression=%E9%A3%B2%E3%82%80&reading=%E3%81%AE%E3%82%80&q=hello+world&plus=%2B&flag",
        );
        assert_eq!(q.get("expression").map(String::as_str), Some("飲む"));
        assert_eq!(q.get("reading").map(String::as_str), Some("のむ"));
        assert_eq!(q.get("q").map(String::as_str), Some("hello world"));
        assert_eq!(q.get("plus").map(String::as_str), Some("+"));
        assert_eq!(q.get("flag").map(String::as_str), Some(""));
    }

    #[test]
    fn rewrite_alakir_service_url_resolves_internal_vip() {
        let vip =
            alakir_core::diff::service_vip(&alakir_core::types::ServiceName("morphology".into()));
        let (rewritten, orig_host) =
            rewrite_alakir_service_url("http://morphology.alakir:8080/analyze?x=1");
        assert_eq!(rewritten, format!("http://{vip}:8080/analyze?x=1"));
        assert_eq!(orig_host.as_deref(), Some("morphology.alakir:8080"));

        let (ext, ext_host) =
            rewrite_alakir_service_url("https://gateway.ai.cloudflare.com/v1/test");
        assert_eq!(ext, "https://gateway.ai.cloudflare.com/v1/test");
        assert!(ext_host.is_none());
    }

    #[test]
    fn legacy_worker_spec_without_wasm_digest_deserializes() {
        let legacy = r#"{
            "name": "legacy-demo",
            "wasm_bytes": [0, 97, 115, 109],
            "routes": [],
            "do_classes": [{"name": "Workflow", "idle_hibernate_ms": 30000, "max_fuel": 10000000, "max_memory_mb": 32}],
            "env": {},
            "secret_env": {},
            "databases": []
        }"#;
        let spec: WorkerSpec = serde_json::from_str(legacy).expect("legacy WorkerSpec");
        assert_eq!(spec.name, WorkerName("legacy-demo".into()));
        assert!(!spec.wasm_digest.is_valid());
        assert_eq!(spec.do_classes.len(), 1);
    }

    #[test]
    fn blob_ref_accepts_legacy_bytes_and_tagged_variants() {
        let legacy: BlobRef = serde_json::from_str("[1, 2, 3]").expect("legacy byte array");
        assert_eq!(legacy, BlobRef::Inline(vec![1, 2, 3]));

        let inline_json = serde_json::to_string(&BlobRef::Inline(vec![4, 5])).unwrap();
        assert_eq!(
            serde_json::from_str::<BlobRef>(&inline_json).unwrap(),
            BlobRef::Inline(vec![4, 5])
        );

        let cas = BlobRef::Cas {
            digest: CasDigest::from_hex("a".repeat(64)).unwrap(),
            len: 99,
        };
        let cas_json = serde_json::to_string(&cas).unwrap();
        assert_eq!(serde_json::from_str::<BlobRef>(&cas_json).unwrap(), cas);

        let mut cbor_buf = Vec::new();
        ciborium::into_writer(&BlobRef::Inline(vec![7, 8, 9]), &mut cbor_buf).unwrap();
        let decoded: BlobRef = ciborium::from_reader(cbor_buf.as_slice()).unwrap();
        assert_eq!(decoded, BlobRef::Inline(vec![7, 8, 9]));
    }
}
