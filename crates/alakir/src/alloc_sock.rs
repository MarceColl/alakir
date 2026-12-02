//! Per-allocation identity-bound Unix domain socket server (`ALAKIR_SOCK`).
//!
//! Exposes the exact same core cluster primitives to Nix + systemd Services & Jobs
//! that Wasm Workers/DOs access via `Ctx`/`Cmd` — enforcing the exact same deny-by-default
//! `Capabilities` policy based on the caller's socket identity (`AllocId`).

use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use alakir_core::capabilities::{Capabilities, CasOp, DoOp};
use alakir_core::do_shard::ObjectKey;
use alakir_core::state::Command;
use alakir_core::types::{
    Alloc, AllocId, BranchName, CasDigest, DbName, SecretName, ServiceName, WorkerName,
};
use alakir_sdk::HttpRequest as SdkHttpRequest;
use base64::Engine as _;
use tokio::net::UnixListener;
use tokio::sync::{mpsc, oneshot};

use crate::api::{
    DoCallRequest, DoCallResponse, DoViewResponse, LeaseAcquireRequest, LeaseReleaseRequest,
    LeaseRenewRequest, SqlQueryRequest,
};
use crate::cas::CasStore;
use crate::do_backend::{DoDaemonReq, DoGateway, percent_decode_segment};
use crate::http::{
    HttpRequest, HttpResponse, read_http_request_stream, write_http_response_stream,
};
use crate::neon_compute::NeonCompute;

/// Identity-bound context captured once when spawning an allocation's Unix socket.
#[derive(Clone)]
pub struct AllocSockContext {
    pub alloc_id: AllocId,
    pub service: ServiceName,
    pub capabilities: Option<Capabilities>,
    pub secrets: Arc<BTreeMap<SecretName, Vec<u8>>>,
    pub cas: Arc<CasStore>,
    pub neon_compute: Arc<NeonCompute>,
    pub do_gateway: Arc<DoGateway>,
    pub do_req_tx: mpsc::Sender<DoDaemonReq>,
}

/// Manages per-allocation Unix domain sockets (`<data_dir>/socks/a-<id>.sock`).
pub struct AllocSockManager {
    socks_dir: PathBuf,
    active: BTreeMap<AllocId, (PathBuf, tokio::task::JoinHandle<()>)>,
}

impl AllocSockManager {
    pub fn new(data_dir: &Path) -> io::Result<Self> {
        let preferred = data_dir.join("socks");
        // macOS `sockaddr_un.sun_path` is capped at 104 bytes; fall back to a short
        // per-data-dir path in `/tmp` when `data_dir` is deeply nested (e.g. macOS `$TMPDIR`).
        let socks_dir = if preferred.to_string_lossy().len() + 20 < 100 {
            preferred
        } else {
            use std::collections::hash_map::DefaultHasher;
            use std::hash::{Hash, Hasher};
            let mut h = DefaultHasher::new();
            data_dir.hash(&mut h);
            std::process::id().hash(&mut h);
            PathBuf::from(format!("/tmp/ak-{:012x}", h.finish() & 0xffff_ffff_ffff))
        };
        fs::create_dir_all(&socks_dir)?;
        let _ = fs::set_permissions(&socks_dir, fs::Permissions::from_mode(0o755));
        Ok(Self {
            socks_dir,
            active: BTreeMap::new(),
        })
    }

    pub fn socket_path(&self, id: AllocId) -> PathBuf {
        self.socks_dir.join(format!("a-{}.sock", id.0))
    }

    /// Ensure a dedicated identity-bound Unix socket exists for `alloc` and return its path.
    pub fn ensure_socket(
        &mut self,
        alloc: &Alloc,
        secrets: BTreeMap<SecretName, Vec<u8>>,
        cas: Arc<CasStore>,
        neon_compute: Arc<NeonCompute>,
        do_gateway: Arc<DoGateway>,
        do_req_tx: mpsc::Sender<DoDaemonReq>,
    ) -> io::Result<PathBuf> {
        if let Some((path, _)) = self.active.get(&alloc.id) {
            return Ok(path.clone());
        }
        let path = self.socket_path(alloc.id);
        let _ = fs::remove_file(&path);
        let listener = UnixListener::bind(&path)?;
        // Allow systemd DynamicUser processes to connect to their assigned socket.
        let _ = fs::set_permissions(&path, fs::Permissions::from_mode(0o666));

        let ctx = AllocSockContext {
            alloc_id: alloc.id,
            service: alloc.service.clone(),
            capabilities: alloc.spec.capabilities.clone(),
            secrets: Arc::new(secrets),
            cas,
            neon_compute,
            do_gateway,
            do_req_tx,
        };

        let handle = tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let ctx = ctx.clone();
                tokio::spawn(async move {
                    let resp = match read_http_request_stream(&mut stream).await {
                        Ok(req) => handle_alloc_sock_request(&ctx, req).await,
                        Err(e) => HttpResponse::error(400, format!("bad request: {e}")),
                    };
                    let _ = write_http_response_stream(&mut stream, &resp).await;
                });
            }
        });

        self.active.insert(alloc.id, (path.clone(), handle));
        Ok(path)
    }

    pub fn remove_socket(&mut self, id: AllocId) {
        if let Some((path, handle)) = self.active.remove(&id) {
            handle.abort();
            let _ = fs::remove_file(path);
        }
    }

    pub fn retain_allocs(&mut self, keep: impl Fn(AllocId) -> bool) {
        let to_remove: Vec<AllocId> = self
            .active
            .keys()
            .copied()
            .filter(|id| !keep(*id))
            .collect();
        for id in to_remove {
            self.remove_socket(id);
        }
    }

    pub fn shutdown_all(&mut self) {
        let ids: Vec<AllocId> = self.active.keys().copied().collect();
        for id in ids {
            self.remove_socket(id);
        }
    }
}

impl Drop for AllocSockManager {
    fn drop(&mut self) {
        self.shutdown_all();
        if self.socks_dir.starts_with("/tmp/ak-") {
            let _ = fs::remove_dir(&self.socks_dir);
        }
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn check_cas(ctx: &AllocSockContext, op: CasOp) -> Result<(), HttpResponse> {
    if let Some(caps) = &ctx.capabilities
        && !caps.allows_cas(op)
    {
        return Err(HttpResponse::error(
            403,
            format!("capability denied: CAS {op:?} not declared in capabilities.cas"),
        ));
    }
    Ok(())
}

fn check_lease(ctx: &AllocSockContext, lease_name: &str) -> Result<(), HttpResponse> {
    if let Some(caps) = &ctx.capabilities
        && !caps.allows_lease(lease_name)
    {
        return Err(HttpResponse::error(
            403,
            format!("capability denied: lease '{lease_name}' not declared in capabilities.leases"),
        ));
    }
    Ok(())
}

fn check_db(ctx: &AllocSockContext, db: &DbName) -> Result<(), HttpResponse> {
    if let Some(caps) = &ctx.capabilities
        && !caps.allows_database(db)
    {
        return Err(HttpResponse::error(
            403,
            format!(
                "capability denied: database '{}' not declared in capabilities.databases",
                db.0
            ),
        ));
    }
    Ok(())
}

fn check_do(
    ctx: &AllocSockContext,
    worker: &WorkerName,
    class: &str,
    op: DoOp,
) -> Result<(), HttpResponse> {
    if let Some(caps) = &ctx.capabilities
        && !caps.allows_do(None, worker, class, op)
    {
        return Err(HttpResponse::error(
            403,
            format!(
                "capability denied: DO {op:?} on '{}/{}' not declared in capabilities.dos",
                worker.0, class
            ),
        ));
    }
    Ok(())
}

fn check_secret(ctx: &AllocSockContext, name: &SecretName) -> Result<(), HttpResponse> {
    if let Some(caps) = &ctx.capabilities
        && !caps.allows_secret(name)
    {
        return Err(HttpResponse::error(
            403,
            format!(
                "capability denied: secret '{}' not declared in capabilities.secrets",
                name.0
            ),
        ));
    }
    Ok(())
}

fn query_param(query: &str, key: &str) -> Option<String> {
    for pair in query.split('&') {
        if let Some((k, v)) = pair.split_once('=')
            && k == key
        {
            return Some(percent_decode_segment(v));
        }
    }
    None
}

async fn propose_control(ctx: &AllocSockContext, cmd: Command) -> HttpResponse {
    let (tx, rx) = oneshot::channel();
    if ctx
        .do_req_tx
        .send(DoDaemonReq::ProposeControl { cmd, reply: tx })
        .await
        .is_err()
    {
        return HttpResponse::error(503, "daemon shutting down");
    }
    match tokio::time::timeout(Duration::from_secs(5), rx).await {
        Ok(Ok(resp)) => resp,
        _ => HttpResponse::error(503, "control proposal timed out"),
    }
}

async fn handle_alloc_sock_request(ctx: &AllocSockContext, req: HttpRequest) -> HttpResponse {
    let (path_only, query_str) = req.path.split_once('?').unwrap_or((&req.path, ""));
    let segs: Vec<&str> = path_only.trim_matches('/').split('/').collect();

    match (req.method.as_str(), segs.as_slice()) {
        ("GET", ["v1", "whoami"]) => HttpResponse::json(
            200,
            &serde_json::json!({
                "alloc_id": ctx.alloc_id.0,
                "service": ctx.service.0,
                "capabilities": ctx.capabilities,
            }),
        ),

        // ── CAS ──
        ("POST", ["v1", "cas"]) => {
            if let Err(resp) = check_cas(ctx, CasOp::Write) {
                return resp;
            }
            match ctx.cas.put(&req.body).await {
                Ok(digest) => HttpResponse::json(
                    200,
                    &serde_json::json!({
                        "digest": digest.0,
                        "len": req.body.len(),
                    }),
                ),
                Err(e) => HttpResponse::error(500, format!("cas put failed: {e}")),
            }
        }
        ("GET", ["v1", "cas", raw_digest]) => {
            if let Err(resp) = check_cas(ctx, CasOp::Read) {
                return resp;
            }
            let digest = CasDigest(percent_decode_segment(raw_digest));
            if !digest.is_valid() {
                return HttpResponse::error(400, "invalid CAS digest");
            }
            match ctx.cas.get(&digest).await {
                Ok(bytes) => HttpResponse {
                    status: 200,
                    content_type: "application/octet-stream",
                    body: bytes,
                },
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    HttpResponse::error(404, "blob not found")
                }
                Err(e) => HttpResponse::error(500, format!("cas get failed: {e}")),
            }
        }
        ("HEAD", ["v1", "cas", raw_digest]) => {
            if let Err(resp) = check_cas(ctx, CasOp::Read) {
                return resp;
            }
            let digest = CasDigest(percent_decode_segment(raw_digest));
            if !digest.is_valid() {
                return HttpResponse::error(400, "invalid CAS digest");
            }
            if ctx.cas.exists(&digest).await.unwrap_or(false) {
                HttpResponse {
                    status: 200,
                    content_type: "application/octet-stream",
                    body: Vec::new(),
                }
            } else {
                HttpResponse::error(404, "blob not found")
            }
        }

        // ── Distributed Leases ──
        ("POST", ["v1", "leases", "acquire"]) => {
            let b: LeaseAcquireRequest = match serde_json::from_slice(&req.body) {
                Ok(v) => v,
                Err(e) => return HttpResponse::error(400, format!("invalid request: {e}")),
            };
            if let Err(resp) = check_lease(ctx, &b.name) {
                return resp;
            }
            propose_control(
                ctx,
                Command::AcquireLease {
                    name: b.name,
                    holder: b.holder,
                    ttl_ms: b.ttl_ms,
                    now_ms: now_ms(),
                },
            )
            .await
        }
        ("POST", ["v1", "leases", "renew"]) => {
            let b: LeaseRenewRequest = match serde_json::from_slice(&req.body) {
                Ok(v) => v,
                Err(e) => return HttpResponse::error(400, format!("invalid request: {e}")),
            };
            if let Err(resp) = check_lease(ctx, &b.name) {
                return resp;
            }
            propose_control(
                ctx,
                Command::RenewLease {
                    name: b.name,
                    holder: b.holder,
                    fence_token: b.fence_token,
                    ttl_ms: b.ttl_ms,
                    now_ms: now_ms(),
                },
            )
            .await
        }
        ("POST", ["v1", "leases", "release"]) => {
            let b: LeaseReleaseRequest = match serde_json::from_slice(&req.body) {
                Ok(v) => v,
                Err(e) => return HttpResponse::error(400, format!("invalid request: {e}")),
            };
            if let Err(resp) = check_lease(ctx, &b.name) {
                return resp;
            }
            propose_control(
                ctx,
                Command::ReleaseLease {
                    name: b.name,
                    holder: b.holder,
                    fence_token: b.fence_token,
                },
            )
            .await
        }

        // ── Managed Postgres (Mini-Neon) ──
        ("POST", ["v1", "db", db, "sql"]) => {
            let db_name = DbName(percent_decode_segment(db));
            if let Err(resp) = check_db(ctx, &db_name) {
                return resp;
            }
            let body: SqlQueryRequest = match serde_json::from_slice(&req.body) {
                Ok(v) => v,
                Err(e) => return HttpResponse::error(400, format!("invalid SqlQueryRequest: {e}")),
            };
            let branch = query_param(query_str, "branch")
                .map(BranchName)
                .unwrap_or_else(BranchName::main);
            match ctx
                .neon_compute
                .execute_sql(&db_name, &branch, &body.sql)
                .await
            {
                Ok(res) => HttpResponse::json(200, &res),
                Err(e) => HttpResponse::error(400, e),
            }
        }

        // ── Durable Objects & Workflows ──
        ("POST", ["v1", "do", worker, class, id, "call"]) => {
            let w = WorkerName(percent_decode_segment(worker));
            let c = percent_decode_segment(class);
            if let Err(resp) = check_do(ctx, &w, &c, DoOp::Call) {
                return resp;
            }
            let key = ObjectKey::new(w.0, c, percent_decode_segment(id));
            let body: DoCallRequest = match serde_json::from_slice(&req.body) {
                Ok(v) => v,
                Err(e) => return HttpResponse::error(400, format!("invalid DoCallRequest: {e}")),
            };
            let payload = match base64::engine::general_purpose::STANDARD.decode(&body.payload_b64)
            {
                Ok(p) => p,
                Err(e) => return HttpResponse::error(400, format!("invalid payload_b64: {e}")),
            };
            let timeout =
                Duration::from_millis(body.timeout_ms.unwrap_or(5_000).clamp(50, 300_000));
            match ctx
                .do_gateway
                .invoke_call(&key, body.from, payload, timeout, true)
                .await
            {
                Ok((lsn, reply_bytes)) => HttpResponse::json(
                    200,
                    &DoCallResponse {
                        lsn,
                        payload_b64: base64::engine::general_purpose::STANDARD.encode(&reply_bytes),
                    },
                ),
                Err(e) => HttpResponse::error(503, e.to_string()),
            }
        }
        ("POST", ["v1", "do", worker, class, id, "cast"]) => {
            let w = WorkerName(percent_decode_segment(worker));
            let c = percent_decode_segment(class);
            if let Err(resp) = check_do(ctx, &w, &c, DoOp::Cast) {
                return resp;
            }
            let key = ObjectKey::new(w.0, c, percent_decode_segment(id));
            let payload = if let Ok(body) = serde_json::from_slice::<DoCallRequest>(&req.body) {
                match base64::engine::general_purpose::STANDARD.decode(&body.payload_b64) {
                    Ok(p) => p,
                    Err(e) => return HttpResponse::error(400, format!("invalid payload_b64: {e}")),
                }
            } else {
                req.body
            };
            match ctx.do_gateway.invoke_cast(&key, payload).await {
                Ok(()) => HttpResponse::json(200, &serde_json::json!({ "ok": true })),
                Err(e) => HttpResponse::error(503, e.to_string()),
            }
        }
        ("GET", ["v1", "do", worker, class, id, "view"]) => {
            let w = WorkerName(percent_decode_segment(worker));
            let c = percent_decode_segment(class);
            if let Err(resp) = check_do(ctx, &w, &c, DoOp::Call) {
                return resp;
            }
            let key = ObjectKey::new(w.0, c, percent_decode_segment(id));
            let lsn = query_param(query_str, "lsn").and_then(|s| s.parse::<u64>().ok());
            match ctx
                .do_gateway
                .invoke_view(&key, SdkHttpRequest::get(0, "/"), lsn)
                .await
            {
                Ok((resolved_lsn, resp)) => HttpResponse::json(
                    200,
                    &DoViewResponse {
                        lsn: resolved_lsn,
                        response: resp,
                    },
                ),
                Err(e) => HttpResponse::error(503, e.to_string()),
            }
        }

        // ── Secrets ──
        ("GET", ["v1", "secrets", rest @ ..]) if !rest.is_empty() => {
            let raw_name = rest
                .iter()
                .map(|s| percent_decode_segment(s))
                .collect::<Vec<_>>()
                .join("/");
            let sec_name = SecretName(raw_name);
            if let Err(resp) = check_secret(ctx, &sec_name) {
                return resp;
            }
            match ctx.secrets.get(&sec_name) {
                Some(bytes) => HttpResponse::json(
                    200,
                    &serde_json::json!({
                        "name": sec_name.0,
                        "value_utf8": String::from_utf8(bytes.clone()).ok(),
                        "value_b64": base64::engine::general_purpose::STANDARD.encode(bytes),
                    }),
                ),
                None => HttpResponse::error(404, format!("secret '{}' not found", sec_name.0)),
            }
        }

        _ => HttpResponse::error(404, "unknown ALAKIR_SOCK endpoint"),
    }
}
