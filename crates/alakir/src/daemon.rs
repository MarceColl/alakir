use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use alakir_core::diff::{Backend, UnitAction, derive_routes, diff_units};
use alakir_core::engine::{EngineConfig, NodeEffect, NodeEngine, NodeEvent};
use alakir_core::raft::MembershipConfig;
use alakir_core::state::{ClusterState, Command};
use alakir_core::types::{
    AllocDesired, AllocId, AllocObserved, Domain, NodeId, NodeReport, NodeStatus, SecretName,
    ServiceName, ServiceSpec,
};
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot, watch};

use crate::config::NodeConfig;
use crate::http::{HttpRequest, HttpResponse, read_http_request, write_http_response};
use crate::runtime::{UnitRuntime, UnitState, detect_host_capacity};
use crate::wal::WalStore;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RouteView {
    pub host: Domain,
    pub path_prefix: String,
    pub backends: Vec<Backend>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StateResponse {
    pub node_id: NodeId,
    pub is_leader: bool,
    pub leader_id: Option<NodeId>,
    pub term: u64,
    pub applied_index: u64,
    pub state: ClusterState,
    pub routes: Vec<RouteView>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RollbackRequest {
    pub name: ServiceName,
    pub target_generation: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SetSecretRequest {
    pub value: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogsResponse {
    pub service: ServiceName,
    pub logs: BTreeMap<AllocId, String>,
}

struct ApiCall {
    req: HttpRequest,
    reply: oneshot::Sender<HttpResponse>,
}

pub struct DaemonHandle {
    pub api_addr: SocketAddr,
    shutdown_tx: watch::Sender<bool>,
    task: tokio::task::JoinHandle<io::Result<()>>,
}

impl DaemonHandle {
    pub async fn shutdown(self) -> io::Result<()> {
        let _ = self.shutdown_tx.send(true);
        self.task.await.map_err(io::Error::other)?
    }
}

pub async fn spawn_daemon(
    data_dir: impl AsRef<Path>,
    runtime: Arc<dyn UnitRuntime>,
    engine_cfg: EngineConfig,
) -> io::Result<DaemonHandle> {
    let data_dir: PathBuf = data_dir.as_ref().to_path_buf();
    let node_cfg = NodeConfig::load(&data_dir)?;
    let (wal, loaded) = WalStore::open(&data_dir)?;

    let membership = MembershipConfig::new(node_cfg.initial_voters.iter().copied());
    let seed = now_ms() ^ (node_cfg.node_id.0.wrapping_mul(0x9e37_79b9));
    let engine = NodeEngine::from_persisted(
        node_cfg.node_id,
        engine_cfg,
        membership,
        loaded.hard_state,
        loaded.snapshot,
        loaded.entries,
        seed,
    );

    let listener = TcpListener::bind(&node_cfg.api_addr).await?;
    let api_addr = listener.local_addr()?;

    let (api_tx, api_rx) = mpsc::channel::<ApiCall>(64);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    // Spawn HTTP accept loop.
    let mut accept_shutdown = shutdown_rx.clone();
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = accept_shutdown.changed() => break,
                accepted = listener.accept() => {
                    let Ok((mut stream, _)) = accepted else { continue };
                    let tx = api_tx.clone();
                    tokio::spawn(async move {
                        let resp = match read_http_request(&mut stream).await {
                            Ok(req) => {
                                let (reply_tx, reply_rx) = oneshot::channel();
                                if tx.send(ApiCall { req, reply: reply_tx }).await.is_ok() {
                                    reply_rx.await.unwrap_or_else(|_| HttpResponse::error(503, "daemon shutting down"))
                                } else {
                                    HttpResponse::error(503, "daemon shutting down")
                                }
                            }
                            Err(e) => HttpResponse::error(400, format!("bad request: {e}")),
                        };
                        let _ = write_http_response(&mut stream, &resp).await;
                    });
                }
            }
        }
    });

    let task = tokio::spawn(run_loop(
        node_cfg,
        engine,
        wal,
        runtime,
        api_rx,
        shutdown_rx,
    ));

    Ok(DaemonHandle {
        api_addr,
        shutdown_tx,
        task,
    })
}

async fn run_loop(
    node_cfg: NodeConfig,
    mut engine: NodeEngine,
    mut wal: WalStore,
    runtime: Arc<dyn UnitRuntime>,
    mut api_rx: mpsc::Receiver<ApiCall>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> io::Result<()> {
    let mut tick_interval = tokio::time::interval(Duration::from_millis(50));
    let mut reconcile_counter: u64 = 0;

    loop {
        tokio::select! {
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
            }
            _ = tick_interval.tick() => {
                let now = now_ms();
                let effects = engine.step(NodeEvent::Tick { now_ms: now });
                let state_updated = execute_effects(&mut wal, effects)?;

                // Auto-register self on a freshly bootstrapped cluster.
                if engine.is_leader() && !engine.state.nodes.contains_key(&node_cfg.node_id) {
                    let add_self = Command::AddNode {
                        id: node_cfg.node_id,
                        role: node_cfg.role,
                        wg_pubkey: node_cfg.wg_pubkey.clone(),
                        control_addr: node_cfg.api_addr.clone(),
                        labels: node_cfg.labels.clone(),
                        capacity: detect_host_capacity(),
                    };
                    let effs = engine.step(NodeEvent::Propose(add_self));
                    let _ = execute_effects(&mut wal, effs)?;
                }

                reconcile_counter += 1;
                if state_updated || reconcile_counter.is_multiple_of(4) {
                    reconcile_local_runtime(&node_cfg, &mut engine, &mut wal, &runtime, now).await?;
                }
            }
            Some(call) = api_rx.recv() => {
                let resp = handle_api(&node_cfg, &mut engine, &mut wal, &runtime, call.req).await;
                let _ = call.reply.send(resp);
            }
        }
    }
    Ok(())
}

async fn reconcile_local_runtime(
    node_cfg: &NodeConfig,
    engine: &mut NodeEngine,
    wal: &mut WalStore,
    runtime: &Arc<dyn UnitRuntime>,
    now: u64,
) -> io::Result<()> {
    let my_id = node_cfg.node_id;
    let bind_host = engine
        .state
        .nodes
        .get(&my_id)
        .map(|n| n.wg_ip.to_string())
        .unwrap_or_else(|| "127.0.0.1".into());

    let local_units = runtime.list_units().await?;
    let local_ids: BTreeSet<AllocId> = local_units.keys().copied().collect();

    let mut failed_starts: BTreeMap<AllocId, String> = BTreeMap::new();
    let mut stopped_now: BTreeSet<AllocId> = BTreeSet::new();

    for action in diff_units(&engine.state, my_id, &local_ids) {
        match action {
            UnitAction::PullAndStart(alloc) => {
                let mut secrets = BTreeMap::new();
                for name in &alloc.spec.secrets {
                    if let Some(blob) = engine.state.secrets.get(name) {
                        secrets.insert(name.clone(), blob.clone());
                    }
                }
                if let Err(e) = runtime.start_unit(&alloc, &secrets, &bind_host).await {
                    failed_starts.insert(alloc.id, e.to_string());
                }
            }
            UnitAction::StopAndClean(id) => {
                let _ = runtime.stop_unit(id).await;
                stopped_now.insert(id);
            }
        }
    }

    // Re-query unit states and probe active units to construct NodeReport.
    let updated_units = runtime.list_units().await?;
    let mut observed: BTreeMap<AllocId, AllocObserved> = BTreeMap::new();

    for (id, err) in failed_starts {
        observed.insert(id, AllocObserved::Unhealthy(err));
    }

    for (id, st) in &updated_units {
        if observed.contains_key(id) {
            continue;
        }
        match st {
            UnitState::Active => {
                if let Some(alloc) = engine.state.allocs.get(id) {
                    match runtime.probe_unit(alloc, &bind_host).await {
                        Ok(()) => {
                            observed.insert(*id, AllocObserved::Healthy);
                        }
                        Err(e) => {
                            observed.insert(*id, AllocObserved::Unhealthy(e));
                        }
                    }
                }
            }
            UnitState::Failed(msg) => {
                observed.insert(*id, AllocObserved::Unhealthy(msg.clone()));
            }
            UnitState::Inactive => {
                observed.insert(*id, AllocObserved::Stopped);
            }
        }
    }

    for id in stopped_now {
        observed.insert(id, AllocObserved::Stopped);
    }
    for alloc in engine.state.allocs.values().filter(|a| a.node_id == my_id) {
        if !updated_units.contains_key(&alloc.id) && alloc.desired == AllocDesired::Stop {
            observed.insert(alloc.id, AllocObserved::Stopped);
        }
    }

    let report = NodeReport {
        node_id: my_id,
        allocs: observed,
    };
    let effects = engine.step(NodeEvent::Heartbeat {
        report,
        now_ms: now,
    });
    let _ = execute_effects(wal, effects)?;
    Ok(())
}

async fn handle_api(
    node_cfg: &NodeConfig,
    engine: &mut NodeEngine,
    wal: &mut WalStore,
    runtime: &Arc<dyn UnitRuntime>,
    req: HttpRequest,
) -> HttpResponse {
    let (path, query) = req
        .path
        .split_once('?')
        .unwrap_or((req.path.as_str(), ""));

    match (req.method.as_str(), path) {
        ("GET", "/v1/state") => {
            let table = derive_routes(&engine.state);
            let routes = table
                .routes
                .into_iter()
                .map(|((host, path_prefix), backends)| RouteView {
                    host,
                    path_prefix,
                    backends,
                })
                .collect();
            HttpResponse::json(
                200,
                &StateResponse {
                    node_id: node_cfg.node_id,
                    is_leader: engine.is_leader(),
                    leader_id: engine.leader_id(),
                    term: engine.raft.current_term(),
                    applied_index: engine.applied_index(),
                    state: engine.state.clone(),
                    routes,
                },
            )
        }
        ("POST", "/v1/deploy") => {
            if !engine.is_leader() {
                return HttpResponse::error(409, "not leader");
            }
            let spec: ServiceSpec = match serde_json::from_slice(&req.body) {
                Ok(s) => s,
                Err(e) => return HttpResponse::error(400, format!("invalid ServiceSpec: {e}")),
            };
            propose_and_respond(engine, wal, Command::DeployService { spec })
        }
        ("POST", "/v1/rollback") => {
            if !engine.is_leader() {
                return HttpResponse::error(409, "not leader");
            }
            let body: RollbackRequest = match serde_json::from_slice(&req.body) {
                Ok(b) => b,
                Err(e) => return HttpResponse::error(400, format!("invalid rollback request: {e}")),
            };
            propose_and_respond(
                engine,
                wal,
                Command::RollbackService {
                    name: body.name,
                    target_generation: body.target_generation,
                },
            )
        }
        ("DELETE", p) if p.starts_with("/v1/services/") => {
            if !engine.is_leader() {
                return HttpResponse::error(409, "not leader");
            }
            let name = p.trim_start_matches("/v1/services/").to_string();
            propose_and_respond(
                engine,
                wal,
                Command::DeleteService {
                    name: ServiceName(name),
                },
            )
        }
        ("PUT", p) if p.starts_with("/v1/secrets/") => {
            if !engine.is_leader() {
                return HttpResponse::error(409, "not leader");
            }
            let name = p.trim_start_matches("/v1/secrets/").to_string();
            let body: SetSecretRequest = match serde_json::from_slice(&req.body) {
                Ok(b) => b,
                Err(e) => return HttpResponse::error(400, format!("invalid secret body: {e}")),
            };
            propose_and_respond(
                engine,
                wal,
                Command::SetSecret {
                    name: SecretName(name),
                    encrypted_blob: body.value,
                },
            )
        }
        ("DELETE", p) if p.starts_with("/v1/secrets/") => {
            if !engine.is_leader() {
                return HttpResponse::error(409, "not leader");
            }
            let name = p.trim_start_matches("/v1/secrets/").to_string();
            propose_and_respond(
                engine,
                wal,
                Command::DeleteSecret {
                    name: SecretName(name),
                },
            )
        }
        ("POST", p) if p.starts_with("/v1/nodes/") && p.ends_with("/drain") => {
            if !engine.is_leader() {
                return HttpResponse::error(409, "not leader");
            }
            let raw = p
                .trim_start_matches("/v1/nodes/")
                .trim_end_matches("/drain");
            let Ok(id) = raw.parse::<u64>() else {
                return HttpResponse::error(400, "invalid node id");
            };
            propose_and_respond(
                engine,
                wal,
                Command::SetNodeStatus {
                    id: NodeId(id),
                    status: NodeStatus::Draining,
                },
            )
        }
        ("POST", p) if p.starts_with("/v1/nodes/") && p.ends_with("/undrain") => {
            if !engine.is_leader() {
                return HttpResponse::error(409, "not leader");
            }
            let raw = p
                .trim_start_matches("/v1/nodes/")
                .trim_end_matches("/undrain");
            let Ok(id) = raw.parse::<u64>() else {
                return HttpResponse::error(400, "invalid node id");
            };
            propose_and_respond(
                engine,
                wal,
                Command::SetNodeStatus {
                    id: NodeId(id),
                    status: NodeStatus::Ready,
                },
            )
        }
        ("GET", p) if p.starts_with("/v1/logs/") => {
            let svc = ServiceName(p.trim_start_matches("/v1/logs/").to_string());
            let lines: usize = query
                .split('&')
                .find_map(|kv| kv.strip_prefix("lines="))
                .and_then(|v| v.parse().ok())
                .unwrap_or(100);
            let mut logs = BTreeMap::new();
            for alloc in engine
                .state
                .allocs
                .values()
                .filter(|a| a.service == svc && a.node_id == node_cfg.node_id)
            {
                if let Ok(text) = runtime.read_logs(alloc.id, lines).await {
                    logs.insert(alloc.id, text);
                }
            }
            HttpResponse::json(200, &LogsResponse { service: svc, logs })
        }
        _ => HttpResponse::error(404, format!("unknown route: {} {}", req.method, req.path)),
    }
}

fn propose_and_respond(engine: &mut NodeEngine, wal: &mut WalStore, cmd: Command) -> HttpResponse {
    let effects = engine.step(NodeEvent::Propose(cmd));
    match execute_effects(wal, effects) {
        Ok(_) => HttpResponse::json(200, &serde_json::json!({ "ok": true })),
        Err(e) => HttpResponse::error(500, format!("wal persist failed: {e}")),
    }
}

fn execute_effects(wal: &mut WalStore, effects: Vec<NodeEffect>) -> io::Result<bool> {
    let mut state_updated = false;
    for eff in effects {
        match eff {
            NodeEffect::PersistHardState(hs) => wal.persist_hard_state(&hs)?,
            NodeEffect::TruncateEntriesFrom(idx) => wal.truncate_from(idx)?,
            NodeEffect::PersistEntries(entries) => wal.persist_entries(&entries)?,
            NodeEffect::PersistSnapshot(snap) => wal.persist_snapshot(&snap)?,
            NodeEffect::SendRaft { .. } => {
                // Multi-node mTLS transport wired in Slice 3.
            }
            NodeEffect::StateUpdated => state_updated = true,
        }
    }
    Ok(state_updated)
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
