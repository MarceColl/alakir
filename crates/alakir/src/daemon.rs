use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use alakir_core::diff::{Backend, UnitAction, WgAction, derive_routes, diff_units, diff_wg};
use alakir_core::engine::{EngineConfig, NodeEffect, NodeEngine, NodeEvent};
use alakir_core::raft::{ConfigChange, MembershipConfig};
use alakir_core::state::{ClusterState, Command};
use alakir_core::types::{
    AllocDesired, AllocId, AllocObserved, Domain, NodeId, NodeReport, NodeRole, NodeStatus,
    Resources, SecretName, ServiceName, ServiceSpec, WgIp,
};
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot, watch};

use crate::config::NodeConfig;
use crate::http::{HttpRequest, HttpResponse, read_http_request, write_http_response};
use crate::ingress::IngressConfig;
use crate::ingress::proxy::spawn_ingress;
use crate::ingress::router::{IngressSnapshot, domains_needing_cert};
use crate::ingress::tls::{CertIssuer, ClusterCertResolver, DEFAULT_RENEW_BEFORE_MS};
use crate::peer::{PeerFrame, PeerTransport};
use crate::runtime::{UnitRuntime, UnitState, detect_host_capacity};
use crate::tls::{
    ClusterCa, NodeCert, build_mtls_client_config, build_mtls_server_config, load_ca_cert,
};
use crate::wal::WalStore;
use crate::wg::{WgKeypair, WgRuntime};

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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JoinRequest {
    pub token: String,
    pub role: NodeRole,
    pub peer_addr: String,
    pub wg_pubkey: String,
    pub capacity: Resources,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JoinResponse {
    pub node_id: NodeId,
    pub ca_pem: String,
    pub ca_key: Option<String>,
    pub join_token: Option<String>,
    pub node_cert: NodeCert,
    pub voters: Vec<NodeId>,
    pub learners: Vec<NodeId>,
    pub peer_addrs: BTreeMap<NodeId, String>,
}

struct ApiCall {
    req: HttpRequest,
    reply: oneshot::Sender<HttpResponse>,
}

pub struct DaemonHandle {
    pub api_addr: SocketAddr,
    pub peer_addr: SocketAddr,
    pub ingress_http_addr: Option<SocketAddr>,
    pub ingress_https_addr: Option<SocketAddr>,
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
    wg_runtime: Arc<dyn WgRuntime>,
    engine_cfg: EngineConfig,
) -> io::Result<DaemonHandle> {
    spawn_daemon_with_ingress(
        data_dir,
        runtime,
        wg_runtime,
        engine_cfg,
        IngressConfig::default(),
    )
    .await
}

pub async fn spawn_daemon_with_ingress(
    data_dir: impl AsRef<Path>,
    runtime: Arc<dyn UnitRuntime>,
    wg_runtime: Arc<dyn WgRuntime>,
    engine_cfg: EngineConfig,
    ingress_cfg: IngressConfig,
) -> io::Result<DaemonHandle> {
    let data_dir: PathBuf = data_dir.as_ref().to_path_buf();
    let node_cfg = NodeConfig::load(&data_dir)?;
    let ca_pem = load_ca_cert(&data_dir)?;
    let cluster_ca = ClusterCa::load_from_dir(&data_dir)?;
    let node_cert = NodeCert::load_from_dir(&data_dir)?;
    let wg_privkey = WgKeypair::load_privkey(&data_dir)?;

    let membership = MembershipConfig::with_learners(
        node_cfg.initial_voters.iter().copied(),
        node_cfg.initial_learners.iter().copied(),
    );
    let seed = now_ms() ^ (node_cfg.node_id.0.wrapping_mul(0x9e37_79b9));

    // Voters persist Raft WAL to disk; Workers are stateless Raft Learners in memory.
    let (wal, engine) = if node_cfg.role == NodeRole::Voter {
        let (wal, loaded) = WalStore::open(&data_dir)?;
        let eng = NodeEngine::from_persisted(
            node_cfg.node_id,
            engine_cfg,
            membership,
            loaded.hard_state,
            loaded.snapshot,
            loaded.entries,
            seed,
        );
        (Some(wal), eng)
    } else {
        (
            None,
            NodeEngine::new(node_cfg.node_id, engine_cfg, membership, seed),
        )
    };

    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    // Bind mTLS peer transport (independent of WireGuard!).
    let (peer_in_tx, peer_in_rx) = mpsc::channel::<PeerFrame>(256);
    let server_tls = build_mtls_server_config(&ca_pem, &node_cert)?;
    let client_tls = build_mtls_client_config(&ca_pem, &node_cert)?;
    let (mut peer_transport, peer_addr) = PeerTransport::bind(
        &node_cfg.peer_addr,
        server_tls,
        client_tls,
        peer_in_tx,
        shutdown_rx.clone(),
    )
    .await?;

    // Seed known peer addresses from node.json and any persisted ClusterState.
    for (&pid, addr) in &node_cfg.initial_peers {
        if pid != node_cfg.node_id {
            peer_transport.upsert_peer(pid, addr.clone());
        }
    }
    for node in engine.state.nodes.values() {
        if node.id != node_cfg.node_id {
            peer_transport.upsert_peer(node.id, node.control_addr.clone());
        }
    }

    // Bind HTTP control API.
    let listener = TcpListener::bind(&node_cfg.api_addr).await?;
    let api_addr = listener.local_addr()?;

    let (api_tx, api_rx) = mpsc::channel::<ApiCall>(64);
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

    // Spawn in-process HTTP / HTTPS ingress listeners if configured.
    let initial_snap = Arc::new(IngressSnapshot::from_state(&engine.state));
    let (ingress_tx, ingress_rx) = watch::channel(initial_snap);
    let cert_resolver = Arc::new(ClusterCertResolver::new());
    cert_resolver.sync_from_state(&engine.state.certs);
    let ingress_addrs = spawn_ingress(
        &ingress_cfg,
        ingress_rx,
        cert_resolver.clone(),
        shutdown_rx.clone(),
    )
    .await?;

    let (internal_cmd_tx, internal_cmd_rx) = mpsc::channel::<Command>(64);
    let (cert_done_tx, cert_done_rx) =
        mpsc::channel::<(Domain, io::Result<alakir_core::types::TlsCert>)>(16);

    let ctx = DaemonCtx {
        node_cfg,
        actual_peer_addr: peer_addr.to_string(),
        cluster_ca,
        wg_privkey,
        wg_configured_ip: None,
        engine,
        wal,
        peer_transport,
        runtime,
        wg_runtime,
        ingress_tx,
        cert_resolver,
        cert_issuer: ingress_cfg.cert_issuer,
        cert_inflight: BTreeSet::new(),
        internal_cmd_tx,
        cert_done_tx,
    };

    let task = tokio::spawn(run_loop(
        ctx,
        api_rx,
        peer_in_rx,
        internal_cmd_rx,
        cert_done_rx,
        shutdown_rx,
    ));

    Ok(DaemonHandle {
        api_addr,
        peer_addr,
        ingress_http_addr: ingress_addrs.http_addr,
        ingress_https_addr: ingress_addrs.https_addr,
        shutdown_tx,
        task,
    })
}

struct DaemonCtx {
    node_cfg: NodeConfig,
    actual_peer_addr: String,
    cluster_ca: Option<ClusterCa>,
    wg_privkey: String,
    wg_configured_ip: Option<WgIp>,
    engine: NodeEngine,
    wal: Option<WalStore>,
    peer_transport: PeerTransport,
    runtime: Arc<dyn UnitRuntime>,
    wg_runtime: Arc<dyn WgRuntime>,
    ingress_tx: watch::Sender<Arc<IngressSnapshot>>,
    cert_resolver: Arc<ClusterCertResolver>,
    cert_issuer: Option<Arc<dyn CertIssuer>>,
    cert_inflight: BTreeSet<Domain>,
    internal_cmd_tx: mpsc::Sender<Command>,
    cert_done_tx: mpsc::Sender<(Domain, io::Result<alakir_core::types::TlsCert>)>,
}

impl DaemonCtx {
    fn execute_effects(&mut self, effects: Vec<NodeEffect>) -> io::Result<bool> {
        let mut state_updated = false;
        let my_id = self.node_cfg.node_id;
        for eff in effects {
            match eff {
                NodeEffect::PersistHardState(hs) => {
                    if let Some(wal) = self.wal.as_mut() {
                        wal.persist_hard_state(&hs)?;
                    }
                }
                NodeEffect::TruncateEntriesFrom(idx) => {
                    if let Some(wal) = self.wal.as_mut() {
                        wal.truncate_from(idx)?;
                    }
                }
                NodeEffect::PersistEntries(entries) => {
                    if let Some(wal) = self.wal.as_mut() {
                        wal.persist_entries(&entries)?;
                    }
                }
                NodeEffect::PersistSnapshot(snap) => {
                    if let Some(wal) = self.wal.as_mut() {
                        wal.persist_snapshot(&snap)?;
                    }
                }
                NodeEffect::SendRaft { to, msg } => {
                    self.peer_transport.send(
                        to,
                        &PeerFrame::Raft {
                            from: my_id,
                            msg: Box::new(msg),
                        },
                    );
                }
                NodeEffect::StateUpdated => state_updated = true,
            }
        }
        if state_updated {
            self.sync_peers_and_wg();
        }
        Ok(state_updated)
    }

    fn sync_peers_and_wg(&mut self) {
        let my_id = self.node_cfg.node_id;
        // 1. Keep mTLS PeerTransport synced with all nodes in ClusterState.
        for node in self.engine.state.nodes.values() {
            if node.id != my_id {
                self.peer_transport
                    .upsert_peer(node.id, node.control_addr.clone());
            }
        }

        // 2. Publish fresh atomic IngressSnapshot + dynamic SNI certs straight from Raft state.
        let _ = self
            .ingress_tx
            .send(Arc::new(IngressSnapshot::from_state(&self.engine.state)));
        self.cert_resolver.sync_from_state(&self.engine.state.certs);

        // 3. Ensure WireGuard interface and reconcile peers statelessly via diff_wg.
        if let Some(me) = self.engine.state.nodes.get(&my_id) {
            if self.wg_configured_ip != Some(me.wg_ip)
                && self
                    .wg_runtime
                    .ensure_interface(me.wg_ip, self.node_cfg.wg_port, &self.wg_privkey)
                    .is_ok()
            {
                self.wg_configured_ip = Some(me.wg_ip);
            }
            if let Ok(local_peers) = self.wg_runtime.list_peers() {
                for action in diff_wg(&self.engine.state, my_id, self.node_cfg.wg_port, &local_peers)
                {
                    match action {
                        WgAction::UpsertPeer(p) => {
                            let _ = self.wg_runtime.upsert_peer(&p);
                        }
                        WgAction::RemovePeer(k) => {
                            let _ = self.wg_runtime.remove_peer(&k);
                        }
                    }
                }
            }
        }
    }

    fn maybe_trigger_cert_issuance(&mut self, now: u64) {
        if !self.engine.is_leader() {
            return;
        }
        let Some(issuer) = self.cert_issuer.clone() else {
            return;
        };
        for domain in domains_needing_cert(&self.engine.state, now, DEFAULT_RENEW_BEFORE_MS) {
            if !self.cert_inflight.insert(domain.clone()) {
                continue;
            }
            let issuer = issuer.clone();
            let raft_tx = self.internal_cmd_tx.clone();
            let done_tx = self.cert_done_tx.clone();
            tokio::spawn(async move {
                let res = issuer.issue(&domain, now, raft_tx).await;
                let _ = done_tx.send((domain, res)).await;
            });
        }
    }

    async fn reconcile_local_runtime(&mut self, now: u64) -> io::Result<()> {
        let my_id = self.node_cfg.node_id;
        let bind_host = self
            .engine
            .state
            .nodes
            .get(&my_id)
            .map(|n| n.wg_ip.to_string())
            .unwrap_or_else(|| "127.0.0.1".into());

        let local_units = self.runtime.list_units().await?;
        let local_ids: BTreeSet<AllocId> = local_units.keys().copied().collect();

        let mut failed_starts: BTreeMap<AllocId, String> = BTreeMap::new();
        let mut stopped_now: BTreeSet<AllocId> = BTreeSet::new();

        for action in diff_units(&self.engine.state, my_id, &local_ids) {
            match action {
                UnitAction::PullAndStart(alloc) => {
                    let mut secrets = BTreeMap::new();
                    for name in &alloc.spec.secrets {
                        if let Some(blob) = self.engine.state.secrets.get(name) {
                            secrets.insert(name.clone(), blob.clone());
                        }
                    }
                    if let Err(e) = self.runtime.start_unit(&alloc, &secrets, &bind_host).await {
                        failed_starts.insert(alloc.id, e.to_string());
                    }
                }
                UnitAction::StopAndClean(id) => {
                    let _ = self.runtime.stop_unit(id).await;
                    stopped_now.insert(id);
                }
            }
        }

        let updated_units = self.runtime.list_units().await?;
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
                    if let Some(alloc) = self.engine.state.allocs.get(id) {
                        match self.runtime.probe_unit(alloc, &bind_host).await {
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
        for alloc in self
            .engine
            .state
            .allocs
            .values()
            .filter(|a| a.node_id == my_id)
        {
            if !updated_units.contains_key(&alloc.id) && alloc.desired == AllocDesired::Stop {
                observed.insert(alloc.id, AllocObserved::Stopped);
            }
        }

        let report = NodeReport {
            node_id: my_id,
            allocs: observed,
        };

        if self.engine.is_leader() {
            let effects = self.engine.step(NodeEvent::Heartbeat {
                report,
                now_ms: now,
            });
            let _ = self.execute_effects(effects)?;
        } else if let Some(leader) = self.engine.leader_id() {
            self.peer_transport
                .send(leader, &PeerFrame::Heartbeat { report });
        }

        Ok(())
    }

    fn propose_or_forward(&mut self, cmd: Command) -> HttpResponse {
        if self.engine.is_leader() {
            let effects = self.engine.step(NodeEvent::Propose(cmd));
            match self.execute_effects(effects) {
                Ok(_) => HttpResponse::json(200, &serde_json::json!({ "ok": true })),
                Err(e) => HttpResponse::error(500, format!("wal persist failed: {e}")),
            }
        } else if let Some(leader) = self.engine.leader_id() {
            self.peer_transport
                .send(leader, &PeerFrame::ForwardCommand { cmd: Box::new(cmd) });
            HttpResponse::json(
                200,
                &serde_json::json!({ "ok": true, "forwarded_to": leader }),
            )
        } else {
            HttpResponse::error(503, "no leader elected yet")
        }
    }

    fn handle_join(&mut self, req: JoinRequest) -> HttpResponse {
        if !self.engine.is_leader() {
            return HttpResponse::error(409, "not leader — join against the leader node");
        }
        let Some(expected_token) = self.node_cfg.join_token.clone() else {
            return HttpResponse::error(403, "join token not configured on this node");
        };
        if req.token != expected_token {
            return HttpResponse::error(403, "invalid join token");
        }
        if self.engine.raft.has_pending_config_change() {
            return HttpResponse::error(503, "another membership change is in progress; retry");
        }
        let Some(ca) = self.cluster_ca.clone() else {
            return HttpResponse::error(500, "cluster CA key missing on leader");
        };

        let max_id = self
            .engine
            .state
            .nodes
            .keys()
            .chain(self.engine.raft.config().voters.iter())
            .chain(self.engine.raft.config().learners.iter())
            .map(|id| id.0)
            .max()
            .unwrap_or(1);
        let new_id = NodeId(max_id + 1);

        let node_cert = match ca.issue_node_cert(new_id) {
            Ok(c) => c,
            Err(e) => return HttpResponse::error(500, format!("cert issuance failed: {e}")),
        };

        // Compute new membership snapshot & peer addresses for the joining node.
        let mut voters: Vec<NodeId> = self.engine.raft.config().voters.iter().copied().collect();
        let mut learners: Vec<NodeId> =
            self.engine.raft.config().learners.iter().copied().collect();
        match req.role {
            NodeRole::Voter => voters.push(new_id),
            NodeRole::Worker => learners.push(new_id),
        }

        let mut peer_addrs: BTreeMap<NodeId, String> = self
            .engine
            .state
            .nodes
            .values()
            .map(|n| (n.id, n.control_addr.clone()))
            .collect();
        peer_addrs.insert(self.node_cfg.node_id, self.actual_peer_addr.clone());

        // Register peer address immediately so Raft replication starts as soon as node boots.
        self.peer_transport
            .upsert_peer(new_id, req.peer_addr.clone());

        let add_node = Command::AddNode {
            id: new_id,
            role: req.role,
            wg_pubkey: req.wg_pubkey,
            control_addr: req.peer_addr,
            labels: req.labels,
            capacity: req.capacity,
        };
        let effs1 = self.engine.step(NodeEvent::Propose(add_node));
        if let Err(e) = self.execute_effects(effs1) {
            return HttpResponse::error(500, format!("wal persist failed: {e}"));
        }

        let cfg_change = match req.role {
            NodeRole::Voter => ConfigChange::AddVoter(new_id),
            NodeRole::Worker => ConfigChange::AddLearner(new_id),
        };
        let effs2 = self.engine.step(NodeEvent::ProposeConfig(cfg_change));
        if let Err(e) = self.execute_effects(effs2) {
            return HttpResponse::error(500, format!("wal persist failed: {e}"));
        }

        let is_voter = req.role == NodeRole::Voter;
        HttpResponse::json(
            200,
            &JoinResponse {
                node_id: new_id,
                ca_pem: ca.cert_pem.clone(),
                ca_key: is_voter.then(|| ca.key_pem.clone()),
                join_token: is_voter.then(|| expected_token.clone()),
                node_cert,
                voters,
                learners,
                peer_addrs,
            },
        )
    }

    async fn handle_api(&mut self, req: HttpRequest) -> HttpResponse {
        let (path, query) = req
            .path
            .split_once('?')
            .unwrap_or((req.path.as_str(), ""));

        match (req.method.as_str(), path) {
            ("GET", "/v1/state") => {
                let table = derive_routes(&self.engine.state);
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
                        node_id: self.node_cfg.node_id,
                        is_leader: self.engine.is_leader(),
                        leader_id: self.engine.leader_id(),
                        term: self.engine.raft.current_term(),
                        applied_index: self.engine.applied_index(),
                        state: self.engine.state.clone(),
                        routes,
                    },
                )
            }
            ("POST", "/v1/join") => match serde_json::from_slice::<JoinRequest>(&req.body) {
                Ok(j) => self.handle_join(j),
                Err(e) => HttpResponse::error(400, format!("invalid JoinRequest: {e}")),
            },
            ("POST", "/v1/deploy") => match serde_json::from_slice::<ServiceSpec>(&req.body) {
                Ok(spec) => self.propose_or_forward(Command::DeployService { spec }),
                Err(e) => HttpResponse::error(400, format!("invalid ServiceSpec: {e}")),
            },
            ("POST", "/v1/rollback") => match serde_json::from_slice::<RollbackRequest>(&req.body) {
                Ok(body) => self.propose_or_forward(Command::RollbackService {
                    name: body.name,
                    target_generation: body.target_generation,
                }),
                Err(e) => HttpResponse::error(400, format!("invalid rollback request: {e}")),
            },
            ("DELETE", p) if p.starts_with("/v1/services/") => {
                let name = p.trim_start_matches("/v1/services/").to_string();
                self.propose_or_forward(Command::DeleteService {
                    name: ServiceName(name),
                })
            }
            ("PUT", p) if p.starts_with("/v1/secrets/") => {
                let name = p.trim_start_matches("/v1/secrets/").to_string();
                match serde_json::from_slice::<SetSecretRequest>(&req.body) {
                    Ok(body) => self.propose_or_forward(Command::SetSecret {
                        name: SecretName(name),
                        encrypted_blob: body.value,
                    }),
                    Err(e) => HttpResponse::error(400, format!("invalid secret body: {e}")),
                }
            }
            ("DELETE", p) if p.starts_with("/v1/secrets/") => {
                let name = p.trim_start_matches("/v1/secrets/").to_string();
                self.propose_or_forward(Command::DeleteSecret {
                    name: SecretName(name),
                })
            }
            ("POST", p) if p.starts_with("/v1/nodes/") && p.ends_with("/drain") => {
                let raw = p
                    .trim_start_matches("/v1/nodes/")
                    .trim_end_matches("/drain");
                let Ok(id) = raw.parse::<u64>() else {
                    return HttpResponse::error(400, "invalid node id");
                };
                self.propose_or_forward(Command::SetNodeStatus {
                    id: NodeId(id),
                    status: NodeStatus::Draining,
                })
            }
            ("POST", p) if p.starts_with("/v1/nodes/") && p.ends_with("/undrain") => {
                let raw = p
                    .trim_start_matches("/v1/nodes/")
                    .trim_end_matches("/undrain");
                let Ok(id) = raw.parse::<u64>() else {
                    return HttpResponse::error(400, "invalid node id");
                };
                self.propose_or_forward(Command::SetNodeStatus {
                    id: NodeId(id),
                    status: NodeStatus::Ready,
                })
            }
            ("GET", p) if p.starts_with("/v1/logs/") => {
                let svc = ServiceName(p.trim_start_matches("/v1/logs/").to_string());
                let lines: usize = query
                    .split('&')
                    .find_map(|kv| kv.strip_prefix("lines="))
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(100);
                let mut logs = BTreeMap::new();
                for alloc in self
                    .engine
                    .state
                    .allocs
                    .values()
                    .filter(|a| a.service == svc && a.node_id == self.node_cfg.node_id)
                {
                    if let Ok(text) = self.runtime.read_logs(alloc.id, lines).await {
                        logs.insert(alloc.id, text);
                    }
                }
                HttpResponse::json(200, &LogsResponse { service: svc, logs })
            }
            _ => HttpResponse::error(404, format!("unknown route: {} {}", req.method, req.path)),
        }
    }
}

async fn run_loop(
    mut ctx: DaemonCtx,
    mut api_rx: mpsc::Receiver<ApiCall>,
    mut peer_rx: mpsc::Receiver<PeerFrame>,
    mut internal_cmd_rx: mpsc::Receiver<Command>,
    mut cert_done_rx: mpsc::Receiver<(Domain, io::Result<alakir_core::types::TlsCert>)>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> io::Result<()> {
    let mut tick_interval = tokio::time::interval(Duration::from_millis(50));
    let mut reconcile_counter: u64 = 0;

    // Sync WireGuard + ingress right away if we loaded persisted state.
    ctx.sync_peers_and_wg();

    loop {
        tokio::select! {
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
            }
            _ = tick_interval.tick() => {
                let now = now_ms();
                let effects = ctx.engine.step(NodeEvent::Tick { now_ms: now });
                let state_updated = ctx.execute_effects(effects)?;

                // Auto-register self on a freshly bootstrapped cluster.
                if ctx.engine.is_leader() && !ctx.engine.state.nodes.contains_key(&ctx.node_cfg.node_id) {
                    let add_self = Command::AddNode {
                        id: ctx.node_cfg.node_id,
                        role: ctx.node_cfg.role,
                        wg_pubkey: ctx.node_cfg.wg_pubkey.clone(),
                        control_addr: ctx.actual_peer_addr.clone(),
                        labels: ctx.node_cfg.labels.clone(),
                        capacity: detect_host_capacity(),
                    };
                    let effs = ctx.engine.step(NodeEvent::Propose(add_self));
                    let _ = ctx.execute_effects(effs)?;
                }

                reconcile_counter += 1;
                if state_updated || reconcile_counter.is_multiple_of(4) {
                    ctx.reconcile_local_runtime(now).await?;
                    ctx.maybe_trigger_cert_issuance(now);
                }
            }
            Some(cmd) = internal_cmd_rx.recv() => {
                if ctx.engine.is_leader() {
                    let effs = ctx.engine.step(NodeEvent::Propose(cmd));
                    let _ = ctx.execute_effects(effs)?;
                }
            }
            Some((domain, res)) = cert_done_rx.recv() => {
                ctx.cert_inflight.remove(&domain);
                if let Ok(cert) = res && ctx.engine.is_leader() {
                    let effs = ctx.engine.step(NodeEvent::Propose(Command::SetCert { cert }));
                    let _ = ctx.execute_effects(effs)?;
                }
            }
            Some(frame) = peer_rx.recv() => {
                let now = now_ms();
                match frame {
                    PeerFrame::Raft { from, msg } => {
                        let effects = ctx.engine.step(NodeEvent::RaftMessage {
                            from,
                            msg: *msg,
                            now_ms: now,
                        });
                        if ctx.execute_effects(effects)? {
                            ctx.reconcile_local_runtime(now).await?;
                        }
                    }
                    PeerFrame::Heartbeat { report } => {
                        let effects = ctx.engine.step(NodeEvent::Heartbeat {
                            report,
                            now_ms: now,
                        });
                        let _ = ctx.execute_effects(effects)?;
                    }
                    PeerFrame::ForwardCommand { cmd } => {
                        if ctx.engine.is_leader() {
                            let effects = ctx.engine.step(NodeEvent::Propose(*cmd));
                            let _ = ctx.execute_effects(effects)?;
                        }
                    }
                }
            }
            Some(call) = api_rx.recv() => {
                let resp = ctx.handle_api(call.req).await;
                let _ = call.reply.send(resp);
            }
        }
    }
    Ok(())
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
