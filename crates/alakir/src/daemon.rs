use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use alakir_core::cron::CronSchedule;
use alakir_core::diff::{
    UnitAction, WgAction, derive_routes, derive_service_map, diff_units, diff_wg,
};
use alakir_core::engine::{EngineConfig, NodeEffect, NodeEngine, NodeEvent};
use alakir_core::raft::{ConfigChange, LogPayload, MembershipConfig};
use alakir_core::state::{Command, CommandOutcome};
use alakir_core::types::{
    AllocDesired, AllocId, AllocKind, AllocObserved, CronJob, CronName, Domain, JobSpec,
    JobTrigger, NodeId, NodeReport, NodeRole, NodeStatus, SecretName, ServiceName, ServiceSpec,
    TlsCert, WgIp,
};
use serde::de::DeserializeOwned;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot, watch};

pub use crate::api::{
    JoinRequest, JoinResponse, KvCasRequest, LeaseAcquireRequest, LeaseReleaseRequest,
    LeaseRenewRequest, LogsResponse, MetricsResponse, RollbackRequest, RouteView, SetSecretRequest,
    StateResponse, UpsertCronRequest,
};
use crate::config::NodeConfig;
use crate::crypto::SecretKey;
use crate::discovery::{DiscoveryConfig, DiscoveryHandle, DiscoverySnapshot, spawn_discovery};
use crate::http::{HttpRequest, HttpResponse, read_http_request, write_http_response};
use crate::ingress::IngressConfig;
use crate::ingress::proxy::spawn_ingress;
use crate::ingress::router::{IngressSnapshot, domains_needing_cert};
use crate::ingress::tls::{CertIssuer, ClusterCertResolver, DEFAULT_RENEW_BEFORE_MS};
use crate::peer::{PeerFrame, PeerTransport};
use crate::runtime::{UnitRuntime, UnitState, collect_host_metrics, detect_host_capacity};
use crate::tls::{
    ClusterCa, NodeCert, build_mtls_client_config, build_mtls_server_config, load_ca_cert,
};
use crate::wal::WalStore;
use crate::wg::{WgKeypair, WgRuntime};

struct ApiCall {
    req: HttpRequest,
    reply: oneshot::Sender<HttpResponse>,
}

enum InternalEvent {
    Propose(Box<Command>),
    CertIssued(Domain, io::Result<TlsCert>),
}

pub struct DaemonHandle {
    pub api_addr: SocketAddr,
    pub peer_addr: SocketAddr,
    pub ingress_http_addr: Option<SocketAddr>,
    pub ingress_https_addr: Option<SocketAddr>,
    pub discovery: DiscoveryHandle,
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
    spawn_daemon_full(
        data_dir,
        runtime,
        wg_runtime,
        engine_cfg,
        IngressConfig::default(),
        DiscoveryConfig::default(),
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
    spawn_daemon_full(
        data_dir,
        runtime,
        wg_runtime,
        engine_cfg,
        ingress_cfg,
        DiscoveryConfig::default(),
    )
    .await
}

pub async fn spawn_daemon_full(
    data_dir: impl AsRef<Path>,
    runtime: Arc<dyn UnitRuntime>,
    wg_runtime: Arc<dyn WgRuntime>,
    engine_cfg: EngineConfig,
    ingress_cfg: IngressConfig,
    discovery_cfg: DiscoveryConfig,
) -> io::Result<DaemonHandle> {
    let data_dir: PathBuf = data_dir.as_ref().to_path_buf();
    let node_cfg = NodeConfig::load(&data_dir)?;
    let ca_pem = load_ca_cert(&data_dir)?;
    let cluster_ca = ClusterCa::load_from_dir(&data_dir)?;
    let node_cert = NodeCert::load_from_dir(&data_dir)?;
    let wg_privkey = WgKeypair::load_privkey(&data_dir)?;
    let secret_key = SecretKey::load_from_dir(&data_dir)?;

    let membership = MembershipConfig::with_learners(
        node_cfg.initial_voters.iter().copied(),
        node_cfg.initial_learners.iter().copied(),
    );
    let seed = now_ms() ^ (node_cfg.node_id.0.wrapping_mul(0x9e37_79b9));

    // Voters persist Raft WAL to disk; Workers are stateless Raft Learners in memory.
    let mut wal_peers: Vec<(NodeId, String)> = Vec::new();
    let (wal, engine) = if node_cfg.role == NodeRole::Voter {
        let (wal, loaded) = WalStore::open(&data_dir)?;
        for entry in &loaded.entries {
            if let LogPayload::Command(Command::AddNode {
                id, control_addr, ..
            }) = &entry.payload
            {
                wal_peers.push((*id, control_addr.clone()));
            }
        }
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
    // If peer_addr is a DNS hostname (e.g. `n1:7401`), bind `0.0.0.0:<port>` and advertise
    // the stable hostname rather than an ephemeral container IP.
    let (peer_bind_addr, advertised_peer_override) =
        if node_cfg.peer_addr.parse::<SocketAddr>().is_ok() {
            (node_cfg.peer_addr.clone(), None)
        } else if let Some((_, port_str)) = node_cfg.peer_addr.rsplit_once(':')
            && let Ok(port) = port_str.parse::<u16>()
        {
            (format!("0.0.0.0:{port}"), Some(node_cfg.peer_addr.clone()))
        } else {
            (node_cfg.peer_addr.clone(), None)
        };
    let (peer_in_tx, peer_in_rx) = mpsc::channel::<PeerFrame>(256);
    let server_tls = build_mtls_server_config(&ca_pem, &node_cert)?;
    let client_tls = build_mtls_client_config(&ca_pem, &node_cert)?;
    let (mut peer_transport, peer_addr) = PeerTransport::bind(
        &peer_bind_addr,
        server_tls,
        client_tls,
        peer_in_tx,
        shutdown_rx.clone(),
    )
    .await?;
    let actual_peer_addr = advertised_peer_override.unwrap_or_else(|| peer_addr.to_string());

    // Seed known peer addresses from node.json, persisted snapshot state, and uncompacted WAL entries
    // so rebooted nodes immediately know every voter's mTLS address before commit_index advances.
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
    for (pid, addr) in wal_peers {
        if pid != node_cfg.node_id {
            peer_transport.upsert_peer(pid, addr);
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
    cert_resolver.sync_from_state(&engine.state.certs, Some(&secret_key));
    let ingress_addrs = spawn_ingress(
        &ingress_cfg,
        ingress_rx,
        cert_resolver.clone(),
        shutdown_rx.clone(),
    )
    .await?;

    // Spawn embedded <service>.alakir UDP DNS & L4 TCP VIP forwarder if configured.
    let initial_disc = Arc::new(DiscoverySnapshot::from_state(&engine.state));
    let (discovery_tx, discovery_rx) = watch::channel(initial_disc);
    let discovery = spawn_discovery(&discovery_cfg, discovery_rx, shutdown_rx.clone()).await?;

    let (internal_tx, internal_rx) = mpsc::channel::<InternalEvent>(64);

    let ctx = DaemonCtx {
        node_cfg,
        actual_peer_addr,
        cluster_ca,
        secret_key,
        wg_privkey,
        wg_configured_ip: None,
        engine,
        wal,
        peer_transport,
        runtime,
        wg_runtime,
        ingress_tx,
        discovery_tx,
        cert_resolver,
        cert_issuer: ingress_cfg.cert_issuer,
        cert_inflight: BTreeSet::new(),
        probe_states: BTreeMap::new(),
        pending_commits: Vec::new(),
        pending_reads: Vec::new(),
        next_read_id: 1,
        internal_tx,
    };

    let task = tokio::spawn(run_loop(
        ctx,
        api_rx,
        peer_in_rx,
        internal_rx,
        shutdown_rx,
    ));

    Ok(DaemonHandle {
        api_addr,
        peer_addr,
        ingress_http_addr: ingress_addrs.http_addr,
        ingress_https_addr: ingress_addrs.https_addr,
        discovery,
        shutdown_tx,
        task,
    })
}

/// Grace window for a newly launched unit to bind its socket and pass health checks.
const STARTUP_GRACE_MS: u64 = 15_000;
/// Grace window for a previously healthy unit to recover (e.g., systemd RestartUSec=1s)
/// before the cluster scheduler terminates and replaces the allocation.
const FAILURE_GRACE_MS: u64 = 3_000;

struct ProbeState {
    started_at_ms: u64,
    ever_healthy: bool,
    first_fail_ms: Option<u64>,
}

impl ProbeState {
    fn new(now: u64) -> Self {
        Self {
            started_at_ms: now,
            ever_healthy: false,
            first_fail_ms: None,
        }
    }

    /// Keep reporting `Starting` during startup or transient systemd restart grace windows
    /// before escalating to `terminal` (`Unhealthy` or `Stopped`).
    fn eval_failure(&mut self, now: u64, terminal: AllocObserved) -> AllocObserved {
        if !self.ever_healthy {
            if now.saturating_sub(self.started_at_ms) < STARTUP_GRACE_MS {
                return AllocObserved::Starting;
            }
        } else {
            let since = *self.first_fail_ms.get_or_insert(now);
            if now.saturating_sub(since) < FAILURE_GRACE_MS {
                return AllocObserved::Starting;
            }
        }
        terminal
    }
}

struct PendingCommit {
    log_index: u64,
    proposed_term: u64,
    deadline_ms: u64,
    reply: oneshot::Sender<HttpResponse>,
}

enum ReadTarget {
    Kv(String),
    Lease(String),
}

struct PendingRead {
    read_id: u64,
    read_term: u64,
    ready_index: Option<u64>,
    deadline_ms: u64,
    target: ReadTarget,
    reply: oneshot::Sender<HttpResponse>,
}

struct DaemonCtx {
    node_cfg: NodeConfig,
    actual_peer_addr: String,
    cluster_ca: Option<ClusterCa>,
    secret_key: SecretKey,
    wg_privkey: String,
    wg_configured_ip: Option<WgIp>,
    engine: NodeEngine,
    wal: Option<WalStore>,
    peer_transport: PeerTransport,
    runtime: Arc<dyn UnitRuntime>,
    wg_runtime: Arc<dyn WgRuntime>,
    ingress_tx: watch::Sender<Arc<IngressSnapshot>>,
    discovery_tx: watch::Sender<Arc<DiscoverySnapshot>>,
    cert_resolver: Arc<ClusterCertResolver>,
    cert_issuer: Option<Arc<dyn CertIssuer>>,
    cert_inflight: BTreeSet<Domain>,
    probe_states: BTreeMap<AllocId, ProbeState>,
    pending_commits: Vec<PendingCommit>,
    pending_reads: Vec<PendingRead>,
    next_read_id: u64,
    internal_tx: mpsc::Sender<InternalEvent>,
}

impl DaemonCtx {
    fn step(&mut self, event: NodeEvent) -> io::Result<bool> {
        let effects = self.engine.step(event);
        self.execute_effects(effects)
    }

    fn execute_effects(&mut self, effects: Vec<NodeEffect>) -> io::Result<bool> {
        let mut state_updated = false;
        let my_id = self.node_cfg.node_id;
        for eff in effects {
            match eff {
                NodeEffect::Persist(p) => {
                    if let Some(wal) = self.wal.as_mut() {
                        wal.apply(&p)?;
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
                NodeEffect::ReadReady {
                    read_id,
                    read_index,
                } => {
                    if let Some(pr) = self.pending_reads.iter_mut().find(|r| r.read_id == read_id) {
                        pr.ready_index = Some(read_index);
                    }
                }
            }
        }
        if state_updated {
            self.sync_peers_and_wg();
        }
        if !self.pending_commits.is_empty() || !self.pending_reads.is_empty() {
            let now = now_ms();
            self.resolve_pending_commits(now);
            self.resolve_pending_reads(now);
        }
        Ok(state_updated)
    }

    fn resolve_pending_commits(&mut self, now: u64) {
        if self.pending_commits.is_empty() {
            return;
        }
        let applied = self.engine.applied_index();
        let is_leader = self.engine.is_leader();
        let current_term = self.engine.raft.current_term();
        let mut remaining = Vec::new();
        for p in self.pending_commits.drain(..) {
            // Check leadership + term BEFORE applied_index so a deposed leader that applies
            // another leader's entry at the same log_index NEVER returns that entry's outcome!
            if !is_leader || current_term != p.proposed_term {
                let _ = p.reply.send(HttpResponse::error(
                    503,
                    "leadership lost before commit",
                ));
            } else if applied >= p.log_index {
                let resp = match self.engine.applied_result(p.log_index) {
                    Some(outcome) => outcome_to_response(outcome),
                    None => HttpResponse::error(500, "commit outcome evicted"),
                };
                let _ = p.reply.send(resp);
            } else if now >= p.deadline_ms {
                let _ = p.reply.send(HttpResponse::error(
                    504,
                    "timed out waiting for Raft commit",
                ));
            } else {
                remaining.push(p);
            }
        }
        self.pending_commits = remaining;
    }

    fn resolve_pending_reads(&mut self, now: u64) {
        if self.pending_reads.is_empty() {
            return;
        }
        let applied = self.engine.applied_index();
        let is_leader = self.engine.is_leader();
        let current_term = self.engine.raft.current_term();
        let mut remaining = Vec::new();
        for p in self.pending_reads.drain(..) {
            if !is_leader || current_term != p.read_term {
                let _ = p.reply.send(HttpResponse::error(
                    503,
                    "leadership lost during linearizable read",
                ));
            } else if p.ready_index.is_some_and(|idx| applied >= idx) {
                let resp = match &p.target {
                    ReadTarget::Kv(key) => match self.engine.state.kv.get(key) {
                        Some(entry) => HttpResponse::json(200, entry),
                        None => HttpResponse::error(404, format!("kv key not found: {key}")),
                    },
                    ReadTarget::Lease(name) => match self.engine.state.leases.get(name) {
                        Some(lease) => HttpResponse::json(200, lease),
                        None => HttpResponse::error(404, format!("lease not found: {name}")),
                    },
                };
                let _ = p.reply.send(resp);
            } else if now >= p.deadline_ms {
                let _ = p.reply.send(HttpResponse::error(
                    504,
                    "timed out waiting for quorum read confirmation",
                ));
            } else {
                remaining.push(p);
            }
        }
        self.pending_reads = remaining;
    }

    fn read_linearizable(&mut self, target: ReadTarget, reply: oneshot::Sender<HttpResponse>) {
        if !self.engine.raft.can_serve_linearizable_read() {
            let _ = reply.send(HttpResponse::error(
                503,
                format!(
                    "not leader or term not yet committed (leader_id={:?}); retry against leader",
                    self.engine.leader_id()
                ),
            ));
            return;
        }
        let read_id = self.next_read_id;
        self.next_read_id = self.next_read_id.wrapping_add(1);
        let read_term = self.engine.raft.current_term();
        self.pending_reads.push(PendingRead {
            read_id,
            read_term,
            ready_index: None,
            deadline_ms: now_ms().saturating_add(3_000),
            target,
            reply,
        });
        if let Err(e) = self.step(NodeEvent::ReadIndex(read_id))
            && let Some(pos) = self.pending_reads.iter().position(|r| r.read_id == read_id)
        {
            let pr = self.pending_reads.remove(pos);
            let _ = pr.reply.send(HttpResponse::error(
                500,
                format!("linearizable read failed: {e}"),
            ));
        }
    }

    fn propose_linearizable(&mut self, cmd: Command, reply: oneshot::Sender<HttpResponse>) {
        if !self.engine.is_leader() {
            let _ = reply.send(HttpResponse::error(
                503,
                format!(
                    "not leader (leader_id={:?}); retry against leader",
                    self.engine.leader_id()
                ),
            ));
            return;
        }
        let proposed_term = self.engine.raft.current_term();
        if let Err(e) = self.step(NodeEvent::Propose(cmd)) {
            let _ = reply.send(HttpResponse::error(500, format!("wal persist failed: {e}")));
            return;
        }
        let target_index = self.engine.raft.last_log_index();
        if !self.engine.is_leader() || self.engine.raft.current_term() != proposed_term {
            let _ = reply.send(HttpResponse::error(503, "leadership lost before commit"));
        } else if self.engine.applied_index() >= target_index {
            let resp = match self.engine.applied_result(target_index) {
                Some(outcome) => outcome_to_response(outcome),
                None => HttpResponse::error(500, "commit outcome missing"),
            };
            let _ = reply.send(resp);
        } else {
            self.pending_commits.push(PendingCommit {
                log_index: target_index,
                proposed_term,
                deadline_ms: now_ms().saturating_add(5_000),
                reply,
            });
        }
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

        // 2. Publish fresh atomic IngressSnapshot + DiscoverySnapshot + SNI certs from Raft state.
        let _ = self
            .ingress_tx
            .send(Arc::new(IngressSnapshot::from_state(&self.engine.state)));
        let _ = self
            .discovery_tx
            .send(Arc::new(DiscoverySnapshot::from_state(&self.engine.state)));
        self.cert_resolver
            .sync_from_state(&self.engine.state.certs, Some(&self.secret_key));

        // 3. Ensure WireGuard interface and reconcile peers statelessly via diff_wg.
        if let Some(me) = self.engine.state.nodes.get(&my_id) {
            if self.wg_configured_ip != Some(me.wg_ip) {
                match self
                    .wg_runtime
                    .ensure_interface(me.wg_ip, self.node_cfg.wg_port, &self.wg_privkey)
                {
                    Ok(()) => self.wg_configured_ip = Some(me.wg_ip),
                    Err(e) => eprintln!("alakir: wg ensure_interface failed: {e}"),
                }
            }
            match self.wg_runtime.list_peers() {
                Ok(local_peers) => {
                    for action in
                        diff_wg(&self.engine.state, my_id, self.node_cfg.wg_port, &local_peers)
                    {
                        match action {
                            WgAction::UpsertPeer(p) => {
                                if let Err(e) = self.wg_runtime.upsert_peer(&p) {
                                    eprintln!("alakir: wg upsert_peer failed: {e}");
                                }
                            }
                            WgAction::RemovePeer(k) => {
                                if let Err(e) = self.wg_runtime.remove_peer(&k) {
                                    eprintln!("alakir: wg remove_peer failed: {e}");
                                }
                            }
                        }
                    }
                }
                Err(e) => eprintln!("alakir: wg list_peers failed: {e}"),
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
            let internal_tx = self.internal_tx.clone();
            tokio::spawn(async move {
                let (cmd_tx, mut cmd_rx) = mpsc::channel(8);
                let fwd_tx = internal_tx.clone();
                let fwd = tokio::spawn(async move {
                    while let Some(cmd) = cmd_rx.recv().await {
                        let _ = fwd_tx.send(InternalEvent::Propose(Box::new(cmd))).await;
                    }
                });
                let res = issuer.issue(&domain, now, cmd_tx).await;
                let _ = fwd.await;
                let _ = internal_tx.send(InternalEvent::CertIssued(domain, res)).await;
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
                    let needed = alloc
                        .spec
                        .secrets
                        .iter()
                        .chain(alloc.spec.secret_env.values());
                    let mut decrypt_err = None;
                    for name in needed {
                        if secrets.contains_key(name) {
                            continue;
                        }
                        if let Some(entry) = self.engine.state.secrets.get(name) {
                            let aad = format!("secret:{}", name.0);
                            match self.secret_key.decrypt(aad.as_bytes(), &entry.ciphertext) {
                                Ok(plain) => {
                                    secrets.insert(name.clone(), plain);
                                }
                                Err(e) => {
                                    decrypt_err = Some(format!("decrypt secret {}: {e}", name.0));
                                    break;
                                }
                            }
                        }
                    }
                    if let Some(err) = decrypt_err {
                        eprintln!("alakir: alloc {} secret decrypt failed: {err}", alloc.id.0);
                        failed_starts.insert(alloc.id, err);
                    } else if let Err(e) = self.runtime.start_unit(&alloc, &secrets, &bind_host).await
                    {
                        eprintln!("alakir: alloc {} start_unit failed: {e}", alloc.id.0);
                        failed_starts.insert(alloc.id, e.to_string());
                    } else {
                        self.probe_states.insert(alloc.id, ProbeState::new(now));
                    }
                }
                UnitAction::StopAndClean(id) => {
                    let _ = self.runtime.stop_unit(id).await;
                    self.probe_states.remove(&id);
                    stopped_now.insert(id);
                }
            }
        }

        let updated_units = self.runtime.list_units().await?;
        self.probe_states
            .retain(|id, _| self.engine.state.allocs.contains_key(id));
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
                        let status = if matches!(alloc.kind, AllocKind::OneShot { .. }) {
                            // One-shots don't expose a listening port; wait for exit 0 -> Succeeded or Failed.
                            AllocObserved::Starting
                        } else {
                            let ps = self
                                .probe_states
                                .entry(*id)
                                .or_insert_with(|| ProbeState::new(now));
                            match self.runtime.probe_unit(alloc, &bind_host).await {
                                Ok(()) => {
                                    ps.ever_healthy = true;
                                    ps.first_fail_ms = None;
                                    AllocObserved::Healthy
                                }
                                Err(e) => ps.eval_failure(now, AllocObserved::Unhealthy(e)),
                            }
                        };
                        observed.insert(*id, status);
                    }
                }
                UnitState::Succeeded => {
                    observed.insert(*id, AllocObserved::Succeeded);
                }
                UnitState::Failed(msg) => {
                    observed.insert(*id, AllocObserved::Unhealthy(msg.clone()));
                }
                UnitState::Inactive => {
                    let is_run = self
                        .engine
                        .state
                        .allocs
                        .get(id)
                        .is_some_and(|a| a.desired == AllocDesired::Run);
                    let status = if is_run {
                        let ps = self
                            .probe_states
                            .entry(*id)
                            .or_insert_with(|| ProbeState::new(now));
                        ps.eval_failure(now, AllocObserved::Stopped)
                    } else {
                        AllocObserved::Stopped
                    };
                    observed.insert(*id, status);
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
            let _ = self.step(NodeEvent::Heartbeat {
                report,
                now_ms: now,
            })?;
        } else if let Some(leader) = self.engine.leader_id() {
            self.peer_transport
                .send(leader, &PeerFrame::Heartbeat { report });
        }

        Ok(())
    }

    fn propose_or_forward(&mut self, cmd: Command) -> HttpResponse {
        if self.engine.is_leader() {
            match self.step(NodeEvent::Propose(cmd)) {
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
        if let Err(e) = self.step(NodeEvent::Propose(add_node)) {
            return HttpResponse::error(500, format!("wal persist failed: {e}"));
        }

        let cfg_change = match req.role {
            NodeRole::Voter => ConfigChange::AddVoter(new_id),
            NodeRole::Worker => ConfigChange::AddLearner(new_id),
        };
        if let Err(e) = self.step(NodeEvent::ProposeConfig(cfg_change)) {
            return HttpResponse::error(500, format!("wal persist failed: {e}"));
        }

        let is_voter = req.role == NodeRole::Voter;
        HttpResponse::json(
            200,
            &JoinResponse {
                node_id: new_id,
                ca_pem: ca.cert_pem,
                ca_key: is_voter.then_some(ca.key_pem),
                join_token: is_voter.then_some(expected_token),
                api_token: self.node_cfg.api_token.clone(),
                secrets_key_b64: self.secret_key.to_b64(),
                node_cert,
                voters,
                learners,
                peer_addrs,
            },
        )
    }

    async fn handle_api(&mut self, req: HttpRequest, reply: oneshot::Sender<HttpResponse>) {
        let (path, query) = req
            .path
            .split_once('?')
            .unwrap_or((req.path.as_str(), ""));
        let segs: Vec<&str> = path.trim_matches('/').split('/').collect();

        // Enforce Bearer API token on all /v1/* endpoints except /v1/join (which verifies join_token).
        let is_join = req.method == "POST" && segs.as_slice() == ["v1", "join"];
        if segs.first() == Some(&"v1")
            && !is_join
            && let Some(expected) = &self.node_cfg.api_token
            && req.auth_token.as_deref() != Some(expected.as_str())
        {
            let _ = reply.send(HttpResponse::error(
                401,
                "unauthorized: missing or invalid bearer token",
            ));
            return;
        }

        // Linearizable Chubby endpoints (await exact Raft commit before replying!).
        if segs.len() >= 3 && segs[0] == "v1" && segs[1] == "kv" {
            let key = segs[2..].join("/");
            match req.method.as_str() {
                "GET" => {
                    self.read_linearizable(ReadTarget::Kv(key), reply);
                }
                "PUT" => match parse_json::<KvCasRequest>(&req.body, "KvCasRequest") {
                    Ok(body) => self.propose_linearizable(
                        Command::KvCas {
                            key,
                            expected_version: body.expected_version,
                            value: body.value,
                            now_ms: now_ms(),
                        },
                        reply,
                    ),
                    Err(resp) => {
                        let _ = reply.send(resp);
                    }
                },
                "DELETE" => {
                    let expected_version = query
                        .split('&')
                        .find_map(|kv| kv.strip_prefix("expected_version="))
                        .and_then(|v| v.parse::<u64>().ok());
                    self.propose_linearizable(
                        Command::KvDelete {
                            key,
                            expected_version,
                        },
                        reply,
                    );
                }
                _ => {
                    let _ = reply.send(HttpResponse::error(405, "method not allowed"));
                }
            }
            return;
        }

        if segs.len() >= 3 && segs[0] == "v1" && segs[1] == "leases" {
            match (req.method.as_str(), segs.as_slice()) {
                ("POST", ["v1", "leases", "acquire"]) => {
                    match parse_json::<LeaseAcquireRequest>(&req.body, "LeaseAcquireRequest") {
                        Ok(b) => self.propose_linearizable(
                            Command::AcquireLease {
                                name: b.name,
                                holder: b.holder,
                                ttl_ms: b.ttl_ms,
                                now_ms: now_ms(),
                            },
                            reply,
                        ),
                        Err(resp) => {
                            let _ = reply.send(resp);
                        }
                    }
                }
                ("POST", ["v1", "leases", "renew"]) => {
                    match parse_json::<LeaseRenewRequest>(&req.body, "LeaseRenewRequest") {
                        Ok(b) => self.propose_linearizable(
                            Command::RenewLease {
                                name: b.name,
                                holder: b.holder,
                                fence_token: b.fence_token,
                                ttl_ms: b.ttl_ms,
                                now_ms: now_ms(),
                            },
                            reply,
                        ),
                        Err(resp) => {
                            let _ = reply.send(resp);
                        }
                    }
                }
                ("POST", ["v1", "leases", "release"]) => {
                    match parse_json::<LeaseReleaseRequest>(&req.body, "LeaseReleaseRequest") {
                        Ok(b) => self.propose_linearizable(
                            Command::ReleaseLease {
                                name: b.name,
                                holder: b.holder,
                                fence_token: b.fence_token,
                            },
                            reply,
                        ),
                        Err(resp) => {
                            let _ = reply.send(resp);
                        }
                    }
                }
                ("GET", _) => {
                    let name = segs[2..].join("/");
                    self.read_linearizable(ReadTarget::Lease(name), reply);
                }
                _ => {
                    let _ = reply.send(HttpResponse::error(405, "method not allowed"));
                }
            }
            return;
        }

        let resp = match (req.method.as_str(), segs.as_slice()) {
            ("GET", [""] | ["ui"]) => HttpResponse::html(200, include_str!("ui.html")),
            ("HEAD", [""] | ["ui"]) => HttpResponse::html(200, ""),
            ("GET", ["v1", "metrics"]) => {
                let mut allocs = BTreeMap::new();
                for alloc in self
                    .engine
                    .state
                    .allocs
                    .values()
                    .filter(|a| a.node_id == self.node_cfg.node_id)
                {
                    if let Ok(Some(m)) = self.runtime.unit_metrics(alloc.id).await {
                        allocs.insert(alloc.id, m);
                    }
                }
                HttpResponse::json(
                    200,
                    &MetricsResponse {
                        node_id: self.node_cfg.node_id,
                        timestamp_ms: now_ms(),
                        host: collect_host_metrics(),
                        allocs,
                    },
                )
            }
            ("GET", ["v1", "state"]) => {
                let routes = derive_routes(&self.engine.state)
                    .routes
                    .into_iter()
                    .map(|((host, path_prefix), backends)| RouteView {
                        host,
                        path_prefix,
                        backends,
                    })
                    .collect();
                let service_endpoints = derive_service_map(&self.engine.state);
                HttpResponse::json(
                    200,
                    &StateResponse {
                        node_id: self.node_cfg.node_id,
                        is_leader: self.engine.is_leader(),
                        leader_ready: self.engine.raft.can_serve_linearizable_read()
                            && self.engine.applied_index() >= self.engine.raft.commit_index(),
                        leader_id: self.engine.leader_id(),
                        term: self.engine.raft.current_term(),
                        applied_index: self.engine.applied_index(),
                        state: self.engine.state.clone(),
                        routes,
                        service_endpoints,
                    },
                )
            }
            ("POST", ["v1", "join"]) => match parse_json::<JoinRequest>(&req.body, "JoinRequest") {
                Ok(j) => self.handle_join(j),
                Err(resp) => resp,
            },
            ("POST", ["v1", "deploy"]) => {
                match parse_json::<ServiceSpec>(&req.body, "ServiceSpec") {
                    Ok(spec) => self.propose_or_forward(Command::DeployService { spec }),
                    Err(resp) => resp,
                }
            }
            ("POST", ["v1", "rollback"]) => {
                match parse_json::<RollbackRequest>(&req.body, "rollback request") {
                    Ok(body) => self.propose_or_forward(Command::RollbackService {
                        name: body.name,
                        target_generation: body.target_generation,
                    }),
                    Err(resp) => resp,
                }
            }
            ("DELETE", ["v1", "services", name]) => {
                self.propose_or_forward(Command::DeleteService {
                    name: ServiceName((*name).to_string()),
                })
            }
            ("PUT", ["v1", "secrets", name]) => {
                match parse_json::<SetSecretRequest>(&req.body, "secret body") {
                    Ok(body) => {
                        let aad = format!("secret:{name}");
                        match self.secret_key.encrypt(aad.as_bytes(), &body.value) {
                            Ok(encrypted_blob) => self.propose_or_forward(Command::SetSecret {
                                name: SecretName((*name).to_string()),
                                encrypted_blob,
                            }),
                            Err(e) => HttpResponse::error(500, format!("encrypt failed: {e}")),
                        }
                    }
                    Err(resp) => resp,
                }
            }
            ("DELETE", ["v1", "secrets", name]) => {
                self.propose_or_forward(Command::DeleteSecret {
                    name: SecretName((*name).to_string()),
                })
            }
            ("POST", ["v1", "jobs"]) => match parse_json::<JobSpec>(&req.body, "JobSpec") {
                Ok(spec) => self.propose_or_forward(Command::RunJob {
                    spec,
                    trigger: JobTrigger::Manual,
                    now_ms: now_ms(),
                }),
                Err(resp) => resp,
            },
            ("PUT", ["v1", "crons", name]) => {
                match parse_json::<UpsertCronRequest>(&req.body, "UpsertCronRequest") {
                    Ok(body) => match CronSchedule::parse(&body.schedule) {
                        Err(e) => HttpResponse::error(400, format!("invalid cron schedule: {e}")),
                        Ok(_) => self.propose_or_forward(Command::UpsertCron {
                            cron: CronJob {
                                name: CronName((*name).to_string()),
                                schedule: body.schedule,
                                job: body.job,
                                concurrency: body.concurrency,
                                paused: body.paused,
                                created_at_ms: now_ms(),
                                last_scheduled_slot_ms: None,
                            },
                        }),
                    },
                    Err(resp) => resp,
                }
            }
            ("DELETE", ["v1", "crons", name]) => {
                self.propose_or_forward(Command::DeleteCron {
                    name: CronName((*name).to_string()),
                })
            }
            ("POST", ["v1", "nodes", raw_id, action @ ("drain" | "undrain")]) => {
                match raw_id.parse::<u64>() {
                    Err(_) => HttpResponse::error(400, "invalid node id"),
                    Ok(id) => {
                        let status = if *action == "drain" {
                            NodeStatus::Draining
                        } else {
                            NodeStatus::Ready
                        };
                        self.propose_or_forward(Command::SetNodeStatus {
                            id: NodeId(id),
                            status,
                        })
                    }
                }
            }
            ("GET", ["v1", "logs", service]) => {
                let svc = ServiceName((*service).to_string());
                let lines: usize = query
                    .split('&')
                    .find_map(|kv| kv.strip_prefix("lines="))
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(100);
                let alloc_filter: Option<AllocId> = query
                    .split('&')
                    .find_map(|kv| kv.strip_prefix("alloc="))
                    .and_then(|v| v.parse::<u64>().ok())
                    .map(AllocId);
                let mut logs = BTreeMap::new();
                for alloc in self.engine.state.allocs.values().filter(|a| {
                    a.service == svc
                        && a.node_id == self.node_cfg.node_id
                        && alloc_filter.is_none_or(|f| f == a.id)
                }) {
                    if let Ok(text) = self.runtime.read_logs(alloc.id, lines).await {
                        logs.insert(alloc.id, text);
                    }
                }
                HttpResponse::json(200, &LogsResponse { service: svc, logs })
            }
            _ => HttpResponse::error(404, format!("unknown route: {} {}", req.method, req.path)),
        };
        let _ = reply.send(resp);
    }
}

fn outcome_to_response(outcome: &CommandOutcome) -> HttpResponse {
    match outcome {
        CommandOutcome::Ok => HttpResponse::json(200, &serde_json::json!({ "ok": true })),
        CommandOutcome::Kv(entry) => HttpResponse::json(200, entry),
        CommandOutcome::Lease(lease) => HttpResponse::json(200, lease),
        CommandOutcome::Conflict => {
            HttpResponse::error(409, "conflict: CAS version or lease precondition failed")
        }
    }
}

fn parse_json<T: DeserializeOwned>(body: &[u8], label: &str) -> Result<T, HttpResponse> {
    serde_json::from_slice(body)
        .map_err(|e| HttpResponse::error(400, format!("invalid {label}: {e}")))
}

async fn run_loop(
    mut ctx: DaemonCtx,
    mut api_rx: mpsc::Receiver<ApiCall>,
    mut peer_rx: mpsc::Receiver<PeerFrame>,
    mut internal_rx: mpsc::Receiver<InternalEvent>,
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
                let state_updated = ctx.step(NodeEvent::Tick { now_ms: now })?;
                ctx.resolve_pending_commits(now);
                ctx.resolve_pending_reads(now);

                // Auto-register self on a freshly bootstrapped cluster once prior WAL entries have replayed.
                if ctx.engine.raft.can_serve_linearizable_read()
                    && ctx.engine.applied_index() >= ctx.engine.raft.commit_index()
                    && !ctx.engine.state.nodes.contains_key(&ctx.node_cfg.node_id)
                {
                    let add_self = Command::AddNode {
                        id: ctx.node_cfg.node_id,
                        role: ctx.node_cfg.role,
                        wg_pubkey: ctx.node_cfg.wg_pubkey.clone(),
                        control_addr: ctx.actual_peer_addr.clone(),
                        labels: ctx.node_cfg.labels.clone(),
                        capacity: detect_host_capacity(),
                    };
                    let _ = ctx.step(NodeEvent::Propose(add_self))?;
                }

                reconcile_counter += 1;
                if state_updated || reconcile_counter.is_multiple_of(4) {
                    ctx.reconcile_local_runtime(now).await?;
                    ctx.maybe_trigger_cert_issuance(now);
                }
            }
            Some(ev) = internal_rx.recv() => match ev {
                InternalEvent::Propose(cmd) => {
                    if ctx.engine.is_leader() {
                        let _ = ctx.step(NodeEvent::Propose(*cmd))?;
                    }
                }
                InternalEvent::CertIssued(domain, res) => {
                    ctx.cert_inflight.remove(&domain);
                    if let Ok(mut cert) = res
                        && ctx.engine.is_leader()
                    {
                        let aad = format!("cert:{}", cert.domain.0.to_ascii_lowercase());
                        if let Ok(enc) = ctx.secret_key.encrypt(aad.as_bytes(), &cert.key_encrypted)
                        {
                            cert.key_encrypted = enc;
                            let _ = ctx.step(NodeEvent::Propose(Command::SetCert { cert }))?;
                        }
                    }
                }
            },
            Some(frame) = peer_rx.recv() => {
                let now = now_ms();
                match frame {
                    PeerFrame::Raft { from, msg } => {
                        if ctx.step(NodeEvent::RaftMessage { from, msg: *msg, now_ms: now })? {
                            ctx.reconcile_local_runtime(now).await?;
                        }
                    }
                    PeerFrame::Heartbeat { report } => {
                        let _ = ctx.step(NodeEvent::Heartbeat { report, now_ms: now })?;
                    }
                    PeerFrame::ForwardCommand { cmd } => {
                        if ctx.engine.is_leader() {
                            let _ = ctx.step(NodeEvent::Propose(*cmd))?;
                        }
                    }
                }
            }
            Some(call) = api_rx.recv() => {
                ctx.handle_api(call.req, call.reply).await;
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
