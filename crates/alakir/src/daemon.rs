use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use alakir_core::capabilities::{
    CapabilityGraph, KnownResources, validate_job_capabilities, validate_service_capabilities,
    validate_worker_capabilities,
};
use alakir_core::cron::CronSchedule;
use alakir_core::diff::{
    UnitAction, WgAction, derive_routes, derive_service_map, diff_units, diff_wg, service_vip,
};
use alakir_core::do_shard::{ObjectKey, ShardCmd, ShardOutcome};
use alakir_core::engine::{EngineConfig, NodeEffect, NodeEngine, NodeEvent};
use alakir_core::pg::{active_primary, parse_pg_holder, pg_holder_id, pg_service_name};
use alakir_core::raft::{ConfigChange, LogPayload, MembershipConfig, RaftMsg};
use alakir_core::safekeeper::{PageId, WalEntry};
use alakir_core::state::{ClusterState, Command, CommandOutcome};
use alakir_core::types::{
    AllocDesired, AllocId, AllocKind, AllocObserved, BlobRef, BranchName, CasDigest, CronJob,
    CronName, Database, DbName, Domain, JobRun, JobRunId, JobSpec, JobStatus, JobTrigger, NodeId,
    NodeReport, NodeRole, NodeStatus, PgComputeState, PgSpec, SecretName, ServiceName, ServiceSpec,
    ShardId, TlsCert, WgIp, WorkerName, WorkerSpec, db_password_secret_name, db_url_secret_name,
};
use alakir_sdk::HttpRequest as SdkHttpRequest;
use base64::Engine as _;
use serde::de::DeserializeOwned;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot, watch};

use crate::alloc_sock::AllocSockManager;
pub use crate::api::{
    AppDeployRequest, AppDeployResponse, BranchView, CacheUsage, CasGcRequest, CasMissingRequest,
    CasMissingResponse, CasPutResponse, ClusterS3CostResponse, CreateBranchRequest, CronDeploySpec,
    DatabaseUrlResponse, DatabaseView, DeployWorkerRequest, DoCallRequest, DoCallResponse,
    DoCompactResponse, DoEnqueueRequest, DoEvictResponse, DoForkRequest, DoForkResponse,
    DoHttpCallRequest, DoHttpCallResponse, DoPutStateRequest, DoRawStepRequest, DoRawStepResponse,
    DoStateResponse, DoViewResponse, GcRequest, GcResponse, JobStatusBatchRequest,
    JobStatusBatchResponse, JobStatusEntry, JoinRequest, JoinResponse, KvCasRequest,
    LeaseAcquireRequest, LeaseReleaseRequest, LeaseRenewRequest, LogsResponse, MetricsResponse,
    NodeCacheMetrics, PageFetchRequest, PageFetchResponse, RollbackRequest, RouteView,
    RunJobByNameRequest, RunWorkloadRequest, RunWorkloadResponse, SetSecretRequest,
    SqlQueryRequest, StateResponse, UpsertCronRequest, WorkerLogsResponse, WorkerView,
    WorkersListResponse,
};
use crate::cas::{CasStore, DEFAULT_CAS_GC_GRACE_MS};
use crate::ci::{
    CiController, CiWorkerTarget, InvalidateCiRunRequest, NixCommandRunner, RealNixRunner,
    StartCiRunRequest, collect_ready_ci_workers, host_nix_system,
};
use crate::ci_github::{
    GitHubClient, GitHubCreds, RealGitHubClient, SECRET_GH_APP_ID, SECRET_GH_APP_PRIVATE_KEY,
    SECRET_GH_INSTALLATION_ID, SECRET_GH_TOKEN, SECRET_GH_WEBHOOK_SECRET,
};
use crate::config::{CacheConfig, NodeConfig};
use crate::crypto::SecretKey;
use crate::discovery::{DiscoveryConfig, DiscoveryHandle, DiscoverySnapshot, spawn_discovery};
use crate::do_backend::{DoClusterSnapshot, DoDaemonReq, DoGateway, percent_decode_segment};
use crate::do_runtime::{DoClusterBridge, DoExecError};
use crate::do_shard::{DoShardManager, DoShardProposalResult, SharedDoShardManager};
use crate::http::{HttpRequest, HttpResponse, read_http_request, write_http_response};
use crate::ingress::IngressConfig;
use crate::ingress::proxy::spawn_ingress_with_do;
use crate::ingress::router::{IngressSnapshot, domains_needing_cert};
use crate::ingress::tls::{CertIssuer, ClusterCertResolver, DEFAULT_RENEW_BEFORE_MS};
use crate::neon::{NeonStorageManager, SafekeeperAppendResult, SharedNeonStorage};
use crate::neon_backend::{
    DaemonNeonBackend, NeonClusterSnapshot, NeonDaemonReq, neon_branch_lease_name,
};
use crate::neon_compute::{NeonCompute, spawn_pgwire_server};
use crate::nix_cache::{
    NixBinaryCache, NixCacheInvalidateRequest, NixCacheInvalidateResponse, NixCacheMissingRequest,
    NixCacheMissingResponse,
};
use crate::peer::{PeerFrame, PeerTransport};
use crate::pg_archive::{ArchiveTarget, S3Credentials};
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
    pub temporal_addr: Option<SocketAddr>,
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
    spawn_daemon_with_caches(
        data_dir,
        runtime,
        wg_runtime,
        engine_cfg,
        ingress_cfg,
        discovery_cfg,
        CacheConfig::from_env(),
    )
    .await
}

pub async fn spawn_daemon_with_caches(
    data_dir: impl AsRef<Path>,
    runtime: Arc<dyn UnitRuntime>,
    wg_runtime: Arc<dyn WgRuntime>,
    engine_cfg: EngineConfig,
    ingress_cfg: IngressConfig,
    discovery_cfg: DiscoveryConfig,
    cache_cfg: CacheConfig,
) -> io::Result<DaemonHandle> {
    spawn_daemon_with_ci_runner(
        data_dir,
        runtime,
        wg_runtime,
        engine_cfg,
        ingress_cfg,
        discovery_cfg,
        cache_cfg,
        Arc::new(RealNixRunner),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn spawn_daemon_with_ci_runner(
    data_dir: impl AsRef<Path>,
    runtime: Arc<dyn UnitRuntime>,
    wg_runtime: Arc<dyn WgRuntime>,
    engine_cfg: EngineConfig,
    ingress_cfg: IngressConfig,
    discovery_cfg: DiscoveryConfig,
    cache_cfg: CacheConfig,
    ci_runner: Arc<dyn NixCommandRunner>,
) -> io::Result<DaemonHandle> {
    spawn_daemon_with_ci_backends(
        data_dir,
        runtime,
        wg_runtime,
        engine_cfg,
        ingress_cfg,
        discovery_cfg,
        cache_cfg,
        ci_runner,
        Arc::new(RealGitHubClient::default()),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn spawn_daemon_with_ci_backends(
    data_dir: impl AsRef<Path>,
    runtime: Arc<dyn UnitRuntime>,
    wg_runtime: Arc<dyn WgRuntime>,
    engine_cfg: EngineConfig,
    ingress_cfg: IngressConfig,
    discovery_cfg: DiscoveryConfig,
    cache_cfg: CacheConfig,
    ci_runner: Arc<dyn NixCommandRunner>,
    ci_github: Arc<dyn GitHubClient>,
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

    // Bind HTTP control API (accept loop spawns below once `nix_cache` is initialized so
    // `/nix-cache/*` requests are served concurrently outside `DaemonCtx`'s Raft event loop,
    // avoiding self-deadlock when `reconcile_local_runtime` runs `nix-store --realise`).
    let listener = TcpListener::bind(&node_cfg.api_addr).await?;
    let api_addr = listener.local_addr()?;
    let (api_tx, api_rx) = mpsc::channel::<ApiCall>(64);

    // Advertised HTTP API address so peers can forward Mini-Neon Safekeeper & DO Shard RPCs.
    let actual_api_addr = if let Some((peer_host, _)) = actual_peer_addr.rsplit_once(':')
        && (node_cfg.api_addr.starts_with("0.0.0.0:") || node_cfg.api_addr.starts_with("[::]:"))
    {
        format!("{peer_host}:{}", api_addr.port())
    } else {
        api_addr.to_string()
    };

    // Mini-Neon Multi-Raft Safekeeper + bounded-LRU S3 LSM PageServer + Stateless Compute engine.
    let neon: SharedNeonStorage =
        Arc::new(tokio::sync::Mutex::new(NeonStorageManager::with_cache_cap(
            node_cfg.node_id,
            &data_dir,
            cache_cfg.neon_max_cached_layers,
        )));
    let initial_neon_snap = Arc::new(NeonClusterSnapshot::from_state(
        node_cfg.node_id,
        node_cfg.api_token.clone(),
        &engine.state,
    ));
    let (neon_state_tx, neon_state_rx) = watch::channel(initial_neon_snap);
    let (neon_req_tx, neon_req_rx) = mpsc::channel::<NeonDaemonReq>(128);
    let neon_backend = Arc::new(DaemonNeonBackend::new(
        neon.clone(),
        neon_state_rx,
        neon_req_tx,
    ));
    let neon_compute = Arc::new(NeonCompute::with_page_cache_bytes(
        neon_backend,
        cache_cfg.neon_page_cache_bytes,
    ));

    // Elm-Wasm Durable Objects & Workers: RF=3 sharded Multi-Raft + bounded-LRU S3 PageServer + Wasmtime.
    let internal_loopback_secret: String = {
        use ring::rand::{SecureRandom, SystemRandom};
        let mut raw = [0u8; 32];
        SystemRandom::new()
            .fill(&mut raw)
            .map_err(|_| io::Error::other("SystemRandom fill failed"))?;
        let mut hex = String::with_capacity(64);
        for b in raw {
            use std::fmt::Write;
            let _ = write!(&mut hex, "{b:02x}");
        }
        hex
    };
    let do_shards: SharedDoShardManager = Arc::new(tokio::sync::Mutex::new(
        DoShardManager::with_cache_cap(node_cfg.node_id, &data_dir, cache_cfg.do_max_cached_layers),
    ));
    let initial_do_snap = Arc::new(DoClusterSnapshot::from_state(
        node_cfg.node_id,
        node_cfg.api_token.clone(),
        internal_loopback_secret.clone(),
        &engine.state,
        &secret_key,
    ));
    let (do_state_tx, do_state_rx) = watch::channel(initial_do_snap);
    let (do_req_tx, do_req_rx) = mpsc::channel::<DoDaemonReq>(256);
    let cas = Arc::new(CasStore::new(
        CasStore::default_target(&data_dir),
        data_dir.join("cas-cache"),
        cache_cfg.cas_disk_bytes,
    ));
    let nix_cache = Arc::new(NixBinaryCache::new(
        NixBinaryCache::default_target(&data_dir),
        data_dir.join("nix-cache-nar"),
        NixBinaryCache::default_max_cache_bytes(),
        &secret_key,
    )?);
    {
        let mut accept_shutdown = shutdown_rx.clone();
        let nc_accept = nix_cache.clone();
        let api_token_accept = node_cfg.api_token.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = accept_shutdown.changed() => break,
                    accepted = listener.accept() => {
                        let Ok((mut stream, peer_addr)) = accepted else {
                            tokio::time::sleep(Duration::from_millis(20)).await;
                            continue;
                        };
                        let peer_is_loopback = peer_addr.ip().is_loopback();
                        let tx = api_tx.clone();
                        let nc = nc_accept.clone();
                        let expected_tok = api_token_accept.clone();
                        tokio::spawn(async move {
                            let mut io_timeout = Duration::from_secs(10);
                            let resp = match tokio::time::timeout(
                                Duration::from_secs(120),
                                read_http_request(&mut stream),
                            )
                            .await
                            {
                                Ok(Ok(mut req)) => {
                                    req.peer_is_loopback = peer_is_loopback;
                                    let (path, _) = req.path.split_once('?').unwrap_or((req.path.as_str(), ""));
                                    let segs: Vec<&str> = path.trim_matches('/').split('/').collect();
                                    if segs.first() == Some(&"nix-cache") {
                                        io_timeout = Duration::from_secs(120);
                                        handle_nix_cache_http(&nc, expected_tok.as_deref(), &req, &segs).await
                                    } else {
                                        let (reply_tx, reply_rx) = oneshot::channel();
                                        if tx.send(ApiCall { req, reply: reply_tx }).await.is_ok() {
                                            reply_rx.await.unwrap_or_else(|_| HttpResponse::error(503, "daemon shutting down"))
                                        } else {
                                            HttpResponse::error(503, "daemon shutting down")
                                        }
                                    }
                                }
                                Ok(Err(e)) => HttpResponse::error(400, format!("bad request: {e}")),
                                Err(_) => return,
                            };
                            let _ = tokio::time::timeout(
                                io_timeout,
                                write_http_response(&mut stream, &resp),
                            )
                            .await;
                        });
                    }
                }
            }
        });
    }
    let do_gateway = DoGateway::new(
        do_shards.clone(),
        do_state_rx,
        do_req_tx.clone(),
        neon_compute.clone(),
        cas.clone(),
    )?;
    let ci_workers: Arc<std::sync::RwLock<Vec<CiWorkerTarget>>> = Arc::new(std::sync::RwLock::new(
        collect_ready_ci_workers(&engine.state.nodes),
    ));
    let ci_gh_creds: Arc<std::sync::RwLock<GitHubCreds>> = Arc::new(std::sync::RwLock::new(
        decrypt_ci_github_creds_from(&engine.state.secrets, &secret_key),
    ));
    let ci_workers_reader = ci_workers.clone();
    let ci = Arc::new(CiController::new(
        actual_api_addr.clone(),
        node_cfg.api_token.clone(),
        do_gateway.clone(),
        nix_cache.clone(),
        cas.clone(),
        ci_runner,
        ci_github,
        Arc::new(move || ci_workers_reader.read().unwrap().clone()),
    ));
    {
        let ci_for_jobs = ci.clone();
        let creds_for_jobs = ci_gh_creds.clone();
        runtime.set_ci_job_handler(Arc::new(move |alloc| {
            let ci_h = ci_for_jobs.clone();
            let creds = creds_for_jobs.read().unwrap().clone();
            Box::pin(async move { ci_h.run_ci_exec_alloc(&alloc, creds).await })
        }));
    }

    // Spawn background DO actor pump (inbox/alarms/outbox) + periodic packed S3 flush/compact/hibernation.
    {
        let gw = do_gateway.clone();
        let req_tx_bg = do_req_tx.clone();
        let mut bg_sd = shutdown_rx.clone();
        let flush_secs: u64 = std::env::var("ALAKIR_DO_S3_FLUSH_SECS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .filter(|&v| v >= 1)
            .unwrap_or(30);
        let flush_every_ticks: u64 = ((flush_secs.saturating_mul(1000)) / 80).max(1);
        const WAL_PRESSURE_FLUSH_THRESHOLD: usize = 512;
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_millis(80));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut sweep_ticks: u64 = 0;
            loop {
                tokio::select! {
                    _ = bg_sd.changed() => break,
                    _ = gw.runtime.pump_notify.notified() => {
                        let now = now_ms();
                        let dirty = gw.runtime.take_dirty_shards();
                        let leader_snaps: Vec<(ShardId, alakir_core::do_shard::ShardState)> = {
                            let guard = gw.shards.lock().await;
                            let target_ids: Vec<ShardId> = if dirty.is_empty() {
                                guard.local_leader_shards()
                            } else {
                                dirty
                                    .into_iter()
                                    .filter(|sid| guard.is_shard_leader(*sid))
                                    .collect()
                            };
                            target_ids
                                .into_iter()
                                .filter_map(|sid| guard.shard_state(sid).cloned().map(|s| (sid, s)))
                                .collect()
                        };
                        for (sid, st) in leader_snaps {
                            gw.runtime.pump_shard(sid, &st, now).await;
                        }
                    }
                    _ = ticker.tick() => {
                        let now = now_ms();
                        let leader_snaps: Vec<(ShardId, alakir_core::do_shard::ShardState)> = {
                            let guard = gw.shards.lock().await;
                            guard
                                .local_leader_shards()
                                .into_iter()
                                .filter_map(|sid| guard.shard_state(sid).cloned().map(|s| (sid, s)))
                                .collect()
                        };
                        for (sid, st) in leader_snaps {
                            gw.runtime.pump_shard(sid, &st, now).await;
                        }
                        sweep_ticks += 1;
                        let is_periodic_flush = sweep_ticks.is_multiple_of(flush_every_ticks);
                        let is_hibernation_sweep = sweep_ticks.is_multiple_of(25);
                        if is_periodic_flush || is_hibernation_sweep {
                            // Flush all local leader shards on the configured S3 batch window
                            // (`ALAKIR_DO_S3_FLUSH_SECS`, default 30s), or early if a shard's
                            // buffered Raft WAL exceeds `WAL_PRESSURE_FLUSH_THRESHOLD`.
                            let shards_to_flush: Vec<ShardId> = {
                                let guard = gw.shards.lock().await;
                                if is_periodic_flush {
                                    guard.local_leader_shards()
                                } else {
                                    guard
                                        .shard_statuses()
                                        .into_iter()
                                        .filter(|s| {
                                            s.is_leader
                                                && s.buffered_wal >= WAL_PRESSURE_FLUSH_THRESHOLD
                                        })
                                        .map(|s| s.shard_id)
                                        .collect()
                                }
                            };
                            for sid in shards_to_flush {
                                let flush_res =
                                    DoShardManager::flush_shard_to_s3(&gw.shards, sid).await;
                                if let Ok(horizons) = flush_res
                                    && !horizons.is_empty()
                                {
                                    let cmds: Vec<ShardCmd> = horizons
                                        .into_iter()
                                        .map(|(key, flushed_lsn)| ShardCmd::AdvanceS3Horizon {
                                            key,
                                            flushed_lsn,
                                        })
                                        .collect();
                                    let (tx, rx) = oneshot::channel();
                                    if req_tx_bg
                                        .send(DoDaemonReq::ProposeBatch {
                                            shard: sid,
                                            cmds,
                                            reply: tx,
                                        })
                                        .await
                                        .is_ok()
                                    {
                                        let _ = tokio::time::timeout(Duration::from_secs(2), rx).await;
                                        gw.shards.lock().await.compact_shard_wal(sid);
                                    }
                                }
                            }
                            if is_hibernation_sweep {
                                gw.runtime.sweep_idle_hibernation().await;
                            }
                        }
                    }
                }
            }
        });
    }

    // Spawn in-process HTTP / HTTPS ingress listeners if configured.
    let api_port = api_addr.port();
    let initial_snap = Arc::new(IngressSnapshot::from_state_with_control_port(
        &engine.state,
        Some(api_port),
    ));
    let (ingress_tx, ingress_rx) = watch::channel(initial_snap);
    let cert_resolver = Arc::new(ClusterCertResolver::new());
    cert_resolver.sync_from_state(&engine.state.certs, Some(&secret_key));
    let ingress_addrs = spawn_ingress_with_do(
        &ingress_cfg,
        ingress_rx,
        cert_resolver.clone(),
        Some(do_gateway.clone()),
        shutdown_rx.clone(),
    )
    .await?;

    // Opt-in native Tailscale Services reconciler + loopback `Tailscale-User-Login` auth gate.
    // Runs in its own task and never participates in Raft commits, scheduling, or deploy responses.
    let mut tailscale_auth: Option<Arc<crate::tailscale::TailscaleAuthGate>> = None;
    if let Some(mut ts_cfg) = ingress_cfg.tailscale.clone() {
        let gate = Arc::new(crate::tailscale::TailscaleAuthGate::new(
            ts_cfg.owners.clone(),
        ));
        tailscale_auth = Some(gate.clone());

        // Populate self-service target (`svc:alakir` -> actual control API addr) when requested.
        if let Some(ref mut self_svc) = ts_cfg.self_service
            && self_svc.target.is_empty()
            && let Ok(resolved) =
                crate::tailscale::SelfServiceTarget::new(&self_svc.service_name, api_addr)
        {
            *self_svc = resolved;
        }

        match ingress_addrs.http_addr {
            Some(addr) => match crate::tailscale::loopback_ingress_addr(&addr.to_string()) {
                Ok(loopback) => {
                    ts_cfg.ingress = loopback;
                    tokio::spawn(crate::tailscale::run_reconciler(
                        ts_cfg,
                        Some(gate),
                        ingress_tx.subscribe(),
                        shutdown_rx.clone(),
                    ));
                }
                Err(err) => {
                    eprintln!("alakir: --tailscale-ingress disabled: {err}");
                }
            },
            None => {
                eprintln!(
                    "alakir: --tailscale-ingress requires an active HTTP ingress listener; disabled"
                );
            }
        }
    }

    // Spawn embedded Temporal gRPC HTTP/2 frontend if configured.
    let temporal_addr = if let Some(addr_str) = ingress_cfg.temporal_addr.as_deref() {
        let bind_addr: SocketAddr = addr_str.parse().map_err(|e| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("invalid temporal_addr {addr_str:?}: {e}"),
            )
        })?;
        Some(
            crate::temporal_grpc::spawn_temporal_grpc(
                bind_addr,
                do_gateway.clone(),
                shutdown_rx.clone(),
            )
            .await?,
        )
    } else {
        None
    };

    // Spawn embedded <service>.alakir UDP DNS & L4 TCP VIP forwarder if configured.
    let initial_disc = Arc::new(DiscoverySnapshot::from_state(&engine.state));
    let (discovery_tx, discovery_rx) = watch::channel(initial_disc);
    let discovery = spawn_discovery(&discovery_cfg, discovery_rx, shutdown_rx.clone()).await?;

    let (internal_tx, internal_rx) = mpsc::channel::<InternalEvent>(64);
    let alloc_socks = AllocSockManager::new(&data_dir)?;
    let raft_backup_target = crate::raft_backup::default_raft_backup_target(&data_dir);

    let ctx = DaemonCtx {
        data_dir: data_dir.clone(),
        node_cfg,
        actual_peer_addr,
        actual_api_addr,
        api_port,
        temporal_addr,
        cluster_ca,
        secret_key,
        wg_privkey,
        wg_configured_ip: None,
        engine,
        wal,
        peer_transport,
        runtime,
        alloc_socks,
        wg_runtime,
        neon,
        neon_compute,
        neon_state_tx,
        neon_pgwire_addrs: BTreeMap::new(),
        neon_lease_reqs: BTreeMap::new(),
        neon_last_reported: BTreeMap::new(),
        neon_shutdown_rx: shutdown_rx.clone(),
        cas,
        nix_cache,
        ci,
        ci_workers,
        ci_gh_creds,
        do_shards,
        do_gateway,
        do_state_tx,
        do_req_tx,
        internal_loopback_secret,
        ingress_tx,
        discovery_tx,
        cert_resolver,
        cert_issuer: ingress_cfg.cert_issuer,
        cert_inflight: BTreeSet::new(),
        probe_states: BTreeMap::new(),
        pending_commits: Vec::new(),
        pending_reads: Vec::new(),
        pending_join_inflight: false,
        next_read_id: 1,
        internal_tx,
        raft_backup_target,
        raft_backup_state: Arc::new(tokio::sync::Mutex::new((0, 0))),
        raft_backup_inflight: Arc::new(AtomicBool::new(false)),
        tailscale_auth,
    };

    let task = tokio::spawn(run_loop(
        ctx,
        api_rx,
        peer_in_rx,
        internal_rx,
        neon_req_rx,
        do_req_rx,
        shutdown_rx,
    ));

    Ok(DaemonHandle {
        api_addr,
        peer_addr,
        ingress_http_addr: ingress_addrs.http_addr,
        ingress_https_addr: ingress_addrs.https_addr,
        temporal_addr,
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

enum CommitAction {
    Standard,
    /// Complete a voter `/v1/join` after `AddNode(new_id)` commits to Raft quorum
    /// (so `state.next_node_id >= new_id + 1` is durable before sending `JoinResponse`,
    /// while proposing `AddVoter` afterward avoids deadlocking 1->2 node bootstrap!).
    CompleteVoterJoin {
        new_id: NodeId,
        peer_addr: String,
        response: HttpResponse,
    },
    /// Send a pre-built `200 OK` response once `log_index` commits (e.g. worker `AddNode+AddLearner`).
    StaticOk {
        clear_join_inflight: bool,
        response: HttpResponse,
    },
}

struct PendingCommit {
    log_index: u64,
    proposed_term: u64,
    deadline_ms: u64,
    action: CommitAction,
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
    data_dir: PathBuf,
    node_cfg: NodeConfig,
    actual_peer_addr: String,
    actual_api_addr: String,
    api_port: u16,
    temporal_addr: Option<SocketAddr>,
    tailscale_auth: Option<Arc<crate::tailscale::TailscaleAuthGate>>,
    cluster_ca: Option<ClusterCa>,
    secret_key: SecretKey,
    wg_privkey: String,
    wg_configured_ip: Option<WgIp>,
    engine: NodeEngine,
    wal: Option<WalStore>,
    peer_transport: PeerTransport,
    runtime: Arc<dyn UnitRuntime>,
    alloc_socks: AllocSockManager,
    wg_runtime: Arc<dyn WgRuntime>,
    neon: SharedNeonStorage,
    neon_compute: Arc<NeonCompute>,
    neon_state_tx: watch::Sender<Arc<NeonClusterSnapshot>>,
    neon_pgwire_addrs: BTreeMap<DbName, SocketAddr>,
    neon_lease_reqs: BTreeMap<(DbName, BranchName), u64>,
    neon_last_reported: BTreeMap<(DbName, BranchName), (u64, u64, u64)>,
    neon_shutdown_rx: watch::Receiver<bool>,
    cas: Arc<CasStore>,
    nix_cache: Arc<NixBinaryCache>,
    ci: Arc<CiController>,
    ci_workers: Arc<std::sync::RwLock<Vec<CiWorkerTarget>>>,
    ci_gh_creds: Arc<std::sync::RwLock<GitHubCreds>>,
    do_shards: SharedDoShardManager,
    do_gateway: Arc<DoGateway>,
    do_state_tx: watch::Sender<Arc<DoClusterSnapshot>>,
    do_req_tx: mpsc::Sender<DoDaemonReq>,
    internal_loopback_secret: String,
    ingress_tx: watch::Sender<Arc<IngressSnapshot>>,
    discovery_tx: watch::Sender<Arc<DiscoverySnapshot>>,
    cert_resolver: Arc<ClusterCertResolver>,
    cert_issuer: Option<Arc<dyn CertIssuer>>,
    cert_inflight: BTreeSet<Domain>,
    probe_states: BTreeMap<AllocId, ProbeState>,
    pending_commits: Vec<PendingCommit>,
    pending_reads: Vec<PendingRead>,
    pending_join_inflight: bool,
    next_read_id: u64,
    internal_tx: mpsc::Sender<InternalEvent>,
    raft_backup_target: crate::pg_archive::ArchiveTarget,
    /// `(last_backed_up_term, last_backed_up_applied_index)` for dirty-only S3 backups.
    raft_backup_state: Arc<tokio::sync::Mutex<(u64, u64)>>,
    raft_backup_inflight: Arc<AtomicBool>,
}

impl DaemonCtx {
    fn is_trusted_internal_req(&self, req: &HttpRequest) -> bool {
        req.headers.iter().any(|(k, v)| {
            k.eq_ignore_ascii_case(crate::do_runtime::INTERNAL_LOOPBACK_HEADER)
                && v == &self.internal_loopback_secret
        })
    }

    fn bootstrap_do_shards_if_empty(&mut self) -> Result<(), String> {
        if !self.engine.state.do_shards.is_empty() {
            return Ok(());
        }
        if !self.engine.is_leader() {
            return Err("not cluster leader".into());
        }
        let mut voters: Vec<NodeId> = self
            .engine
            .state
            .nodes
            .values()
            .filter(|n| n.role == NodeRole::Voter && n.status == NodeStatus::Ready)
            .map(|n| n.id)
            .collect();
        if voters.is_empty() {
            voters.push(self.node_cfg.node_id);
        }
        voters.sort();
        let target_rf = alakir_core::do_shard::DEFAULT_DO_SHARD_RF.min(voters.len());
        for (idx, (id, start_hash, end_hash)) in
            alakir_core::do_shard::initial_shard_ranges(alakir_core::do_shard::DEFAULT_DO_SHARDS)
                .into_iter()
                .enumerate()
        {
            let mut members = Vec::with_capacity(target_rf);
            for k in 0..target_rf {
                members.push(voters[(idx + k) % voters.len()]);
            }
            self.submit_command(Command::SetDoShard {
                shard: alakir_core::types::DoShardSpec {
                    id,
                    start_hash,
                    end_hash,
                    members,
                },
            });
        }
        Ok(())
    }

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
                            from_addr: Some(self.actual_peer_addr.clone()),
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
            let _ = self
                .neon_state_tx
                .send(Arc::new(NeonClusterSnapshot::from_state(
                    self.node_cfg.node_id,
                    self.node_cfg.api_token.clone(),
                    &self.engine.state,
                )));
            let _ = self
                .do_state_tx
                .send(Arc::new(DoClusterSnapshot::from_state(
                    self.node_cfg.node_id,
                    self.node_cfg.api_token.clone(),
                    self.internal_loopback_secret.clone(),
                    &self.engine.state,
                    &self.secret_key,
                )));
            self.do_gateway.prewarm_workers();
            *self.ci_workers.write().unwrap() = collect_ready_ci_workers(&self.engine.state.nodes);
            *self.ci_gh_creds.write().unwrap() =
                decrypt_ci_github_creds_from(&self.engine.state.secrets, &self.secret_key);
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
        let mut voter_joins_to_finish: Vec<(
            NodeId,
            String,
            HttpResponse,
            oneshot::Sender<HttpResponse>,
        )> = Vec::new();
        for p in self.pending_commits.drain(..) {
            let clears_join = matches!(
                p.action,
                CommitAction::CompleteVoterJoin { .. }
                    | CommitAction::StaticOk {
                        clear_join_inflight: true,
                        ..
                    }
            );
            // Check leadership + term BEFORE applied_index so a deposed leader that applies
            // another leader's entry at the same log_index NEVER returns that entry's outcome!
            if !is_leader || current_term != p.proposed_term {
                if clears_join {
                    self.pending_join_inflight = false;
                }
                let _ = p
                    .reply
                    .send(HttpResponse::error(503, "leadership lost before commit"));
            } else if applied >= p.log_index {
                if clears_join {
                    self.pending_join_inflight = false;
                }
                match p.action {
                    CommitAction::Standard => {
                        let resp = match self.engine.applied_result(p.log_index) {
                            Some(outcome) => outcome_to_response(outcome),
                            None => HttpResponse::error(500, "commit outcome evicted"),
                        };
                        let _ = p.reply.send(resp);
                    }
                    CommitAction::CompleteVoterJoin {
                        new_id,
                        peer_addr,
                        response,
                    } => {
                        if self.engine.applied_result(p.log_index) == Some(&CommandOutcome::Ok) {
                            voter_joins_to_finish.push((new_id, peer_addr, response, p.reply));
                        } else {
                            let _ = p
                                .reply
                                .send(HttpResponse::error(409, "node join conflicted; retry"));
                        }
                    }
                    CommitAction::StaticOk { response, .. } => {
                        let _ = p.reply.send(response);
                    }
                }
            } else if now >= p.deadline_ms {
                if clears_join {
                    self.pending_join_inflight = false;
                }
                let _ = p.reply.send(HttpResponse::error(
                    504,
                    "timed out waiting for Raft commit",
                ));
            } else {
                remaining.push(p);
            }
        }
        self.pending_commits = remaining;
        for (new_id, peer_addr, response, reply) in voter_joins_to_finish {
            self.peer_transport.upsert_peer(new_id, peer_addr);
            if let Err(e) = self.step(NodeEvent::ProposeConfig(ConfigChange::AddVoter(new_id))) {
                let _ = reply.send(HttpResponse::error(500, format!("wal persist failed: {e}")));
            } else {
                let _ = reply.send(response);
            }
        }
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
                action: CommitAction::Standard,
                reply,
            });
        }
    }

    fn sync_peers_and_wg(&mut self) {
        let my_id = self.node_cfg.node_id;
        // 1. Keep mTLS PeerTransport synced with all nodes in ClusterState (and prune removed peers).
        for node in self.engine.state.nodes.values() {
            if node.id != my_id {
                self.peer_transport
                    .upsert_peer(node.id, node.control_addr.clone());
            }
        }
        let raft_cfg = self.engine.raft.config();
        let leader_id = self.engine.leader_id();
        for pid in self.peer_transport.peer_ids() {
            if !self.engine.state.nodes.contains_key(&pid)
                && !raft_cfg.voters.contains(&pid)
                && !raft_cfg.learners.contains(&pid)
                && leader_id != Some(pid)
            {
                self.peer_transport.remove_peer(pid);
            }
        }

        // 2. Publish fresh atomic IngressSnapshot + DiscoverySnapshot + SNI certs from Raft state.
        let _ = self
            .ingress_tx
            .send(Arc::new(IngressSnapshot::from_state_with_control_port(
                &self.engine.state,
                Some(self.api_port),
            )));
        let _ = self
            .discovery_tx
            .send(Arc::new(DiscoverySnapshot::from_state(&self.engine.state)));
        self.cert_resolver
            .sync_from_state(&self.engine.state.certs, Some(&self.secret_key));

        // 3. Ensure WireGuard interface and reconcile peers statelessly via diff_wg.
        if let Some(me) = self.engine.state.nodes.get(&my_id) {
            if self.wg_configured_ip != Some(me.wg_ip) {
                match self.wg_runtime.ensure_interface(
                    me.wg_ip,
                    self.node_cfg.wg_port,
                    &self.wg_privkey,
                ) {
                    Ok(()) => self.wg_configured_ip = Some(me.wg_ip),
                    Err(e) => eprintln!("alakir: wg ensure_interface failed: {e}"),
                }
            }
            match self.wg_runtime.list_peers() {
                Ok(local_peers) => {
                    for action in diff_wg(
                        &self.engine.state,
                        my_id,
                        self.node_cfg.wg_port,
                        &local_peers,
                    ) {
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
                let _ = internal_tx
                    .send(InternalEvent::CertIssued(domain, res))
                    .await;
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
                UnitAction::PullAndStart(mut alloc) => {
                    if let Some(taddr) = self.temporal_addr {
                        let hostport = format!("127.0.0.1:{}", taddr.port());
                        alloc
                            .spec
                            .env
                            .entry("TEMPORAL_HOSTPORT".into())
                            .or_insert_with(|| hostport.clone());
                        alloc
                            .spec
                            .env
                            .entry("TEMPORAL_ADDRESS".into())
                            .or_insert(hostport);
                        alloc
                            .spec
                            .env
                            .entry("TEMPORAL_NAMESPACE".into())
                            .or_insert_with(|| alloc.service.0.clone());
                    }
                    let mut secrets = BTreeMap::new();
                    let eff_secret_env = alloc.spec.effective_secret_env();
                    let caps = alloc.spec.capabilities.as_ref();
                    let cap_secrets = caps.map(|c| c.secrets.as_slice()).unwrap_or(&[]);
                    let needed = alloc
                        .spec
                        .secrets
                        .iter()
                        .chain(eff_secret_env.values())
                        .chain(cap_secrets.iter());
                    let mut decrypt_err = None;
                    for name in needed {
                        if secrets.contains_key(name) {
                            continue;
                        }
                        if caps.is_some_and(|c| !c.allows_secret(name)) {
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
                    if decrypt_err.is_none() {
                        match self.alloc_socks.ensure_socket(
                            &alloc,
                            secrets.clone(),
                            self.cas.clone(),
                            self.neon_compute.clone(),
                            self.do_gateway.clone(),
                            self.do_req_tx.clone(),
                        ) {
                            Ok(sock_path) => {
                                alloc.spec.env.insert(
                                    "ALAKIR_SOCK".into(),
                                    sock_path.to_string_lossy().into_owned(),
                                );
                                // Inject local node Nix cache & scoped CI tokens ephemerally for
                                // verified internal CI `alakir _ci-exec` jobs (never stored in Core Raft!).
                                // Sensitive tokens go into `secrets` + `secret_env` so `SystemdRuntime`
                                // writes them to a 0400 tmpfs `EnvironmentFile` instead of D-Bus `Environment=`.
                                if alloc.is_internal_ci() {
                                    alloc.spec.env.insert(
                                        "ALAKIR_LOCAL_API_ADDR".into(),
                                        self.actual_api_addr.clone(),
                                    );
                                    if let Some(tok) = &self.node_cfg.api_token {
                                        let sec = SecretName("__alakir_ci_api_token".into());
                                        secrets.insert(sec.clone(), tok.as_bytes().to_vec());
                                        alloc
                                            .spec
                                            .secret_env
                                            .insert("ALAKIR_LOCAL_API_TOKEN".into(), sec);
                                    }
                                    let gh_creds = self.decrypt_ci_github_creds();
                                    let inst_id = alloc
                                        .spec
                                        .env
                                        .get("ALAKIR_CI_INSTALLATION_ID")
                                        .and_then(|v| v.parse::<u64>().ok());
                                    let gh_tok = tokio::time::timeout(
                                        Duration::from_secs(3),
                                        self.ci.resolve_eval_github_token(inst_id, &gh_creds),
                                    )
                                    .await
                                    .ok()
                                    .flatten();
                                    if let Some(tok) = gh_tok {
                                        let sec = SecretName("__alakir_ci_github_token".into());
                                        secrets.insert(sec.clone(), tok.as_bytes().to_vec());
                                        alloc
                                            .spec
                                            .secret_env
                                            .insert("ALAKIR_CI_GITHUB_TOKEN".into(), sec);
                                    }
                                }
                            }
                            Err(e) => {
                                eprintln!(
                                    "alakir: alloc {} ALAKIR_SOCK setup failed: {e}",
                                    alloc.id.0
                                );
                            }
                        }
                    }
                    if let Some(err) = decrypt_err {
                        self.alloc_socks.remove_socket(alloc.id);
                        eprintln!("alakir: alloc {} secret decrypt failed: {err}", alloc.id.0);
                        failed_starts.insert(alloc.id, err);
                    } else if let Err(e) =
                        self.runtime.start_unit(&alloc, &secrets, &bind_host).await
                    {
                        self.alloc_socks.remove_socket(alloc.id);
                        eprintln!("alakir: alloc {} start_unit failed: {e}", alloc.id.0);
                        failed_starts.insert(alloc.id, e.to_string());
                    } else {
                        self.probe_states.insert(alloc.id, ProbeState::new(now));
                    }
                }
                UnitAction::StopAndClean(id) => {
                    let _ = self.runtime.stop_unit(id).await;
                    self.alloc_socks.remove_socket(id);
                    self.probe_states.remove(&id);
                    stopped_now.insert(id);
                }
            }
        }

        let updated_units = self.runtime.list_units().await?;
        self.probe_states
            .retain(|id, _| self.engine.state.allocs.contains_key(id));
        let engine_allocs = &self.engine.state.allocs;
        self.alloc_socks
            .retain_allocs(|id| engine_allocs.contains_key(&id));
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

    fn submit_command(&mut self, cmd: Command) {
        if self.engine.is_leader() {
            if let Err(e) = self.step(NodeEvent::Propose(cmd)) {
                eprintln!("alakir: local propose failed: {e}");
            }
        } else if let Some(leader) = self.engine.leader_id() {
            self.peer_transport
                .send(leader, &PeerFrame::ForwardCommand { cmd: Box::new(cmd) });
        }
    }

    fn decrypt_secret_string(&self, name: &SecretName) -> Option<String> {
        let entry = self.engine.state.secrets.get(name)?;
        let aad = format!("secret:{}", name.0);
        let plain = self
            .secret_key
            .decrypt(aad.as_bytes(), &entry.ciphertext)
            .ok()?;
        String::from_utf8(plain).ok()
    }

    fn neon_archive_target(&self, db: &Database) -> ArchiveTarget {
        if let Some(cfg) = &db.spec.archive {
            let creds = cfg
                .credentials_secret
                .as_ref()
                .and_then(|s| self.decrypt_secret_string(s))
                .and_then(|raw| serde_json::from_str::<S3Credentials>(&raw).ok());
            ArchiveTarget {
                uri: cfg.target.clone(),
                endpoint: cfg.endpoint.clone(),
                region: cfg.region.clone().unwrap_or_else(|| "us-east-1".into()),
                creds,
            }
        } else {
            ArchiveTarget::file(self.data_dir.join("s3").join(&db.spec.name.0))
        }
    }

    fn do_archive_target(&self, shard_id: ShardId) -> ArchiveTarget {
        if let Ok(base) = std::env::var("ALAKIR_DO_S3_TARGET")
            && !base.is_empty()
        {
            let trimmed = base.trim_end_matches('/');
            let uri = format!("{trimmed}/shard-{}", shard_id.0);
            if uri.starts_with("s3://") {
                return ArchiveTarget {
                    uri,
                    endpoint: std::env::var("ALAKIR_DO_S3_ENDPOINT").ok(),
                    region: std::env::var("ALAKIR_DO_S3_REGION")
                        .unwrap_or_else(|_| "us-east-1".into()),
                    creds: None,
                };
            }
            let path = uri.strip_prefix("file://").unwrap_or(&uri);
            return ArchiveTarget::file(path);
        }
        ArchiveTarget::file(
            self.data_dir
                .join("do-s3")
                .join(format!("shard-{}", shard_id.0)),
        )
    }

    async fn reconcile_local_do_shards(&mut self) {
        if self.engine.state.do_shards.is_empty() {
            return;
        }
        let targets: BTreeMap<ShardId, ArchiveTarget> = self
            .engine
            .state
            .do_shards
            .keys()
            .map(|&sid| (sid, self.do_archive_target(sid)))
            .collect();
        let mut mgr = self.do_shards.lock().await;
        mgr.reconcile_shards(&self.engine.state.do_shards, |sid| {
            targets.get(&sid).cloned().unwrap_or_else(|| {
                ArchiveTarget::file(self.data_dir.join("do-s3").join(format!("shard-{}", sid.0)))
            })
        });
        mgr.reconcile_membership(&self.engine.state.do_shards, &self.peer_transport);
    }

    /// Reconcile Mini-Neon Multi-Raft Safekeepers, S3 LSM PageServers, stateless compute branch
    /// leases, `pgwire` TCP listeners, and auto-suspend scale-to-zero.
    async fn reconcile_local_neon(&mut self, now: u64, do_s3_sync: bool) {
        let my_id = self.node_cfg.node_id;
        if self.engine.state.databases.is_empty() {
            return;
        }

        // 1. Reconcile Multi-Raft Safekeepers + S3 PageServers for all databases.
        let targets: BTreeMap<DbName, ArchiveTarget> = self
            .engine
            .state
            .databases
            .values()
            .map(|db| (db.spec.name.clone(), self.neon_archive_target(db)))
            .collect();
        {
            let mut neon = self.neon.lock().await;
            neon.reconcile_databases(&self.engine.state.databases, |db| {
                targets.get(&db.spec.name).cloned().unwrap_or_else(|| {
                    ArchiveTarget::file(self.data_dir.join("s3").join(&db.spec.name.0))
                })
            });
            neon.reconcile_membership(&self.engine.state.databases, &self.peer_transport);
            if do_s3_sync {
                neon.sync_s3_and_compact(&self.peer_transport).await;
            }
        }

        // 2. Drive per-branch Chubby compute leases, `pgwire` listener, auto-suspend, and storage reports.
        let dbs: Vec<Database> = self.engine.state.databases.values().cloned().collect();
        let holder = pg_holder_id(my_id);
        for db in dbs {
            let db_name = db.spec.name.clone();

            // Every cluster node (including dynamically-joined stateless compute nodes that are NOT
            // Safekeeper storage voters) binds `pgwire` v3:
            // - With real WireGuard (`is_mesh_routable() == true`): bind ONLY loopback
            //   (`127.0.0.1:<pg_port>`) + WireGuard IP (`10.100.x.y:<pg_port>`) — never `0.0.0.0`,
            //   keeping Postgres strictly inside WireGuard + loopback and avoiding VIP collisions.
            // - With `MockWgRuntime` (Kinoko container DST / macOS dev): bind `0.0.0.0:<pg_port>`.
            if db.spec.pg_port > 0 && !self.neon_pgwire_addrs.contains_key(&db_name) {
                let primary_bind = if self.wg_runtime.is_mesh_routable() {
                    format!("127.0.0.1:{}", db.spec.pg_port)
                } else {
                    format!("0.0.0.0:{}", db.spec.pg_port)
                };
                match spawn_pgwire_server(
                    &primary_bind,
                    db_name.clone(),
                    self.neon_compute.clone(),
                    self.neon_shutdown_rx.clone(),
                )
                .await
                {
                    Ok(addr) => {
                        self.neon_pgwire_addrs.insert(db_name.clone(), addr);
                        if self.wg_runtime.is_mesh_routable()
                            && let Some(wg_ip) = self.wg_configured_ip
                        {
                            let wg_bind = format!("{wg_ip}:{}", db.spec.pg_port);
                            if let Err(e) = spawn_pgwire_server(
                                &wg_bind,
                                db_name.clone(),
                                self.neon_compute.clone(),
                                self.neon_shutdown_rx.clone(),
                            )
                            .await
                            {
                                eprintln!("alakir: pgwire WG bind {wg_bind} failed: {e}");
                            }
                        }
                    }
                    Err(e) => eprintln!("alakir: pgwire bind {primary_bind} failed: {e}"),
                }
            }

            if !db.members.contains(&my_id) {
                continue;
            }

            for (br_name, br) in &db.branches {
                let key = (db_name.clone(), br_name.clone());
                let lease_name = neon_branch_lease_name(&db_name, br_name);
                let lease = self.engine.state.leases.get(&lease_name).cloned();
                let last_req = self.neon_lease_reqs.get(&key).copied().unwrap_or(0);

                match br.compute_state {
                    PgComputeState::Suspended => {
                        // Release any leftover lease if we held it before suspending.
                        if let Some(l) = &lease
                            && l.holder == holder
                            && now.saturating_sub(last_req) >= 300
                        {
                            self.neon_lease_reqs.insert(key.clone(), now);
                            self.submit_command(Command::ReleaseLease {
                                name: lease_name,
                                holder: holder.clone(),
                                fence_token: l.fence_token,
                            });
                        }
                    }
                    PgComputeState::Suspending => {
                        let is_holder = lease.as_ref().is_some_and(|l| l.holder == holder);
                        if is_holder || lease.is_none() {
                            // Flush + compact to S3, wipe stateless compute cache, mark Suspended!
                            {
                                let mut neon = self.neon.lock().await;
                                let _ = neon
                                    .flush_and_compact_branch(
                                        &db_name,
                                        br_name,
                                        &self.peer_transport,
                                    )
                                    .await;
                            }
                            self.neon_compute.wipe_buffer_pool().await;
                            self.submit_command(Command::SetDbComputeState {
                                db: db_name.clone(),
                                branch: br_name.clone(),
                                state: PgComputeState::Suspended,
                                now_ms: now,
                            });
                            if let Some(l) = &lease
                                && l.holder == holder
                            {
                                self.submit_command(Command::ReleaseLease {
                                    name: lease_name,
                                    holder: holder.clone(),
                                    fence_token: l.fence_token,
                                });
                            }
                        }
                    }
                    PgComputeState::Active | PgComputeState::Waking => {
                        let renew_lead = (db.spec.lease_ttl_ms / 2).max(500);
                        match &lease {
                            Some(l) if !l.is_expired(now) && l.holder == holder => {
                                // Renew our active compute lease.
                                if l.expires_at_ms.saturating_sub(now) <= renew_lead
                                    && now.saturating_sub(last_req) >= 350
                                {
                                    self.neon_lease_reqs.insert(key.clone(), now);
                                    self.submit_command(Command::RenewLease {
                                        name: lease_name.clone(),
                                        holder: holder.clone(),
                                        fence_token: l.fence_token,
                                        ttl_ms: db.spec.lease_ttl_ms,
                                        now_ms: now,
                                    });
                                }
                                // Transition `Waking` -> `Active` as soon as we hold the lease!
                                if br.compute_state == PgComputeState::Waking {
                                    self.submit_command(Command::SetDbComputeState {
                                        db: db_name.clone(),
                                        branch: br_name.clone(),
                                        state: PgComputeState::Active,
                                        now_ms: now,
                                    });
                                }
                                // Auto-suspend idle compute if `idle_suspend_ms` elapsed!
                                if let Some(idle_ms) = db.spec.idle_suspend_ms
                                    && br.compute_state == PgComputeState::Active
                                    && br.last_activity_ms > 0
                                    && now.saturating_sub(br.last_activity_ms) >= idle_ms
                                {
                                    self.submit_command(Command::SetDbComputeState {
                                        db: db_name.clone(),
                                        branch: br_name.clone(),
                                        state: PgComputeState::Suspending,
                                        now_ms: now,
                                    });
                                }
                            }
                            Some(l) if !l.is_expired(now) => {}
                            _ => {
                                // No active lease -> acquire primary compute lease!
                                if now.saturating_sub(last_req) >= 350 {
                                    self.neon_lease_reqs.insert(key.clone(), now);
                                    self.submit_command(Command::AcquireLease {
                                        name: lease_name,
                                        holder: holder.clone(),
                                        ttl_ms: db.spec.lease_ttl_ms,
                                        now_ms: now,
                                    });
                                }
                            }
                        }
                    }
                }

                // Report branch storage horizon (committed_lsn, disk_consistent_lsn, max_fence_token)
                // whenever our Safekeeper/PageServer advances!
                let status = {
                    let neon = self.neon.lock().await;
                    neon.branch_status(&db_name, br_name)
                };
                if let Some(st) = status {
                    let cur_tuple = (st.committed_lsn, st.disk_consistent_lsn, st.max_fence_token);
                    let prev = self
                        .neon_last_reported
                        .get(&key)
                        .copied()
                        .unwrap_or((0, 0, 0));
                    if cur_tuple > prev && st.is_safekeeper_leader {
                        self.neon_last_reported.insert(key.clone(), cur_tuple);
                        let active_comp = lease
                            .as_ref()
                            .filter(|l| !l.is_expired(now))
                            .and_then(|l| parse_pg_holder(&l.holder));
                        self.submit_command(Command::ReportDbBranchStorage {
                            db: db_name.clone(),
                            branch: br_name.clone(),
                            committed_lsn: st.committed_lsn,
                            disk_consistent_lsn: st.disk_consistent_lsn,
                            fence_token: st.max_fence_token,
                            active_compute: active_comp,
                            now_ms: now,
                        });
                    }
                }
            }
        }
    }

    fn build_database_view(&self, db: &Database) -> DatabaseView {
        let main = BranchName::main();
        let lease = self
            .engine
            .state
            .leases
            .get(&neon_branch_lease_name(&db.spec.name, &main));
        let active = active_primary(&self.engine.state, db);
        DatabaseView {
            database: db.clone(),
            vip: service_vip(&pg_service_name(&db.spec.name)),
            port: db.spec.pg_port,
            active_primary: active.map(|(id, _)| id),
            fence_token: lease.map_or(0, |l| l.fence_token),
            lease_expires_at_ms: lease.map(|l| l.expires_at_ms),
        }
    }

    fn handle_create_database(&mut self, mut spec: PgSpec) -> HttpResponse {
        if !spec.name.is_valid() {
            return HttpResponse::error(
                400,
                "invalid database name (lowercase alphanumeric, '_' or '-', max 48 chars)",
            );
        }
        if self.engine.state.databases.contains_key(&spec.name) {
            return HttpResponse::error(409, format!("database already exists: {}", spec.name.0));
        }

        // Auto-allocate a unique `pg_port` when omitted (0) or colliding with an existing database.
        let used_ports: BTreeSet<u16> = self
            .engine
            .state
            .databases
            .values()
            .map(|d| d.spec.pg_port)
            .collect();
        if spec.pg_port == 0 || used_ports.contains(&spec.pg_port) {
            let mut candidate = 5432u16;
            while used_ports.contains(&candidate) && candidate < 60_000 {
                candidate += 1;
            }
            spec.pg_port = candidate;
        }

        let Ok(app_pw) = generate_pg_password() else {
            return HttpResponse::error(500, "csprng failed");
        };
        let url = format!(
            "postgres://postgres@127.0.0.1:{}/{}?sslmode=disable",
            spec.pg_port, spec.name.0
        );

        let url_secret = db_url_secret_name(&spec.name);
        let password_secret = db_password_secret_name(&spec.name);

        let secret_pairs = [
            (&url_secret, url.as_bytes()),
            (&password_secret, app_pw.as_bytes()),
        ];
        for (sec_name, plain) in secret_pairs {
            let aad = format!("secret:{}", sec_name.0);
            let enc = match self.secret_key.encrypt(aad.as_bytes(), plain) {
                Ok(c) => c,
                Err(e) => return HttpResponse::error(500, format!("encrypt failed: {e}")),
            };
            self.submit_command(Command::SetSecret {
                name: sec_name.clone(),
                encrypted_blob: enc,
            });
        }

        let resp = self.propose_or_forward(Command::CreateDatabase {
            spec: spec.clone(),
            url_secret,
            password_secret,
            now_ms: now_ms(),
        });
        if resp.status == 200 {
            let vip = service_vip(&pg_service_name(&spec.name));
            HttpResponse::json(
                200,
                &serde_json::json!({
                    "ok": true,
                    "name": spec.name,
                    "vip": vip,
                    "port": spec.pg_port,
                }),
            )
        } else {
            resp
        }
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

    fn handle_join(&mut self, req: JoinRequest, reply: oneshot::Sender<HttpResponse>) {
        if !self.engine.is_leader() || !self.engine.raft.can_serve_linearizable_read() {
            let _ = reply.send(HttpResponse::error(
                409,
                "not leader — join against the leader node",
            ));
            return;
        }
        let Some(expected_token) = self.node_cfg.join_token.clone() else {
            let _ = reply.send(HttpResponse::error(
                403,
                "join token not configured on this node",
            ));
            return;
        };
        if req.token != expected_token {
            let _ = reply.send(HttpResponse::error(403, "invalid join token"));
            return;
        }
        if self.engine.raft.has_pending_config_change() || self.pending_join_inflight {
            let _ = reply.send(HttpResponse::error(
                503,
                "another membership change is in progress; retry",
            ));
            return;
        }
        if self
            .engine
            .state
            .nodes
            .values()
            .any(|n| n.control_addr == req.peer_addr)
        {
            let _ = reply.send(HttpResponse::error(
                409,
                format!("peer address {} is already a cluster member", req.peer_addr),
            ));
            return;
        }
        let Some(ca) = self.cluster_ca.clone() else {
            let _ = reply.send(HttpResponse::error(500, "cluster CA key missing on leader"));
            return;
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
        let new_id = NodeId(self.engine.state.next_node_id.max(max_id + 1));

        let node_cert = match ca.issue_node_cert(new_id) {
            Ok(c) => c,
            Err(e) => {
                let _ = reply.send(HttpResponse::error(
                    500,
                    format!("cert issuance failed: {e}"),
                ));
                return;
            }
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

        let is_voter = req.role == NodeRole::Voter;
        let join_resp = HttpResponse::json(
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
        );

        let proposed_term = self.engine.raft.current_term();
        let peer_addr = req.peer_addr;
        let add_node = Command::AddNode {
            id: new_id,
            role: req.role,
            wg_pubkey: req.wg_pubkey,
            control_addr: peer_addr.clone(),
            labels: req.labels,
            capacity: req.capacity,
        };
        if let Err(e) = self.step(NodeEvent::Propose(add_node)) {
            let _ = reply.send(HttpResponse::error(500, format!("wal persist failed: {e}")));
            return;
        }
        let add_node_idx = self.engine.raft.last_log_index();
        if !self.engine.is_leader() || self.engine.raft.current_term() != proposed_term {
            let _ = reply.send(HttpResponse::error(503, "leadership lost before commit"));
            return;
        }

        match req.role {
            NodeRole::Worker => {
                // Adding a learner never increases voter quorum, so commit both `AddNode` and
                // `AddLearner` through Raft before acknowledging the join!
                self.peer_transport.upsert_peer(new_id, peer_addr);
                if let Err(e) =
                    self.step(NodeEvent::ProposeConfig(ConfigChange::AddLearner(new_id)))
                {
                    let _ =
                        reply.send(HttpResponse::error(500, format!("wal persist failed: {e}")));
                    return;
                }
                let cfg_idx = self.engine.raft.last_log_index();
                if !self.engine.is_leader() || self.engine.raft.current_term() != proposed_term {
                    let _ = reply.send(HttpResponse::error(503, "leadership lost before commit"));
                } else if self.engine.applied_index() >= cfg_idx {
                    let _ = reply.send(join_resp);
                } else {
                    self.pending_join_inflight = true;
                    self.pending_commits.push(PendingCommit {
                        log_index: cfg_idx,
                        proposed_term,
                        deadline_ms: now_ms().saturating_add(3_500),
                        action: CommitAction::StaticOk {
                            clear_join_inflight: true,
                            response: join_resp,
                        },
                        reply,
                    });
                }
            }
            NodeRole::Voter => {
                // Commit `AddNode(new_id)` under the current quorum FIRST so `next_node_id` is
                // durably advanced on quorum (preventing deposed-leader node_id reuse), then
                // propose `AddVoter(new_id)` so 1->2 node bootstrap never deadlocks!
                if self.engine.applied_index() >= add_node_idx {
                    if self.engine.applied_result(add_node_idx) != Some(&CommandOutcome::Ok) {
                        let _ = reply.send(HttpResponse::error(409, "node join conflicted; retry"));
                        return;
                    }
                    self.peer_transport.upsert_peer(new_id, peer_addr);
                    if let Err(e) =
                        self.step(NodeEvent::ProposeConfig(ConfigChange::AddVoter(new_id)))
                    {
                        let _ = reply
                            .send(HttpResponse::error(500, format!("wal persist failed: {e}")));
                    } else {
                        let _ = reply.send(join_resp);
                    }
                } else {
                    self.pending_join_inflight = true;
                    self.pending_commits.push(PendingCommit {
                        log_index: add_node_idx,
                        proposed_term,
                        deadline_ms: now_ms().saturating_add(3_500),
                        action: CommitAction::CompleteVoterJoin {
                            new_id,
                            peer_addr,
                            response: join_resp,
                        },
                        reply,
                    });
                }
            }
        }
    }

    fn handle_remove_node(&mut self, id: NodeId) -> HttpResponse {
        if !self.engine.is_leader() || !self.engine.raft.can_serve_linearizable_read() {
            return HttpResponse::error(409, "not leader — remove node against the leader node");
        }
        if self.engine.raft.has_pending_config_change() {
            return HttpResponse::error(503, "another membership change is in progress; retry");
        }
        let cfg = self.engine.raft.config();
        let in_voters = cfg.voters.contains(&id);
        let in_learners = cfg.learners.contains(&id);
        let in_state = self.engine.state.nodes.contains_key(&id);
        if !in_voters && !in_learners && !in_state {
            return HttpResponse::error(404, format!("node-{} not found", id.0));
        }
        if in_voters && cfg.voters.len() <= 1 {
            return HttpResponse::error(400, "cannot remove the last remaining voter");
        }
        if in_state && let Err(e) = self.step(NodeEvent::Propose(Command::RemoveNode { id })) {
            return HttpResponse::error(500, format!("wal persist failed: {e}"));
        }
        if (in_voters || in_learners)
            && let Err(e) = self.step(NodeEvent::ProposeConfig(ConfigChange::RemoveMember(id)))
        {
            return HttpResponse::error(500, format!("wal persist failed: {e}"));
        }
        if id != self.node_cfg.node_id {
            self.peer_transport.remove_peer(id);
        }
        HttpResponse::json(200, &serde_json::json!({ "removed": id.0 }))
    }

    fn decrypt_ci_github_creds(&self) -> GitHubCreds {
        decrypt_ci_github_creds_from(&self.engine.state.secrets, &self.secret_key)
    }

    async fn handle_api(&mut self, req: HttpRequest, reply: oneshot::Sender<HttpResponse>) {
        let (path, query) = req.path.split_once('?').unwrap_or((req.path.as_str(), ""));
        let segs: Vec<&str> = path.trim_matches('/').split('/').collect();

        // Enforce Bearer/Basic API token on all /v1/* (except /v1/join and HMAC-verified GitHub webhooks)
        // and /nix-cache/* endpoints so private repo closures are never exposed publicly.
        let is_join = req.method == "POST" && segs.as_slice() == ["v1", "join"];
        let is_gh_webhook =
            req.method == "POST" && segs.as_slice() == ["v1", "ci", "webhooks", "github"];
        let requires_auth = (segs.first() == Some(&"v1") && !is_join && !is_gh_webhook)
            || segs.first() == Some(&"nix-cache");
        let ts_identity = self
            .tailscale_auth
            .as_ref()
            .and_then(|gate| gate.authorize_request(&req));
        let token_ok = match &self.node_cfg.api_token {
            Some(expected) => req.auth_token.as_deref() == Some(expected.as_str()),
            None => true,
        };
        if requires_auth && !token_ok && ts_identity.is_none() {
            let _ = reply.send(HttpResponse::error(
                401,
                "unauthorized: missing or invalid bearer token (or unauthorized Tailscale user)",
            ));
            return;
        }

        if req.method == "GET" && segs.as_slice() == ["v1", "auth", "me"] {
            let body = if let Some(id) = &ts_identity {
                serde_json::json!({
                    "authenticated": true,
                    "method": "tailscale",
                    "login": id.login,
                    "name": id.name,
                })
            } else {
                serde_json::json!({
                    "authenticated": true,
                    "method": "token",
                    "login": serde_json::Value::Null,
                    "name": serde_json::Value::Null,
                })
            };
            let _ = reply.send(HttpResponse::json(200, &body));
            return;
        }

        // ── Built-in Signed Nix HTTP Binary Cache (/nix-cache/*) ─────────────
        // Normally handled directly in the TCP accept task before reaching `DaemonCtx` so
        // local `nix-store --realise` calls never deadlock on `reconcile_local_runtime`.
        if segs.first() == Some(&"nix-cache") {
            let nc = self.nix_cache.clone();
            let expected_tok = self.node_cfg.api_token.clone();
            let segs_owned: Vec<String> = segs.iter().map(|s| (*s).to_string()).collect();
            tokio::spawn(async move {
                let seg_refs: Vec<&str> = segs_owned.iter().map(String::as_str).collect();
                let resp =
                    handle_nix_cache_http(&nc, expected_tok.as_deref(), &req, &seg_refs).await;
                let _ = reply.send(resp);
            });
            return;
        }

        // ── Built-in First-Class Alakir CI (/v1/ci/*) ────────────────────────
        if segs.len() >= 2 && segs[0] == "v1" && segs[1] == "ci" {
            let ci = self.ci.clone();
            let trusted_internal = self.is_trusted_internal_req(&req);
            let method = req.method.clone();
            let body = req.body;
            let headers = req.headers;
            let query_owned = query.to_string();
            let segs_owned: Vec<String> = segs.iter().map(|s| (*s).to_string()).collect();
            let gh_creds = self.decrypt_ci_github_creds();

            tokio::spawn(async move {
                let seg_refs: Vec<&str> = segs_owned.iter().map(String::as_str).collect();
                let resp = match (method.as_str(), seg_refs.as_slice()) {
                    ("POST", ["v1", "ci", "webhooks", "github"]) => {
                        let event = headers
                            .get("x-github-event")
                            .map(String::as_str)
                            .unwrap_or("");
                        let sig = headers.get("x-hub-signature-256").map(String::as_str);
                        match ci.handle_github_webhook(event, sig, &body, gh_creds).await {
                            Ok(res) => HttpResponse::json(200, &res),
                            Err((status, msg)) => HttpResponse::error(status, msg),
                        }
                    }
                    ("POST", ["v1", "ci", "runs"]) => {
                        match parse_json::<StartCiRunRequest>(&body, "StartCiRunRequest") {
                            Ok(r) => match ci.start_run(r, gh_creds).await {
                                Ok(run) => HttpResponse::json(200, &run),
                                Err(e) if e.kind() == io::ErrorKind::AddrInUse => {
                                    HttpResponse::error(409, format!("start CI run conflict: {e}"))
                                }
                                Err(e) => {
                                    HttpResponse::error(503, format!("start CI run failed: {e}"))
                                }
                            },
                            Err(resp) => resp,
                        }
                    }
                    ("GET", ["v1", "ci", "repos"]) => match ci.list_repos().await {
                        Ok(repos) => HttpResponse::json(200, &repos),
                        Err(e) => HttpResponse::error(503, format!("list CI repos failed: {e}")),
                    },
                    ("GET", ["v1", "ci", "runs"]) => {
                        let qmap = crate::do_backend::parse_query_string(&query_owned);
                        if let Some(repo) = qmap.get("repo") {
                            match ci.get_repo(repo).await {
                                Ok(Some(st)) => HttpResponse::json(200, &st),
                                Ok(None) => HttpResponse::json(
                                    200,
                                    &alakir_core::ci::CiRepoState {
                                        repo: repo.clone(),
                                        ..Default::default()
                                    },
                                ),
                                Err(e) => {
                                    HttpResponse::error(503, format!("get CI repo failed: {e}"))
                                }
                            }
                        } else {
                            match ci.list_repos().await {
                                Ok(repos) => HttpResponse::json(200, &repos),
                                Err(e) => {
                                    HttpResponse::error(503, format!("list CI runs failed: {e}"))
                                }
                            }
                        }
                    }
                    ("GET", ["v1", "ci", "repos", owner, repo]) => {
                        let full_repo = format!("{owner}/{repo}");
                        match ci.get_repo(&full_repo).await {
                            Ok(Some(st)) => HttpResponse::json(200, &st),
                            Ok(None) => HttpResponse::json(
                                200,
                                &alakir_core::ci::CiRepoState {
                                    repo: full_repo,
                                    ..Default::default()
                                },
                            ),
                            Err(e) => HttpResponse::error(503, format!("get CI repo failed: {e}")),
                        }
                    }
                    ("GET", ["v1", "ci", "runs", owner, repo, run_id]) => {
                        let full_repo = format!("{owner}/{repo}");
                        match ci.get_run(&full_repo, run_id).await {
                            Ok(Some(st)) => HttpResponse::json(200, &st),
                            Ok(None) => HttpResponse::error(404, "CI run not found"),
                            Err(e) => HttpResponse::error(503, format!("get CI run failed: {e}")),
                        }
                    }
                    ("GET", ["v1", "ci", "runs", owner, repo, run_id, "logs", node_id]) => {
                        let full_repo = format!("{owner}/{repo}");
                        let decoded_node = percent_decode_segment(node_id);
                        match ci.get_node_log(&full_repo, run_id, &decoded_node).await {
                            Ok(Some(bytes)) => {
                                HttpResponse::bytes(200, "text/plain; charset=utf-8", bytes)
                            }
                            Ok(None) => HttpResponse::error(404, "CI log not found"),
                            Err(e) => HttpResponse::error(503, format!("get CI log failed: {e}")),
                        }
                    }
                    ("POST", ["v1", "ci", "runs", owner, repo, run_id, "invalidate"]) => {
                        let full_repo = format!("{owner}/{repo}");
                        let parsed = if body.is_empty() {
                            Ok(InvalidateCiRunRequest {
                                node_ids: Vec::new(),
                                all: false,
                            })
                        } else {
                            parse_json::<InvalidateCiRunRequest>(&body, "InvalidateCiRunRequest")
                        };
                        match parsed {
                            Ok(r) => {
                                match ci
                                    .invalidate_and_retry(&full_repo, run_id, r, gh_creds)
                                    .await
                                {
                                    Ok(res) => HttpResponse::json(200, &res),
                                    Err(e) if e.kind() == io::ErrorKind::AddrInUse => {
                                        HttpResponse::error(
                                            409,
                                            format!("CI invalidate conflict: {e}"),
                                        )
                                    }
                                    Err(e) => HttpResponse::error(
                                        503,
                                        format!("CI invalidate failed: {e}"),
                                    ),
                                }
                            }
                            Err(resp) => resp,
                        }
                    }
                    ("POST", ["v1", "ci", "runs", owner, repo, run_id, "cancel"]) => {
                        let full_repo = format!("{owner}/{repo}");
                        match ci.cancel_run(&full_repo, run_id, gh_creds).await {
                            Ok(st) => HttpResponse::json(200, &st),
                            Err(e) => {
                                HttpResponse::error(500, format!("cancel CI run failed: {e}"))
                            }
                        }
                    }
                    ("POST", ["v1", "ci", "internal", "cache-check"]) => {
                        if !trusted_internal {
                            HttpResponse::error(
                                403,
                                "internal CI endpoint requires daemon loopback",
                            )
                        } else {
                            match parse_json::<Vec<String>>(&body, "Vec<String>") {
                                Ok(hashes) => {
                                    let missing = ci.check_missing_hashes(&hashes).await;
                                    HttpResponse::json(200, &missing)
                                }
                                Err(resp) => resp,
                            }
                        }
                    }
                    ("POST", ["v1", "ci", "internal", "sync-checks"]) => {
                        if !trusted_internal {
                            HttpResponse::error(
                                403,
                                "internal CI endpoint requires daemon loopback",
                            )
                        } else {
                            match parse_json::<alakir_core::ci::CiRunState>(&body, "CiRunState") {
                                Ok(run) => {
                                    ci.sync_check_runs(&run, &gh_creds).await;
                                    HttpResponse::json(200, &serde_json::json!({ "ok": true }))
                                }
                                Err(resp) => resp,
                            }
                        }
                    }
                    _ => HttpResponse::error(404, "not found"),
                };
                let _ = reply.send(resp);
            });
            return;
        }

        // Mini-Neon async database branch, compute SQL, Safekeeper WAL, PageServer,
        // compaction, GC, and scale-to-zero endpoints (never block the Raft event loop!).
        if segs.len() >= 4 && segs[0] == "v1" && segs[1] == "databases" {
            let db_name = DbName(segs[2].to_string());
            match (req.method.as_str(), &segs[3..]) {
                ("GET", ["branches"]) => {
                    let Some(db) = self.engine.state.databases.get(&db_name).cloned() else {
                        let _ = reply.send(HttpResponse::error(404, "database not found"));
                        return;
                    };
                    let neon = self.neon.clone();
                    tokio::spawn(async move {
                        let guard = neon.lock().await;
                        let views: Vec<BranchView> = db
                            .branches
                            .values()
                            .map(|b| BranchView {
                                storage: guard.branch_status(&db_name, &b.name),
                                meta: b.clone(),
                            })
                            .collect();
                        let _ = reply.send(HttpResponse::json(200, &views));
                    });
                    return;
                }
                ("POST", ["branches"]) => {
                    match parse_json::<CreateBranchRequest>(&req.body, "CreateBranchRequest") {
                        Ok(body) => {
                            let parent = BranchName(body.parent);
                            let resolved_fork_lsn = match body.fork_lsn {
                                Some(l) => Some(l),
                                None => {
                                    let neon = self.neon.lock().await;
                                    neon.branch_status(&db_name, &parent)
                                        .map(|s| s.committed_lsn)
                                }
                            };
                            self.propose_linearizable(
                                Command::CreateDbBranch {
                                    db: db_name,
                                    branch: BranchName(body.name),
                                    parent,
                                    fork_lsn: resolved_fork_lsn,
                                    now_ms: now_ms(),
                                },
                                reply,
                            );
                        }
                        Err(resp) => {
                            let _ = reply.send(resp);
                        }
                    }
                    return;
                }
                ("DELETE", ["branches", br]) => {
                    self.propose_linearizable(
                        Command::DeleteDbBranch {
                            db: db_name,
                            branch: BranchName((*br).to_string()),
                        },
                        reply,
                    );
                    return;
                }
                ("POST", ["branches", br, "suspend"]) => {
                    self.propose_linearizable(
                        Command::SetDbComputeState {
                            db: db_name,
                            branch: BranchName((*br).to_string()),
                            state: PgComputeState::Suspending,
                            now_ms: now_ms(),
                        },
                        reply,
                    );
                    return;
                }
                ("POST", ["branches", br, "wake"]) => {
                    self.propose_linearizable(
                        Command::SetDbComputeState {
                            db: db_name,
                            branch: BranchName((*br).to_string()),
                            state: PgComputeState::Waking,
                            now_ms: now_ms(),
                        },
                        reply,
                    );
                    return;
                }
                ("GET", ["branches", br, "lsn"]) => {
                    let branch = BranchName((*br).to_string());
                    let want_linearizable = query
                        .split('&')
                        .any(|kv| kv == "linearizable=1" || kv == "linearizable=true");
                    if want_linearizable {
                        let res = {
                            let mut guard = self.neon.lock().await;
                            guard.request_linearizable_status(
                                &db_name,
                                &branch,
                                &self.peer_transport,
                            )
                        };
                        match res {
                            Ok(rx) => {
                                tokio::spawn(async move {
                                    let resp =
                                        match tokio::time::timeout(Duration::from_millis(1200), rx)
                                            .await
                                        {
                                            Ok(Ok(Ok(st))) => HttpResponse::json(200, &st),
                                            Ok(Ok(Err(e))) => HttpResponse::error(503, e),
                                            _ => HttpResponse::error(
                                                504,
                                                "safekeeper linearizable read timed out",
                                            ),
                                        };
                                    let _ = reply.send(resp);
                                });
                            }
                            Err((leader_id, e)) => {
                                let _ = reply.send(HttpResponse::error(
                                    503,
                                    format!("{e} (leader={leader_id:?})"),
                                ));
                            }
                        }
                    } else {
                        let neon = self.neon.clone();
                        tokio::spawn(async move {
                            let guard = neon.lock().await;
                            match guard.branch_status(&db_name, &branch) {
                                Some(st) => {
                                    let _ = reply.send(HttpResponse::json(200, &st));
                                }
                                None => {
                                    let _ =
                                        reply.send(HttpResponse::error(404, "branch not found"));
                                }
                            }
                        });
                    }
                    return;
                }
                ("POST", ["branches", br, "sql"]) => {
                    match parse_json::<SqlQueryRequest>(&req.body, "SqlQueryRequest") {
                        Ok(body) => {
                            let compute = self.neon_compute.clone();
                            let branch = BranchName((*br).to_string());
                            tokio::spawn(async move {
                                match compute.execute_sql(&db_name, &branch, &body.sql).await {
                                    Ok(res) => {
                                        let _ = reply.send(HttpResponse::json(200, &res));
                                    }
                                    Err(e) if e.contains("fenced:") => {
                                        let _ = reply.send(HttpResponse::error(409, e));
                                    }
                                    Err(e) => {
                                        let _ = reply.send(HttpResponse::error(400, e));
                                    }
                                }
                            });
                        }
                        Err(resp) => {
                            let _ = reply.send(resp);
                        }
                    }
                    return;
                }
                ("POST", ["branches", br, "wal"]) => {
                    match parse_json::<WalEntry>(&req.body, "WalEntry") {
                        Ok(entry) => {
                            let branch = BranchName((*br).to_string());
                            let res = {
                                let mut guard = self.neon.lock().await;
                                guard.propose_wal(&db_name, &branch, entry, &self.peer_transport)
                            };
                            match res {
                                Ok(rx) => {
                                    tokio::spawn(async move {
                                        let resp = match tokio::time::timeout(
                                            Duration::from_secs(5),
                                            rx,
                                        )
                                        .await
                                        {
                                            Ok(Ok(SafekeeperAppendResult::Committed(c))) => {
                                                HttpResponse::json(200, &c)
                                            }
                                            Ok(Ok(SafekeeperAppendResult::Fenced {
                                                attempted_token,
                                                current_token,
                                            })) => HttpResponse::error(
                                                409,
                                                format!(
                                                    "fenced: stale compute token {attempted_token} < safekeeper token {current_token}"
                                                ),
                                            ),
                                            Ok(Ok(SafekeeperAppendResult::LsnConflict {
                                                expected_lsn,
                                                current_lsn,
                                            })) => HttpResponse::error(
                                                409,
                                                format!(
                                                    "lsn_conflict: expected {expected_lsn}, current {current_lsn}"
                                                ),
                                            ),
                                            Ok(Ok(SafekeeperAppendResult::NotLeader {
                                                ..
                                            })) => {
                                                HttpResponse::error(503, "not safekeeper leader")
                                            }
                                            Ok(Ok(SafekeeperAppendResult::Error(e))) => {
                                                HttpResponse::error(500, e)
                                            }
                                            _ => HttpResponse::error(
                                                504,
                                                "safekeeper commit timed out",
                                            ),
                                        };
                                        let _ = reply.send(resp);
                                    });
                                }
                                Err(SafekeeperAppendResult::NotLeader { leader_id }) => {
                                    let _ = reply.send(HttpResponse::error(
                                        503,
                                        format!("not safekeeper leader (leader={leader_id:?})"),
                                    ));
                                }
                                Err(SafekeeperAppendResult::Fenced {
                                    attempted_token,
                                    current_token,
                                }) => {
                                    let _ = reply.send(HttpResponse::error(
                                        409,
                                        format!(
                                            "fenced: stale compute token {attempted_token} < safekeeper token {current_token}"
                                        ),
                                    ));
                                }
                                Err(SafekeeperAppendResult::LsnConflict {
                                    expected_lsn,
                                    current_lsn,
                                }) => {
                                    let _ = reply.send(HttpResponse::error(
                                        409,
                                        format!(
                                            "lsn_conflict: expected {expected_lsn}, current {current_lsn}"
                                        ),
                                    ));
                                }
                                Err(SafekeeperAppendResult::Error(e)) => {
                                    let _ = reply.send(HttpResponse::error(500, e));
                                }
                                Err(SafekeeperAppendResult::Committed(c)) => {
                                    let _ = reply.send(HttpResponse::json(200, &c));
                                }
                            }
                        }
                        Err(resp) => {
                            let _ = reply.send(resp);
                        }
                    }
                    return;
                }
                ("POST", ["branches", br, "page"]) => {
                    match parse_json::<PageFetchRequest>(&req.body, "PageFetchRequest") {
                        Ok(body) => {
                            let neon = self.neon.clone();
                            let branch = BranchName((*br).to_string());
                            tokio::spawn(async move {
                                let pid = PageId::new(body.rel, body.blkno);
                                let res = {
                                    let mut guard = neon.lock().await;
                                    guard
                                        .get_page_at_lsn(&db_name, &branch, pid, body.lsn)
                                        .await
                                };
                                match res {
                                    Ok((lsn, bytes)) => {
                                        let page_b64 = base64::engine::general_purpose::STANDARD
                                            .encode(&bytes);
                                        let _ = reply.send(HttpResponse::json(
                                            200,
                                            &PageFetchResponse { lsn, page_b64 },
                                        ));
                                    }
                                    Err(e) => {
                                        let _ = reply.send(HttpResponse::error(404, e.to_string()));
                                    }
                                }
                            });
                        }
                        Err(resp) => {
                            let _ = reply.send(resp);
                        }
                    }
                    return;
                }
                ("POST", ["branches", br, "compact"]) => {
                    let branch = BranchName((*br).to_string());
                    let neon = self.neon.clone();
                    let peer_transport = self.peer_transport.clone();
                    tokio::spawn(async move {
                        let res = {
                            let mut guard = neon.lock().await;
                            guard
                                .flush_and_compact_branch(&db_name, &branch, &peer_transport)
                                .await
                        };
                        match res {
                            Ok(dcl) => {
                                let _ = reply.send(HttpResponse::json(
                                    200,
                                    &serde_json::json!({ "disk_consistent_lsn": dcl }),
                                ));
                            }
                            Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {
                                let _ = reply.send(HttpResponse::error(503, e.to_string()));
                            }
                            Err(e) => {
                                let _ = reply.send(HttpResponse::error(500, e.to_string()));
                            }
                        }
                    });
                    return;
                }
                ("POST", ["gc"]) => {
                    let body: GcRequest = if req.body.is_empty() {
                        GcRequest::default()
                    } else {
                        match parse_json::<GcRequest>(&req.body, "GcRequest") {
                            Ok(b) => b,
                            Err(resp) => {
                                let _ = reply.send(resp);
                                return;
                            }
                        }
                    };
                    // Compute branch pins across ALL branches in ClusterState so GC can NEVER
                    // delete an S3 ancestor layer still needed by any CoW child branch!
                    let mut cluster_branch_pins: BTreeMap<String, u64> = BTreeMap::new();
                    if let Some(db) = self.engine.state.databases.get(&db_name) {
                        for br in db.branches.values() {
                            if let Some(parent) = &br.parent {
                                cluster_branch_pins
                                    .entry(parent.0.clone())
                                    .and_modify(|m| *m = (*m).min(br.fork_lsn))
                                    .or_insert(br.fork_lsn);
                            }
                        }
                    }
                    let neon = self.neon.clone();
                    tokio::spawn(async move {
                        let res = {
                            let mut guard = neon.lock().await;
                            if !guard.is_safekeeper_leader(&db_name, &BranchName::main()) {
                                let _ = reply.send(HttpResponse::error(
                                    503,
                                    "gc must run on main safekeeper leader",
                                ));
                                return;
                            }
                            guard
                                .run_gc(&db_name, &body.pitr_horizons, &cluster_branch_pins)
                                .await
                        };
                        match res {
                            Ok(deleted_layers) => {
                                let _ = reply
                                    .send(HttpResponse::json(200, &GcResponse { deleted_layers }));
                            }
                            Err(e) => {
                                let _ = reply.send(HttpResponse::error(500, e.to_string()));
                            }
                        }
                    });
                    return;
                }
                ("POST", ["wipe-compute"]) => {
                    let compute = self.neon_compute.clone();
                    tokio::spawn(async move {
                        compute.wipe_buffer_pool().await;
                        let _ = reply.send(HttpResponse::json(
                            200,
                            &serde_json::json!({ "wiped": true }),
                        ));
                    });
                    return;
                }
                _ => {}
            }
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

        // ── Content-Addressable Store (CAS) endpoints ────────────────────────
        if segs.len() >= 2 && segs[0] == "v1" && segs[1] == "cas" {
            match (req.method.as_str(), segs.as_slice()) {
                ("POST", ["v1", "cas"]) => {
                    let cas = self.cas.clone();
                    let body = req.body;
                    tokio::spawn(async move {
                        let len = body.len() as u64;
                        match cas.put(&body).await {
                            Ok(digest) => {
                                let _ = reply
                                    .send(HttpResponse::json(200, &CasPutResponse { digest, len }));
                            }
                            Err(e) => {
                                let _ = reply
                                    .send(HttpResponse::error(500, format!("CAS put failed: {e}")));
                            }
                        }
                    });
                    return;
                }
                ("POST", ["v1", "cas", "missing"]) => {
                    let Ok(body) = parse_json::<CasMissingRequest>(&req.body, "CasMissingRequest")
                    else {
                        let _ = reply.send(HttpResponse::error(400, "invalid CasMissingRequest"));
                        return;
                    };
                    let cas = self.cas.clone();
                    tokio::spawn(async move {
                        match cas.missing(&body.digests).await {
                            Ok(missing) => {
                                let _ = reply
                                    .send(HttpResponse::json(200, &CasMissingResponse { missing }));
                            }
                            Err(e) => {
                                let _ = reply.send(HttpResponse::error(
                                    500,
                                    format!("CAS missing check failed: {e}"),
                                ));
                            }
                        }
                    });
                    return;
                }
                ("POST", ["v1", "cas", "gc"]) => {
                    if !self.engine.is_leader() {
                        let _ = reply.send(HttpResponse::error(
                            503,
                            "CAS GC must be triggered on the cluster Raft leader",
                        ));
                        return;
                    }
                    let grace_ms = if req.body.is_empty() {
                        DEFAULT_CAS_GC_GRACE_MS
                    } else {
                        parse_json::<CasGcRequest>(&req.body, "CasGcRequest")
                            .ok()
                            .and_then(|r| r.grace_window_ms)
                            .unwrap_or(DEFAULT_CAS_GC_GRACE_MS)
                    };
                    let mut roots = self.engine.state.cas_roots();
                    let cas = self.cas.clone();
                    let do_shards = self.do_shards.clone();
                    let ci = self.ci.clone();
                    let ts = now_ms();
                    tokio::spawn(async move {
                        let shard_roots = do_shards.lock().await.all_cas_roots();
                        roots.extend(shard_roots);
                        roots.extend(ci.collect_cas_roots().await);
                        match cas.gc_sweep(&roots, grace_ms, ts).await {
                            Ok(report) => {
                                let _ = reply.send(HttpResponse::json(200, &report));
                            }
                            Err(e) => {
                                let _ = reply
                                    .send(HttpResponse::error(500, format!("CAS GC failed: {e}")));
                            }
                        }
                    });
                    return;
                }
                ("HEAD", ["v1", "cas", digest_str]) => {
                    let digest = CasDigest((*digest_str).to_string());
                    if !digest.is_valid() {
                        let _ = reply.send(HttpResponse::error(400, "invalid CAS digest"));
                        return;
                    }
                    let cas = self.cas.clone();
                    tokio::spawn(async move {
                        match cas.exists(&digest).await {
                            Ok(true) => {
                                let _ = reply.send(HttpResponse::head(
                                    200,
                                    "application/octet-stream",
                                    0,
                                ));
                            }
                            Ok(false) => {
                                let _ = reply.send(HttpResponse::error(404, "not found"));
                            }
                            Err(e) => {
                                let _ = reply.send(HttpResponse::error(
                                    500,
                                    format!("CAS head failed: {e}"),
                                ));
                            }
                        }
                    });
                    return;
                }
                ("GET", ["v1", "cas", digest_str]) => {
                    let digest = CasDigest((*digest_str).to_string());
                    if !digest.is_valid() {
                        let _ = reply.send(HttpResponse::error(400, "invalid CAS digest"));
                        return;
                    }
                    let cas = self.cas.clone();
                    tokio::spawn(async move {
                        match cas.get(&digest).await {
                            Ok(bytes) => {
                                let _ = reply.send(HttpResponse::bytes(
                                    200,
                                    "application/octet-stream",
                                    bytes,
                                ));
                            }
                            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                                let _ = reply.send(HttpResponse::error(404, "not found"));
                            }
                            Err(e) => {
                                let _ = reply
                                    .send(HttpResponse::error(500, format!("CAS get failed: {e}")));
                            }
                        }
                    });
                    return;
                }
                _ => {
                    let _ = reply.send(HttpResponse::error(404, "unknown /v1/cas endpoint"));
                    return;
                }
            }
        }

        if segs.len() >= 2 && segs[0] == "v1" && segs[1] == "workers" {
            match (req.method.as_str(), segs.as_slice()) {
                ("GET", ["v1", "workers"]) => {
                    let workers = self
                        .engine
                        .state
                        .workers
                        .values()
                        .map(|w| WorkerView {
                            name: w.name.clone(),
                            generation: w.generation,
                            wasm_digest: w.spec.wasm_digest.clone(),
                            wasm_len: w.spec.wasm_len,
                            assets_digest: w.spec.assets_digest.clone(),
                            routes: w.spec.routes.clone(),
                            do_classes: w.spec.do_classes.clone(),
                            max_fuel: w.spec.max_fuel,
                            max_memory_mb: w.spec.max_memory_mb,
                            reply_timeout_ms: w.spec.reply_timeout_ms,
                            capabilities: w.spec.capabilities.clone(),
                            created_at_ms: w.created_at_ms,
                        })
                        .collect();
                    let shards = self.engine.state.do_shards.values().cloned().collect();
                    let _ = reply.send(HttpResponse::json(
                        200,
                        &WorkersListResponse { workers, shards },
                    ));
                }
                ("POST", ["v1", "workers"]) => {
                    match parse_json::<DeployWorkerRequest>(&req.body, "DeployWorkerRequest") {
                        Ok(d) => {
                            // Fail closed early if any required secret is missing.
                            let missing_secrets: Vec<String> = d
                                .required_secrets
                                .iter()
                                .chain(d.secret_env.values())
                                .filter(|s| !self.engine.state.secrets.contains_key(*s))
                                .map(|s| s.0.clone())
                                .collect();
                            if !missing_secrets.is_empty() {
                                let _ = reply.send(HttpResponse::error(
                                    400,
                                    format!(
                                        "missing required secrets: {}",
                                        missing_secrets.join(", ")
                                    ),
                                ));
                                return;
                            }

                            let (wasm_digest, wasm_len) = if let Some(digest) = d.wasm_digest {
                                if !digest.is_valid() {
                                    let _ = reply.send(HttpResponse::error(
                                        400,
                                        format!("invalid wasm_digest: {digest}"),
                                    ));
                                    return;
                                }
                                match self.cas.exists(&digest).await {
                                    Ok(true) => {
                                        let len = match d.wasm_len {
                                            Some(l) => l,
                                            None => self
                                                .cas
                                                .get(&digest)
                                                .await
                                                .map(|b| b.len() as u64)
                                                .unwrap_or(0),
                                        };
                                        (digest, len)
                                    }
                                    Ok(false) => {
                                        let _ = reply.send(HttpResponse::error(
                                            400,
                                            format!("wasm_digest not found in CAS: {digest}"),
                                        ));
                                        return;
                                    }
                                    Err(e) => {
                                        let _ = reply.send(HttpResponse::error(
                                            503,
                                            format!("CAS check failed: {e}"),
                                        ));
                                        return;
                                    }
                                }
                            } else if let Some(wasm_b64) = d.wasm_b64 {
                                match base64::engine::general_purpose::STANDARD.decode(&wasm_b64) {
                                    Ok(wasm_bytes) => {
                                        let len = wasm_bytes.len() as u64;
                                        match self.cas.put(&wasm_bytes).await {
                                            Ok(digest) => (digest, len),
                                            Err(e) => {
                                                let _ = reply.send(HttpResponse::error(
                                                    503,
                                                    format!("CAS upload failed: {e}"),
                                                ));
                                                return;
                                            }
                                        }
                                    }
                                    Err(e) => {
                                        let _ = reply.send(HttpResponse::error(
                                            400,
                                            format!("invalid wasm_b64: {e}"),
                                        ));
                                        return;
                                    }
                                }
                            } else {
                                let _ = reply.send(HttpResponse::error(
                                    400,
                                    "either wasm_digest or wasm_b64 is required",
                                ));
                                return;
                            };

                            if let Some(assets_digest) = &d.assets_digest {
                                if !assets_digest.is_valid() {
                                    let _ = reply.send(HttpResponse::error(
                                        400,
                                        format!("invalid assets_digest: {assets_digest}"),
                                    ));
                                    return;
                                }
                                if !self.cas.exists(assets_digest).await.unwrap_or(false) {
                                    let _ = reply.send(HttpResponse::error(
                                        400,
                                        format!("assets_digest not found in CAS: {assets_digest}"),
                                    ));
                                    return;
                                }
                            }

                            let spec = WorkerSpec {
                                name: d.name,
                                wasm_digest,
                                wasm_len,
                                assets_digest: d.assets_digest,
                                routes: d.routes,
                                do_classes: d.do_classes,
                                env: d.env,
                                secret_env: d.secret_env,
                                required_secrets: d.required_secrets,
                                databases: d.databases,
                                max_fuel: d.max_fuel,
                                max_memory_mb: d.max_memory_mb,
                                reply_timeout_ms: d.reply_timeout_ms,
                                capabilities: d.capabilities,
                            };
                            let mut known = KnownResources::from_state(&self.engine.state);
                            known.add_worker(&spec);
                            let cap_errs = validate_worker_capabilities(&spec, &known);
                            if !cap_errs.is_empty() {
                                let _ = reply.send(HttpResponse::json(
                                    400,
                                    &serde_json::json!({
                                        "error": format!("capability validation failed: {}", cap_errs.join("; ")),
                                        "violations": cap_errs,
                                    }),
                                ));
                                return;
                            }
                            self.propose_linearizable(
                                Command::DeployWorker {
                                    spec,
                                    now_ms: now_ms(),
                                },
                                reply,
                            );
                        }
                        Err(resp) => {
                            let _ = reply.send(resp);
                        }
                    }
                }
                ("POST", ["v1", "workers", name, "rollback"]) => {
                    let target_generation = if req.body.is_empty() {
                        None
                    } else {
                        match parse_json::<RollbackRequest>(&req.body, "RollbackRequest") {
                            Ok(r) => r.target_generation,
                            Err(resp) => {
                                let _ = reply.send(resp);
                                return;
                            }
                        }
                    };
                    self.propose_linearizable(
                        Command::RollbackWorker {
                            name: WorkerName((*name).to_string()),
                            target_generation,
                        },
                        reply,
                    );
                }
                ("DELETE", ["v1", "workers", name]) => {
                    self.propose_linearizable(
                        Command::DeleteWorker {
                            name: WorkerName((*name).to_string()),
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

        if segs.len() >= 3 && segs[0] == "v1" && segs[1] == "do" {
            let query_str = req.path.split_once('?').map_or("", |(_, q)| q);
            let query_map = crate::do_backend::parse_query_string(query_str);
            match (req.method.as_str(), segs.as_slice()) {
                ("GET", ["v1", "do", "shards"]) => {
                    let shards = self.do_shards.clone();
                    tokio::spawn(async move {
                        let statuses = shards.lock().await.shard_statuses();
                        let _ = reply.send(HttpResponse::json(200, &statuses));
                    });
                }
                ("GET", ["v1", "do", "objects"]) => {
                    let shards = self.do_shards.clone();
                    let query = crate::do_shard::DoObjectQuery {
                        worker: query_map.get("worker").cloned(),
                        class: query_map.get("class").cloned(),
                        q: query_map.get("q").cloned(),
                        state: query_map.get("state").cloned(),
                        offset: query_map
                            .get("offset")
                            .and_then(|v| v.parse::<usize>().ok())
                            .unwrap_or(0),
                        limit: query_map
                            .get("limit")
                            .and_then(|v| v.parse::<usize>().ok())
                            .unwrap_or(25),
                    };
                    tokio::spawn(async move {
                        let page = shards.lock().await.list_objects(&query);
                        let _ = reply.send(HttpResponse::json(200, &page));
                    });
                }
                ("POST", ["v1", "do", "shards", sid_str, "enqueue"]) => {
                    let Ok(sid_num) = sid_str.parse::<u16>() else {
                        let _ = reply.send(HttpResponse::error(400, "invalid shard id"));
                        return;
                    };
                    let Ok(body) = parse_json::<DoEnqueueRequest>(&req.body, "DoEnqueueRequest")
                    else {
                        let _ = reply.send(HttpResponse::error(400, "invalid DoEnqueueRequest"));
                        return;
                    };
                    let payload = if let Some(digest) = body.payload_cas {
                        if !digest.is_valid() {
                            let _ = reply.send(HttpResponse::error(400, "invalid payload_cas"));
                            return;
                        }
                        BlobRef::Cas {
                            digest,
                            len: body.payload_len.unwrap_or(0),
                        }
                    } else if let Some(b64) = body.payload_b64 {
                        match base64::engine::general_purpose::STANDARD.decode(&b64) {
                            Ok(bytes) => BlobRef::Inline(bytes),
                            Err(_) => {
                                let _ = reply.send(HttpResponse::error(400, "invalid payload_b64"));
                                return;
                            }
                        }
                    } else {
                        let _ = reply.send(HttpResponse::error(
                            400,
                            "DoEnqueueRequest requires payload_b64 or payload_cas",
                        ));
                        return;
                    };
                    let shards = self.do_shards.clone();
                    let req_tx = self.do_req_tx.clone();
                    let shard = ShardId(sid_num);
                    tokio::spawn(async move {
                        let restored_lsn =
                            match DoShardManager::fetch_s3_lsn(&shards, shard, &body.key).await {
                                Ok(lsn) => lsn,
                                Err(e) => {
                                    let _ = reply.send(HttpResponse::error(
                                        503,
                                        format!("S3 unavailable waking {}: {e}", body.key),
                                    ));
                                    return;
                                }
                            };
                        let (tx, rx) = oneshot::channel();
                        if req_tx
                            .send(DoDaemonReq::Propose {
                                shard,
                                cmd: ShardCmd::EnqueueMsg {
                                    key: body.key,
                                    dedup: body.dedup,
                                    payload,
                                    restored_lsn,
                                },
                                reply: tx,
                            })
                            .await
                            .is_err()
                        {
                            let _ = reply.send(HttpResponse::error(503, "daemon shutting down"));
                            return;
                        }
                        let resp = match tokio::time::timeout(Duration::from_secs(4), rx).await {
                            Ok(Ok(DoShardProposalResult::Applied(ShardOutcome::Enqueued {
                                seq,
                                ..
                            }))) => HttpResponse::json(200, &serde_json::json!({ "seq": seq })),
                            Ok(Ok(DoShardProposalResult::NotLeader { leader_id })) => {
                                HttpResponse::error(
                                    503,
                                    format!("not shard leader (hint={leader_id:?})"),
                                )
                            }
                            other => HttpResponse::error(503, format!("enqueue failed: {other:?}")),
                        };
                        let _ = reply.send(resp);
                    });
                }
                ("POST", ["v1", "do", "shards", sid_str, "step"]) => {
                    let Ok(sid_num) = sid_str.parse::<u16>() else {
                        let _ = reply.send(HttpResponse::error(400, "invalid shard id"));
                        return;
                    };
                    let raw_req =
                        match parse_json::<DoRawStepRequest>(&req.body, "DoRawStepRequest") {
                            Ok(r) => r,
                            Err(resp) => {
                                let _ = reply.send(resp);
                                return;
                            }
                        };
                    let req_tx = self.do_req_tx.clone();
                    let shard = ShardId(sid_num);
                    tokio::spawn(async move {
                        let (tx, rx) = oneshot::channel();
                        if req_tx
                            .send(DoDaemonReq::Propose {
                                shard,
                                cmd: ShardCmd::CommitStep(raw_req.commit),
                                reply: tx,
                            })
                            .await
                            .is_err()
                        {
                            let _ = reply.send(HttpResponse::error(503, "daemon shutting down"));
                            return;
                        }
                        let resp = match tokio::time::timeout(Duration::from_secs(4), rx).await {
                            Ok(Ok(DoShardProposalResult::Applied(
                                ShardOutcome::StepCommitted { lsn, .. },
                            ))) => HttpResponse::json(
                                200,
                                &DoRawStepResponse {
                                    status: "committed".into(),
                                    lsn: Some(lsn),
                                    current_token: None,
                                    current_lsn: None,
                                },
                            ),
                            Ok(Ok(DoShardProposalResult::Applied(ShardOutcome::Fenced {
                                current_token,
                                ..
                            }))) => HttpResponse::json(
                                409,
                                &DoRawStepResponse {
                                    status: "fenced".into(),
                                    lsn: None,
                                    current_token: Some(current_token),
                                    current_lsn: None,
                                },
                            ),
                            Ok(Ok(DoShardProposalResult::Applied(ShardOutcome::LsnConflict {
                                current_lsn,
                                ..
                            }))) => HttpResponse::json(
                                409,
                                &DoRawStepResponse {
                                    status: "lsn_conflict".into(),
                                    lsn: None,
                                    current_token: None,
                                    current_lsn: Some(current_lsn),
                                },
                            ),
                            Ok(Ok(DoShardProposalResult::NotLeader { leader_id })) => {
                                HttpResponse::error(
                                    503,
                                    format!("not shard leader (hint={leader_id:?})"),
                                )
                            }
                            other => HttpResponse::error(503, format!("step failed: {other:?}")),
                        };
                        let _ = reply.send(resp);
                    });
                }
                ("POST", ["v1", "do", "shards", sid_str, "compact"]) => {
                    let Ok(sid_num) = sid_str.parse::<u16>() else {
                        let _ = reply.send(HttpResponse::error(400, "invalid shard id"));
                        return;
                    };
                    let shard = ShardId(sid_num);
                    let shards = self.do_shards.clone();
                    let req_tx = self.do_req_tx.clone();
                    tokio::spawn(async move {
                        let flushed = match DoShardManager::flush_shard_to_s3(&shards, shard).await
                        {
                            Ok(h) => h,
                            Err(e) => {
                                let _ = reply.send(HttpResponse::error(503, e.to_string()));
                                return;
                            }
                        };
                        let flushed_objects = flushed.len();
                        if !flushed.is_empty() {
                            let cmds = flushed
                                .into_iter()
                                .map(|(key, flushed_lsn)| ShardCmd::AdvanceS3Horizon {
                                    key,
                                    flushed_lsn,
                                })
                                .collect();
                            let (tx, rx) = oneshot::channel();
                            if req_tx
                                .send(DoDaemonReq::ProposeBatch {
                                    shard,
                                    cmds,
                                    reply: tx,
                                })
                                .await
                                .is_ok()
                            {
                                let _ = tokio::time::timeout(Duration::from_secs(4), rx).await;
                            }
                        }
                        let compacted = shards.lock().await.compact_shard_wal(shard);
                        let _ = reply.send(HttpResponse::json(
                            200,
                            &DoCompactResponse {
                                shard_id: shard,
                                flushed_objects,
                                compacted,
                            },
                        ));
                    });
                }
                ("POST", ["v1", "do", "shards", "init"]) => {
                    let res = self.bootstrap_do_shards_if_empty();
                    let resp = match res {
                        Ok(()) => HttpResponse::json(200, &serde_json::json!({ "ok": true })),
                        Err(e) => HttpResponse::error(503, e),
                    };
                    let _ = reply.send(resp);
                }
                ("GET", ["v1", "do", worker, class, id, "state"]) => {
                    let key = ObjectKey::new(*worker, *class, percent_decode_segment(id));
                    let explicit_lsn = query_map.get("lsn").and_then(|s| s.parse::<u64>().ok());
                    let local_only = query_map
                        .get("local_only")
                        .is_some_and(|v| v == "1" || v == "true");
                    let gw = self.do_gateway.clone();
                    let req_tx = self.do_req_tx.clone();
                    tokio::spawn(async move {
                        let Some(shard) = gw.bridge.shard_for(&key) else {
                            let _ =
                                reply.send(HttpResponse::error(503, "no DO shards initialized"));
                            return;
                        };
                        let res = if !local_only {
                            gw.bridge.read_state(shard, &key, explicit_lsn).await
                        } else {
                            // Latest local-only reads MUST pass a linearizable `ReadIndex` barrier!
                            if explicit_lsn.is_none() {
                                let (tx, rx) = oneshot::channel();
                                if req_tx
                                    .send(DoDaemonReq::ReadIndex { shard, reply: tx })
                                    .await
                                    .is_err()
                                {
                                    let _ = reply
                                        .send(HttpResponse::error(503, "daemon shutting down"));
                                    return;
                                }
                                match tokio::time::timeout(Duration::from_millis(900), rx).await {
                                    Ok(Ok(Ok(_))) => {}
                                    _ => {
                                        let _ = reply.send(HttpResponse::error(
                                            503,
                                            "not linearizable shard leader",
                                        ));
                                        return;
                                    }
                                }
                            }
                            DoShardManager::read_state(&gw.shards, shard, &key, explicit_lsn).await
                        };
                        let resp = match res {
                            Ok((lsn, bytes)) => HttpResponse::json(
                                200,
                                &DoStateResponse {
                                    lsn,
                                    state_b64: base64::engine::general_purpose::STANDARD
                                        .encode(bytes),
                                },
                            ),
                            Err(e) => HttpResponse::error(503, e.to_string()),
                        };
                        let _ = reply.send(resp);
                    });
                }
                ("PUT", ["v1", "do", worker, class, id, "state"]) => {
                    let key = ObjectKey::new(*worker, *class, percent_decode_segment(id));
                    let local_only = query_map
                        .get("local_only")
                        .is_some_and(|v| v == "1" || v == "true");
                    let put_req =
                        match parse_json::<DoPutStateRequest>(&req.body, "DoPutStateRequest") {
                            Ok(r) => r,
                            Err(resp) => {
                                let _ = reply.send(resp);
                                return;
                            }
                        };
                    let bytes = match base64::engine::general_purpose::STANDARD
                        .decode(&put_req.state_b64)
                    {
                        Ok(b) => b,
                        Err(e) => {
                            let _ = reply
                                .send(HttpResponse::error(400, format!("invalid state_b64: {e}")));
                            return;
                        }
                    };
                    let gw = self.do_gateway.clone();
                    tokio::spawn(async move {
                        let resp = match gw
                            .put_state(&key, bytes, put_req.expected_lsn, !local_only)
                            .await
                        {
                            Ok(r) => HttpResponse::json(200, &r),
                            Err(e) => map_do_exec_http_err(e),
                        };
                        let _ = reply.send(resp);
                    });
                }
                ("GET", ["v1", "do", worker, class, id, "view"]) => {
                    let key = ObjectKey::new(*worker, *class, percent_decode_segment(id));
                    let explicit_lsn = query_map.get("lsn").and_then(|s| s.parse::<u64>().ok());
                    let gw = self.do_gateway.clone();
                    tokio::spawn(async move {
                        let sdk_req = SdkHttpRequest {
                            id: gw.runtime.next_request_id(),
                            method: "GET".into(),
                            path: "/".into(),
                            query: query_map,
                            headers: BTreeMap::new(),
                            body: Vec::new(),
                        };
                        let resp = match gw.invoke_view(&key, sdk_req, explicit_lsn).await {
                            Ok((lsn, response)) => {
                                HttpResponse::json(200, &DoViewResponse { lsn, response })
                            }
                            Err(e) => map_do_exec_http_err(e),
                        };
                        let _ = reply.send(resp);
                    });
                }
                ("POST", ["v1", "do", worker, class, id, "http"]) => {
                    let key = ObjectKey::new(*worker, *class, percent_decode_segment(id));
                    let local_only = query_map
                        .get("local_only")
                        .is_some_and(|v| v == "1" || v == "true");
                    let call_req =
                        match parse_json::<DoHttpCallRequest>(&req.body, "DoHttpCallRequest") {
                            Ok(r) => r,
                            Err(resp) => {
                                let _ = reply.send(resp);
                                return;
                            }
                        };
                    let gw = self.do_gateway.clone();
                    tokio::spawn(async move {
                        let timeout = call_req
                            .timeout_ms
                            .map(Duration::from_millis)
                            .unwrap_or_else(|| gw.worker_reply_timeout(&key.worker));
                        let resp = match gw
                            .invoke_http(&key, call_req.request, timeout, !local_only)
                            .await
                        {
                            Ok((lsn, response)) => {
                                HttpResponse::json(200, &DoHttpCallResponse { lsn, response })
                            }
                            Err(e) => map_do_exec_http_err(e),
                        };
                        let _ = reply.send(resp);
                    });
                }
                ("POST", ["v1", "do", worker, class, id, "call"]) => {
                    let key = ObjectKey::new(*worker, *class, percent_decode_segment(id));
                    let local_only = query_map
                        .get("local_only")
                        .is_some_and(|v| v == "1" || v == "true");
                    let call_req = match parse_json::<DoCallRequest>(&req.body, "DoCallRequest") {
                        Ok(r) => r,
                        Err(resp) => {
                            let _ = reply.send(resp);
                            return;
                        }
                    };
                    let payload = match base64::engine::general_purpose::STANDARD
                        .decode(&call_req.payload_b64)
                    {
                        Ok(b) => b,
                        Err(e) => {
                            let _ = reply.send(HttpResponse::error(
                                400,
                                format!("invalid payload_b64: {e}"),
                            ));
                            return;
                        }
                    };
                    let gw = self.do_gateway.clone();
                    tokio::spawn(async move {
                        let timeout = call_req
                            .timeout_ms
                            .map(Duration::from_millis)
                            .unwrap_or_else(|| gw.worker_reply_timeout(&key.worker));
                        let resp = match gw
                            .invoke_call(&key, call_req.from, payload, timeout, !local_only)
                            .await
                        {
                            Ok((lsn, reply_bytes)) => HttpResponse::json(
                                200,
                                &DoCallResponse {
                                    lsn,
                                    payload_b64: base64::engine::general_purpose::STANDARD
                                        .encode(reply_bytes),
                                },
                            ),
                            Err(e) => map_do_exec_http_err(e),
                        };
                        let _ = reply.send(resp);
                    });
                }
                ("POST", ["v1", "do", worker, class, id, "cast"]) => {
                    let key = ObjectKey::new(*worker, *class, percent_decode_segment(id));
                    let payload = if let Ok(c) = serde_json::from_slice::<DoCallRequest>(&req.body)
                    {
                        match base64::engine::general_purpose::STANDARD.decode(&c.payload_b64) {
                            Ok(b) => b,
                            Err(e) => {
                                let _ = reply.send(HttpResponse::error(
                                    400,
                                    format!("invalid payload_b64: {e}"),
                                ));
                                return;
                            }
                        }
                    } else {
                        req.body.clone()
                    };
                    let gw = self.do_gateway.clone();
                    tokio::spawn(async move {
                        let resp = match gw.invoke_cast(&key, payload).await {
                            Ok(()) => HttpResponse::json(200, &serde_json::json!({ "ok": true })),
                            Err(e) => map_do_exec_http_err(e),
                        };
                        let _ = reply.send(resp);
                    });
                }
                ("POST", ["v1", "do", worker, class, id, "evict"]) => {
                    let key = ObjectKey::new(*worker, *class, percent_decode_segment(id));
                    let local_only = query_map
                        .get("local_only")
                        .is_some_and(|v| v == "1" || v == "true");
                    let gw = self.do_gateway.clone();
                    tokio::spawn(async move {
                        let resp = match gw.evict(&key, !local_only).await {
                            Ok(evicted) => {
                                HttpResponse::json(200, &DoEvictResponse { key, evicted })
                            }
                            Err(e) => map_do_exec_http_err(e),
                        };
                        let _ = reply.send(resp);
                    });
                }
                ("POST", ["v1", "do", worker, class, id, "fork"]) => {
                    let key = ObjectKey::new(*worker, *class, percent_decode_segment(id));
                    let local_only = query_map
                        .get("local_only")
                        .is_some_and(|v| v == "1" || v == "true");
                    let fork_req = match parse_json::<DoForkRequest>(&req.body, "DoForkRequest") {
                        Ok(r) => r,
                        Err(resp) => {
                            let _ = reply.send(resp);
                            return;
                        }
                    };
                    let override_state = match fork_req.override_state_b64 {
                        Some(b64) => match base64::engine::general_purpose::STANDARD.decode(&b64) {
                            Ok(b) => Some(b),
                            Err(e) => {
                                let _ = reply.send(HttpResponse::error(
                                    400,
                                    format!("invalid override_state_b64: {e}"),
                                ));
                                return;
                            }
                        },
                        None => None,
                    };
                    let gw = self.do_gateway.clone();
                    tokio::spawn(async move {
                        let resp = match gw
                            .fork(
                                &key,
                                fork_req.dst_id,
                                fork_req.lsn,
                                override_state,
                                !local_only,
                            )
                            .await
                        {
                            Ok(f) => HttpResponse::json(200, &f),
                            Err(e) => map_do_exec_http_err(e),
                        };
                        let _ = reply.send(resp);
                    });
                }
                _ => {
                    let _ = reply.send(HttpResponse::error(404, "unknown DO endpoint"));
                }
            }
            return;
        }

        if segs.len() >= 2 && segs[0] == "v1" && segs[1] == "run" && req.method == "POST" {
            let target_name = segs[2..]
                .iter()
                .map(|s| percent_decode_segment(s))
                .collect::<Vec<_>>()
                .join("/");
            let run_req = if req.body.is_empty() {
                RunWorkloadRequest::default()
            } else {
                match parse_json::<RunWorkloadRequest>(&req.body, "RunWorkloadRequest") {
                    Ok(r) => r,
                    Err(resp) => {
                        let _ = reply.send(resp);
                        return;
                    }
                }
            };
            // 1. Check registered JobDefs first.
            if self.engine.state.job_defs.contains_key(&target_name) {
                let (tx, rx) = oneshot::channel();
                self.propose_linearizable(
                    Command::RunJobByName {
                        name: target_name.clone(),
                        env_override: run_req.env,
                        now_ms: now_ms(),
                    },
                    tx,
                );
                tokio::spawn(async move {
                    let resp = match rx.await {
                        Ok(r) if r.status == 200 => {
                            let run_id = serde_json::from_slice::<serde_json::Value>(&r.body)
                                .ok()
                                .and_then(|v| v.get("job_run_id").and_then(|x| x.as_u64()));
                            HttpResponse::json(
                                200,
                                &RunWorkloadResponse {
                                    kind: "job".into(),
                                    name: target_name,
                                    job_run_id: run_id,
                                    worker: None,
                                    class: None,
                                    id: None,
                                    lsn: None,
                                    output_utf8: None,
                                    output_b64: None,
                                },
                            )
                        }
                        Ok(r) => r,
                        Err(_) => HttpResponse::error(503, "job run cancelled"),
                    };
                    let _ = reply.send(resp);
                });
                return;
            }
            // 2. Otherwise resolve a Workflow / DO class (`worker/class` or unique `class`).
            let resolved: Option<(WorkerName, String)> =
                if let Some((w, c)) = target_name.split_once('/') {
                    let wn = WorkerName(w.to_string());
                    self.engine
                        .state
                        .workers
                        .get(&wn)
                        .filter(|wk| wk.spec.do_classes.iter().any(|cls| cls.name == c))
                        .map(|_| (wn, c.to_string()))
                } else {
                    let mut wf_matches = Vec::new();
                    let mut any_matches = Vec::new();
                    for w in self.engine.state.workers.values() {
                        for cls in &w.spec.do_classes {
                            if cls.name == target_name {
                                if cls.workflow {
                                    wf_matches.push((w.name.clone(), cls.name.clone()));
                                }
                                any_matches.push((w.name.clone(), cls.name.clone()));
                            }
                        }
                    }
                    if wf_matches.len() == 1 {
                        wf_matches.into_iter().next()
                    } else if any_matches.len() == 1 {
                        any_matches.into_iter().next()
                    } else {
                        None
                    }
                };
            let Some((worker, class)) = resolved else {
                let _ = reply.send(HttpResponse::error(
                    404,
                    format!(
                        "no registered job definition or workflow/DO class named '{target_name}'"
                    ),
                ));
                return;
            };
            let instance_id = run_req
                .id
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| format!("run-{}", now_ms()));
            let payload = if let Some(b64) = run_req.input_b64 {
                match base64::engine::general_purpose::STANDARD.decode(&b64) {
                    Ok(b) => b,
                    Err(e) => {
                        let _ =
                            reply.send(HttpResponse::error(400, format!("invalid input_b64: {e}")));
                        return;
                    }
                }
            } else if let Some(txt) = run_req.input {
                txt.into_bytes()
            } else {
                Vec::new()
            };
            let key = ObjectKey::new(worker.0.clone(), class.clone(), instance_id.clone());
            let gw = self.do_gateway.clone();
            let async_mode = run_req.async_mode;
            let timeout_ms = run_req.timeout_ms;
            tokio::spawn(async move {
                let resp = if async_mode {
                    match gw.invoke_cast(&key, payload).await {
                        Ok(()) => HttpResponse::json(
                            200,
                            &RunWorkloadResponse {
                                kind: "workflow".into(),
                                name: target_name,
                                job_run_id: None,
                                worker: Some(worker.0),
                                class: Some(class),
                                id: Some(instance_id),
                                lsn: None,
                                output_utf8: None,
                                output_b64: None,
                            },
                        ),
                        Err(e) => map_do_exec_http_err(e),
                    }
                } else {
                    let timeout = timeout_ms
                        .map(Duration::from_millis)
                        .unwrap_or_else(|| gw.worker_reply_timeout(&key.worker));
                    match gw.invoke_call(&key, None, payload, timeout, true).await {
                        Ok((lsn, out_bytes)) => HttpResponse::json(
                            200,
                            &RunWorkloadResponse {
                                kind: "workflow".into(),
                                name: target_name,
                                job_run_id: None,
                                worker: Some(worker.0),
                                class: Some(class),
                                id: Some(instance_id),
                                lsn: Some(lsn),
                                output_utf8: String::from_utf8(out_bytes.clone()).ok(),
                                output_b64: Some(
                                    base64::engine::general_purpose::STANDARD.encode(&out_bytes),
                                ),
                            },
                        ),
                        Err(e) => map_do_exec_http_err(e),
                    }
                };
                let _ = reply.send(resp);
            });
            return;
        }

        if segs.as_slice() == ["v1", "jobs", "run", segs.get(3).copied().unwrap_or("")]
            && segs.len() == 4
            && req.method == "POST"
        {
            let name = percent_decode_segment(segs[3]);
            let body = if req.body.is_empty() {
                RunJobByNameRequest::default()
            } else {
                match parse_json::<RunJobByNameRequest>(&req.body, "RunJobByNameRequest") {
                    Ok(r) => r,
                    Err(resp) => {
                        let _ = reply.send(resp);
                        return;
                    }
                }
            };
            if body.env.contains_key("ALAKIR_CI_JOB") {
                let _ = reply.send(HttpResponse::error(
                    403,
                    "ALAKIR_CI_JOB env var is reserved for internal CI workers",
                ));
                return;
            }
            self.propose_linearizable(
                Command::RunJobByName {
                    name,
                    env_override: body.env,
                    now_ms: now_ms(),
                },
                reply,
            );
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

        if is_join {
            match parse_json::<JoinRequest>(&req.body, "JoinRequest") {
                Ok(j) => self.handle_join(j, reply),
                Err(resp) => {
                    let _ = reply.send(resp);
                }
            }
            return;
        }

        if req.method == "POST" && segs.as_slice() == ["v1", "raft", "backup"] {
            if !self.engine.is_leader() || !self.engine.raft.can_serve_linearizable_read() {
                let leader = self.engine.leader_id().map(|id| id.0);
                let _ = reply.send(HttpResponse::json(
                    503,
                    &serde_json::json!({
                        "error": "not cluster leader",
                        "leader_id": leader,
                    }),
                ));
                return;
            }
            let target = self.raft_backup_target.clone();
            let secret_key = self.secret_key.clone();
            let durable_idx = self.engine.durable_applied_index();
            let hdr = crate::raft_backup::RaftBackupHeader {
                leader_term: self.engine.raft.current_term(),
                applied_index: self.engine.applied_index(),
                created_at_ms: now_ms(),
            };
            let state = self.engine.state.clone();
            let backup_state = self.raft_backup_state.clone();
            tokio::spawn(async move {
                let resp = match crate::raft_backup::upload_raft_backup(
                    &target,
                    &secret_key,
                    hdr,
                    &state,
                    true,
                )
                .await
                {
                    Ok(res) => {
                        let mut st = backup_state.lock().await;
                        if (hdr.leader_term, durable_idx) > *st {
                            *st = (hdr.leader_term, durable_idx);
                        }
                        HttpResponse::json(200, &res)
                    }
                    Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {
                        HttpResponse::error(409, e.to_string())
                    }
                    Err(e) => HttpResponse::error(503, e.to_string()),
                };
                let _ = reply.send(resp);
            });
            return;
        }

        if req.method == "GET" && segs.as_slice() == ["v1", "costs"] {
            let my_id = self.node_cfg.node_id;
            let token = self.node_cfg.api_token.clone();
            let do_shards = self.do_shards.clone();
            let cas = self.cas.clone();
            let peer_addrs: Vec<(NodeId, String)> = self
                .engine
                .state
                .nodes
                .values()
                .filter(|n| n.id != my_id && n.status == NodeStatus::Ready)
                .filter_map(|n| n.labels.get("_api_addr").cloned().map(|addr| (n.id, addr)))
                .collect();
            tokio::spawn(async move {
                let local_storage = do_shards
                    .lock()
                    .await
                    .led_pack_bytes()
                    .saturating_add(cas.usage().used);
                let local_cost = crate::pg_archive::s3_cost_snapshot(local_storage);
                let mut nodes = BTreeMap::new();
                nodes.insert(my_id, local_cost);

                let mut handles = Vec::with_capacity(peer_addrs.len());
                for (pid, addr) in peer_addrs {
                    let tok = token.clone();
                    handles.push(tokio::spawn(async move {
                        let res = tokio::time::timeout(
                            Duration::from_millis(600),
                            crate::http::http_request_with_auth(
                                &addr,
                                "GET",
                                "/v1/metrics",
                                None,
                                tok.as_deref(),
                            ),
                        )
                        .await;
                        match res {
                            Ok(Ok(resp)) if resp.status == 200 => {
                                serde_json::from_slice::<MetricsResponse>(&resp.body)
                                    .ok()
                                    .map(|m| (pid, m.s3_cost))
                            }
                            _ => None,
                        }
                    }));
                }
                for h in handles {
                    if let Ok(Some((pid, cost))) = h.await {
                        nodes.insert(pid, cost);
                    }
                }
                let cluster_total =
                    crate::pg_archive::S3CostSnapshot::merge_cluster(nodes.values());
                let _ = reply.send(HttpResponse::json(
                    200,
                    &ClusterS3CostResponse {
                        timestamp_ms: now_ms(),
                        cluster_total,
                        nodes,
                    },
                ));
            });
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
                let (do_layer_cache, led_pack_bytes) = {
                    let guard = self.do_shards.lock().await;
                    (guard.layer_cache_usage(), guard.led_pack_bytes())
                };
                let cas_disk = self.cas.usage();
                let nix_disk = self.nix_cache.usage();
                let storage_bytes = led_pack_bytes
                    .saturating_add(cas_disk.used)
                    .saturating_add(nix_disk.used);
                let caches = NodeCacheMetrics {
                    cas_disk,
                    neon_page_cache: self.neon_compute.page_cache_usage().await,
                    neon_layer_cache: self.neon.lock().await.layer_cache_usage(),
                    do_layer_cache,
                };
                HttpResponse::json(
                    200,
                    &MetricsResponse {
                        node_id: self.node_cfg.node_id,
                        timestamp_ms: now_ms(),
                        host: collect_host_metrics(),
                        allocs,
                        caches,
                        s3_cost: crate::pg_archive::s3_cost_snapshot(storage_bytes),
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
                        durable_applied_index: self.engine.durable_applied_index(),
                        voters: self.engine.raft.config().voters.iter().copied().collect(),
                        learners: self.engine.raft.config().learners.iter().copied().collect(),
                        state: self.engine.state.clone(),
                        routes,
                        service_endpoints,
                    },
                )
            }
            ("GET", ["v1", "graph"]) => {
                let graph = CapabilityGraph::from_state(&self.engine.state);
                if query.split('&').any(|kv| kv == "format=dot") {
                    HttpResponse::text(200, "text/plain; charset=utf-8", graph.to_dot())
                } else {
                    HttpResponse::json(200, &graph)
                }
            }
            ("POST", ["v1", "apps", "deploy"]) => {
                match parse_json::<AppDeployRequest>(&req.body, "AppDeployRequest") {
                    Ok(bundle) => {
                        // 1. Validate the full cross-resource capability graph fail-closed BEFORE any mutation!
                        let mut known = KnownResources::from_state(&self.engine.state);
                        for db in &bundle.databases {
                            known.add_database(db.name.clone());
                        }
                        for svc in &bundle.services {
                            known.add_service(svc.name.clone());
                        }
                        for w in &bundle.workers {
                            known.add_worker(w);
                        }
                        let mut violations = Vec::new();
                        for svc in &bundle.services {
                            if let Some(msg) = validate_public_service_spec(svc) {
                                violations.push(format!("service:{}: {msg}", svc.name.0));
                            }
                            violations.extend(validate_service_capabilities(svc, &known));
                        }
                        for w in &bundle.workers {
                            violations.extend(validate_worker_capabilities(w, &known));
                        }
                        for job in &bundle.jobs {
                            if let Some(msg) = validate_public_job_spec(job, false) {
                                violations.push(format!("job:{}: {msg}", job.name));
                            }
                            violations.extend(validate_job_capabilities(job, &known));
                        }
                        for c in &bundle.crons {
                            if let Err(e) = CronSchedule::parse(&c.schedule) {
                                violations.push(format!("cron:{}: invalid schedule: {e}", c.name));
                            }
                            if let Some(msg) = validate_public_job_spec(&c.job, false) {
                                violations.push(format!("cron:{}: {msg}", c.name));
                            }
                            violations.extend(validate_job_capabilities(&c.job, &known));
                        }
                        if !violations.is_empty() {
                            HttpResponse::json(
                                400,
                                &serde_json::json!({
                                    "error": format!("capability validation failed: {}", violations.join("; ")),
                                    "violations": violations,
                                }),
                            )
                        } else {
                            let mut err_resp = None;
                            let now = now_ms();
                            // 2. Create any new databases first so their secrets exist.
                            for db in &bundle.databases {
                                if !self.engine.state.databases.contains_key(&db.name) {
                                    let r = self.handle_create_database(db.clone());
                                    if r.status >= 400 {
                                        err_resp = Some(r);
                                        break;
                                    }
                                }
                            }
                            // 3. Ensure DO shards exist if deploying workers.
                            if err_resp.is_none()
                                && !bundle.workers.is_empty()
                                && self.engine.state.do_shards.is_empty()
                                && self.engine.is_leader()
                            {
                                let _ = self.bootstrap_do_shards_if_empty();
                            }
                            // 4. Deploy services, workers, job definitions, and crons.
                            if err_resp.is_none() {
                                for svc in &bundle.services {
                                    let r = self.propose_or_forward(Command::DeployService {
                                        spec: svc.clone(),
                                    });
                                    if r.status >= 400 {
                                        err_resp = Some(r);
                                        break;
                                    }
                                }
                            }
                            if err_resp.is_none() {
                                for w in &bundle.workers {
                                    let r = self.propose_or_forward(Command::DeployWorker {
                                        spec: w.clone(),
                                        now_ms: now,
                                    });
                                    if r.status >= 400 {
                                        err_resp = Some(r);
                                        break;
                                    }
                                }
                            }
                            if err_resp.is_none() {
                                for job in &bundle.jobs {
                                    let r = self.propose_or_forward(Command::UpsertJobDef {
                                        spec: job.clone(),
                                        now_ms: now,
                                    });
                                    if r.status >= 400 {
                                        err_resp = Some(r);
                                        break;
                                    }
                                }
                            }
                            if err_resp.is_none() {
                                for c in &bundle.crons {
                                    let r = self.propose_or_forward(Command::UpsertCron {
                                        cron: CronJob {
                                            name: CronName(c.name.clone()),
                                            schedule: c.schedule.clone(),
                                            job: c.job.clone(),
                                            concurrency: c.concurrency,
                                            paused: c.paused,
                                            created_at_ms: now,
                                            last_scheduled_slot_ms: None,
                                        },
                                    });
                                    if r.status >= 400 {
                                        err_resp = Some(r);
                                        break;
                                    }
                                }
                            }
                            match err_resp {
                                Some(r) => r,
                                None => HttpResponse::json(
                                    200,
                                    &AppDeployResponse {
                                        ok: true,
                                        databases: bundle.databases.len(),
                                        services: bundle.services.len(),
                                        workers: bundle.workers.len(),
                                        jobs: bundle.jobs.len(),
                                        crons: bundle.crons.len(),
                                    },
                                ),
                            }
                        }
                    }
                    Err(resp) => resp,
                }
            }
            ("POST", ["v1", "deploy"]) => {
                match parse_json::<ServiceSpec>(&req.body, "ServiceSpec") {
                    Ok(spec) => {
                        if let Some(msg) = validate_public_service_spec(&spec) {
                            HttpResponse::error(403, msg)
                        } else {
                            let mut known = KnownResources::from_state(&self.engine.state);
                            known.add_service(spec.name.clone());
                            let cap_errs = validate_service_capabilities(&spec, &known);
                            if !cap_errs.is_empty() {
                                HttpResponse::json(
                                    400,
                                    &serde_json::json!({
                                        "error": format!("capability validation failed: {}", cap_errs.join("; ")),
                                        "violations": cap_errs,
                                    }),
                                )
                            } else {
                                self.propose_or_forward(Command::DeployService { spec })
                            }
                        }
                    }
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
            ("PUT", ["v1", "secrets", rest @ ..]) if !rest.is_empty() => {
                let name = rest
                    .iter()
                    .map(|s| percent_decode_segment(s))
                    .collect::<Vec<_>>()
                    .join("/");
                match parse_json::<SetSecretRequest>(&req.body, "secret body") {
                    Ok(body) => {
                        let aad = format!("secret:{name}");
                        match self.secret_key.encrypt(aad.as_bytes(), &body.value) {
                            Ok(encrypted_blob) => self.propose_or_forward(Command::SetSecret {
                                name: SecretName(name),
                                encrypted_blob,
                            }),
                            Err(e) => HttpResponse::error(500, format!("encrypt failed: {e}")),
                        }
                    }
                    Err(resp) => resp,
                }
            }
            ("DELETE", ["v1", "secrets", rest @ ..]) if !rest.is_empty() => {
                let name = rest
                    .iter()
                    .map(|s| percent_decode_segment(s))
                    .collect::<Vec<_>>()
                    .join("/");
                self.propose_or_forward(Command::DeleteSecret {
                    name: SecretName(name),
                })
            }
            ("POST", ["v1", "jobs", "status"]) => {
                match parse_json::<JobStatusBatchRequest>(&req.body, "JobStatusBatchRequest") {
                    Ok(body) => {
                        let mut jobs = BTreeMap::new();
                        for jid in body.ids {
                            if let Some(job) = self.engine.state.jobs.get(&JobRunId(jid)) {
                                let node_id = job_worker_node(&self.engine.state, job);
                                jobs.insert(
                                    jid,
                                    JobStatusEntry {
                                        id: jid,
                                        status: job.status.clone(),
                                        node_id,
                                        attempts: job.attempts,
                                        finished_at_ms: job.finished_at_ms,
                                    },
                                );
                            }
                        }
                        HttpResponse::json(
                            200,
                            &JobStatusBatchResponse {
                                next_job_id: self.engine.state.next_job_id,
                                jobs,
                            },
                        )
                    }
                    Err(resp) => resp,
                }
            }
            ("GET", ["v1", "jobs", raw_id]) => match raw_id.parse::<u64>() {
                Ok(jid) => {
                    if let Some(job) = self.engine.state.jobs.get(&JobRunId(jid)) {
                        let entry = JobStatusEntry {
                            id: jid,
                            status: job.status.clone(),
                            node_id: job_worker_node(&self.engine.state, job),
                            attempts: job.attempts,
                            finished_at_ms: job.finished_at_ms,
                        };
                        HttpResponse::json(200, &entry)
                    } else {
                        HttpResponse::json(
                            404,
                            &serde_json::json!({
                                "error": "job not found",
                                "job_not_found": true,
                                "next_job_id": self.engine.state.next_job_id,
                            }),
                        )
                    }
                }
                Err(_) => HttpResponse::error(400, "invalid job id"),
            },
            ("POST", ["v1", "jobs", raw_id, "cancel"]) => match raw_id.parse::<u64>() {
                Ok(jid) => {
                    let job_id = JobRunId(jid);
                    if let Some(job) = self.engine.state.jobs.get(&job_id).cloned() {
                        if let JobStatus::Running { alloc_id } = job.status {
                            let _ = self.propose_or_forward(Command::SetAllocDesired {
                                id: alloc_id,
                                desired: AllocDesired::Stop,
                            });
                        }
                        if !job.status.is_terminal() {
                            self.propose_or_forward(Command::FinishJob {
                                id: job_id,
                                succeeded: false,
                                reason: Some("cancelled".into()),
                                now_ms: now_ms(),
                            })
                        } else {
                            HttpResponse::json(
                                200,
                                &serde_json::json!({ "ok": true, "already_terminal": true }),
                            )
                        }
                    } else {
                        HttpResponse::json(
                            200,
                            &serde_json::json!({ "ok": true, "job_not_found": true }),
                        )
                    }
                }
                Err(_) => HttpResponse::error(400, "invalid job id"),
            },
            ("POST", ["v1", "jobs"]) => match parse_json::<JobSpec>(&req.body, "JobSpec") {
                Ok(spec) => {
                    let trusted_internal = self.is_trusted_internal_req(&req);
                    if let Some(msg) = validate_public_job_spec(&spec, trusted_internal) {
                        HttpResponse::error(403, msg)
                    } else {
                        let known = KnownResources::from_state(&self.engine.state);
                        let cap_errs = validate_job_capabilities(&spec, &known);
                        if !cap_errs.is_empty() {
                            HttpResponse::json(
                                400,
                                &serde_json::json!({
                                    "error": format!("capability validation failed: {}", cap_errs.join("; ")),
                                    "violations": cap_errs,
                                }),
                            )
                        } else {
                            self.propose_or_forward(Command::RunJob {
                                spec,
                                trigger: JobTrigger::Manual,
                                now_ms: now_ms(),
                            })
                        }
                    }
                }
                Err(resp) => resp,
            },
            ("POST", ["v1", "jobs", "defs"]) => match parse_json::<JobSpec>(&req.body, "JobSpec") {
                Ok(spec) => {
                    if let Some(msg) = validate_public_job_spec(&spec, false) {
                        HttpResponse::error(403, msg)
                    } else {
                        let known = KnownResources::from_state(&self.engine.state);
                        let cap_errs = validate_job_capabilities(&spec, &known);
                        if !cap_errs.is_empty() {
                            HttpResponse::json(
                                400,
                                &serde_json::json!({
                                    "error": format!("capability validation failed: {}", cap_errs.join("; ")),
                                    "violations": cap_errs,
                                }),
                            )
                        } else {
                            self.propose_or_forward(Command::UpsertJobDef {
                                spec,
                                now_ms: now_ms(),
                            })
                        }
                    }
                }
                Err(resp) => resp,
            },
            ("DELETE", ["v1", "jobs", "defs", name]) => {
                self.propose_or_forward(Command::DeleteJobDef {
                    name: percent_decode_segment(name),
                })
            }
            ("PUT", ["v1", "crons", name]) => {
                match parse_json::<UpsertCronRequest>(&req.body, "UpsertCronRequest") {
                    Ok(body) => {
                        if let Some(msg) = validate_public_job_spec(&body.job, false) {
                            HttpResponse::error(403, msg)
                        } else {
                            match CronSchedule::parse(&body.schedule) {
                                Err(e) => {
                                    HttpResponse::error(400, format!("invalid cron schedule: {e}"))
                                }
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
                            }
                        }
                    }
                    Err(resp) => resp,
                }
            }
            ("DELETE", ["v1", "crons", name]) => self.propose_or_forward(Command::DeleteCron {
                name: CronName((*name).to_string()),
            }),
            ("GET", ["v1", "databases"]) => {
                let views: Vec<DatabaseView> = self
                    .engine
                    .state
                    .databases
                    .values()
                    .map(|db| self.build_database_view(db))
                    .collect();
                HttpResponse::json(200, &views)
            }
            ("POST", ["v1", "databases"]) => match parse_json::<PgSpec>(&req.body, "PgSpec") {
                Ok(spec) => self.handle_create_database(spec),
                Err(resp) => resp,
            },
            ("GET", ["v1", "databases", name]) => {
                let db_name = DbName((*name).to_string());
                match self.engine.state.databases.get(&db_name) {
                    Some(db) => HttpResponse::json(200, &self.build_database_view(db)),
                    None => HttpResponse::error(404, format!("database not found: {name}")),
                }
            }
            ("GET", ["v1", "databases", name, "url"]) => {
                let db_name = DbName((*name).to_string());
                match self.engine.state.databases.get(&db_name) {
                    Some(db) => match self.decrypt_secret_string(&db.url_secret) {
                        Some(url) => HttpResponse::json(
                            200,
                            &DatabaseUrlResponse {
                                name: db_name.clone(),
                                url,
                                vip: service_vip(&pg_service_name(&db_name)),
                            },
                        ),
                        None => {
                            HttpResponse::error(500, "database URL secret missing or unreadable")
                        }
                    },
                    None => HttpResponse::error(404, format!("database not found: {name}")),
                }
            }
            ("DELETE", ["v1", "databases", name]) => {
                let db_name = DbName((*name).to_string());
                for sec in [
                    db_url_secret_name(&db_name),
                    db_password_secret_name(&db_name),
                ] {
                    self.submit_command(Command::DeleteSecret { name: sec });
                }
                self.propose_or_forward(Command::DeleteDatabase { name: db_name })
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
            ("DELETE", ["v1", "nodes", raw_id]) => match raw_id.parse::<u64>() {
                Err(_) => HttpResponse::error(400, "invalid node id"),
                Ok(id) => self.handle_remove_node(NodeId(id)),
            },
            ("GET", ["v1", "logs", "worker", worker]) => {
                let w = WorkerName((*worker).to_string());
                let lines: usize = query
                    .split('&')
                    .find_map(|kv| kv.strip_prefix("lines="))
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(100);
                let class_filter = query
                    .split('&')
                    .find_map(|kv| kv.strip_prefix("class="))
                    .map(percent_decode_segment);
                let id_filter = query
                    .split('&')
                    .find_map(|kv| kv.strip_prefix("id="))
                    .map(percent_decode_segment);
                let entries = self.do_gateway.runtime.read_worker_logs(
                    &w,
                    lines,
                    class_filter.as_deref(),
                    id_filter.as_deref(),
                );
                HttpResponse::json(200, &WorkerLogsResponse { worker: w, entries })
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
        CommandOutcome::JobRun(id) => {
            HttpResponse::json(200, &serde_json::json!({ "job_run_id": id.0 }))
        }
        CommandOutcome::Conflict => {
            HttpResponse::error(409, "conflict: CAS version or lease precondition failed")
        }
    }
}

/// Reject privileged internal-CI fields, empty `store_path`, or absolute `exec[0]` on public
/// job submission endpoints so callers can never spoof `ALAKIR_CI_JOB` or execute arbitrary host binaries.
fn validate_public_job_spec(spec: &JobSpec, allow_internal_ci: bool) -> Option<String> {
    let wants_internal = spec.internal_ci || spec.env.contains_key("ALAKIR_CI_JOB");
    if wants_internal {
        if !allow_internal_ci {
            return Some(
                "internal_ci / ALAKIR_CI_JOB is reserved for daemon-internal CI workflows"
                    .to_string(),
            );
        }
        if spec.exec.get(1).map(String::as_str) != Some("_ci-exec") {
            return Some("internal CI jobs must invoke `_ci-exec`".to_string());
        }
        return None;
    }
    if spec.store_path.0.is_empty() {
        return Some("job spec requires non-empty store_path".to_string());
    }
    if spec
        .exec
        .first()
        .is_some_and(|e| std::path::Path::new(e).is_absolute())
    {
        return Some("job spec exec[0] must be relative to store_path".to_string());
    }
    None
}

fn validate_public_service_spec(spec: &ServiceSpec) -> Option<String> {
    if spec.internal_ci || spec.env.contains_key("ALAKIR_CI_JOB") {
        return Some(
            "internal_ci / ALAKIR_CI_JOB is reserved for daemon-internal CI workflows".to_string(),
        );
    }
    if spec.store_path.0.is_empty() {
        return Some("service spec requires non-empty store_path".to_string());
    }
    if spec
        .exec
        .first()
        .is_some_and(|e| std::path::Path::new(e).is_absolute())
    {
        return Some("service spec exec[0] must be relative to store_path".to_string());
    }
    if let Some(pre) = &spec.pre_deploy {
        return validate_public_job_spec(pre, false);
    }
    None
}

/// Resolve the worker `NodeId` assigned to a `JobRun` from its active or most recent `OneShot` alloc.
fn job_worker_node(state: &ClusterState, job: &JobRun) -> Option<NodeId> {
    if let JobStatus::Running { alloc_id } = job.status
        && let Some(a) = state.allocs.get(&alloc_id)
    {
        return Some(a.node_id);
    }
    state
        .allocs
        .values()
        .filter(|a| matches!(a.kind, AllocKind::OneShot { job_run_id } if job_run_id == job.id))
        .max_by_key(|a| a.id)
        .map(|a| a.node_id)
}

/// Forward a linearizable lease `Command` from a Core Raft follower to the leader API.
async fn forward_control_lease_cmd(
    peers: Vec<String>,
    api_token: Option<String>,
    cmd: Command,
) -> HttpResponse {
    let (path, payload) = match cmd {
        Command::AcquireLease {
            name,
            holder,
            ttl_ms,
            ..
        } => (
            "/v1/leases/acquire",
            serde_json::to_value(LeaseAcquireRequest {
                name,
                holder,
                ttl_ms,
            }),
        ),
        Command::RenewLease {
            name,
            holder,
            fence_token,
            ttl_ms,
            ..
        } => (
            "/v1/leases/renew",
            serde_json::to_value(LeaseRenewRequest {
                name,
                holder,
                fence_token,
                ttl_ms,
            }),
        ),
        Command::ReleaseLease {
            name,
            holder,
            fence_token,
        } => (
            "/v1/leases/release",
            serde_json::to_value(LeaseReleaseRequest {
                name,
                holder,
                fence_token,
            }),
        ),
        _ => return HttpResponse::error(503, "not cluster leader"),
    };
    let Ok(payload) = payload else {
        return HttpResponse::error(500, "failed to encode lease request");
    };
    let mut last_err = "no reachable cluster leader".to_string();
    for addr in peers {
        let client = crate::api::ApiClient::new(addr).with_token(api_token.clone());
        match tokio::time::timeout(
            Duration::from_millis(1500),
            client.post::<serde_json::Value, serde_json::Value>(path, &payload),
        )
        .await
        {
            Ok(Ok(val)) => return HttpResponse::json(200, &val),
            Ok(Err(e)) if e.to_string().contains("HTTP 409:") => {
                return HttpResponse::error(409, "lease conflict");
            }
            Ok(Err(e)) => last_err = e.to_string(),
            Err(_) => last_err = "lease forward timed out".to_string(),
        }
    }
    HttpResponse::error(503, last_err)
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
    mut neon_req_rx: mpsc::Receiver<NeonDaemonReq>,
    mut do_req_rx: mpsc::Receiver<DoDaemonReq>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> io::Result<()> {
    let mut tick_interval = tokio::time::interval(Duration::from_millis(50));
    tick_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut reconcile_counter: u64 = 0;
    let raft_backup_every_ticks: u64 =
        ((crate::raft_backup::configured_raft_backup_secs().saturating_mul(1000)) / 50).max(1);

    // Sync WireGuard + ingress right away if we loaded persisted state, and pre-warm any Wasm workers.
    ctx.sync_peers_and_wg();
    ctx.do_gateway.prewarm_workers();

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

                // Drive Multi-Raft Safekeeper & DO Shard heartbeat/election timers on every 50ms tick.
                {
                    let mut neon = ctx.neon.lock().await;
                    neon.tick_all(&ctx.peer_transport);
                }
                {
                    let mut do_shards = ctx.do_shards.lock().await;
                    do_shards.tick_all(&ctx.peer_transport);
                }

                // Auto-register self on a freshly bootstrapped cluster once prior WAL entries have replayed.
                if ctx.engine.raft.can_serve_linearizable_read()
                    && ctx.engine.applied_index() >= ctx.engine.raft.commit_index()
                    && !ctx.engine.state.nodes.contains_key(&ctx.node_cfg.node_id)
                {
                    let mut labels = ctx.node_cfg.labels.clone();
                    labels.insert("_api_addr".into(), ctx.actual_api_addr.clone());
                    labels
                        .entry("system".into())
                        .or_insert_with(|| host_nix_system().to_string());
                    let add_self = Command::AddNode {
                        id: ctx.node_cfg.node_id,
                        role: ctx.node_cfg.role,
                        wg_pubkey: ctx.node_cfg.wg_pubkey.clone(),
                        control_addr: ctx.actual_peer_addr.clone(),
                        labels,
                        capacity: detect_host_capacity(),
                    };
                    let _ = ctx.step(NodeEvent::Propose(add_self))?;
                }

                reconcile_counter += 1;
                // Ensure this node's `_api_addr` and Nix `system` labels are published so peers can
                // route Safekeeper/PageServer RPCs and architecture-aware CI builds across all nodes.
                if reconcile_counter.is_multiple_of(8)
                    && let Some(me) = ctx.engine.state.nodes.get(&ctx.node_cfg.node_id).cloned()
                    && (me.labels.get("_api_addr").map(String::as_str)
                        != Some(ctx.actual_api_addr.as_str())
                        || me.labels.get("system").map(String::as_str) != Some(host_nix_system()))
                {
                    let mut labels = me.labels;
                    labels.insert("_api_addr".into(), ctx.actual_api_addr.clone());
                    labels.insert("system".into(), host_nix_system().to_string());
                    ctx.submit_command(Command::UpdateNodeCapacity {
                        id: ctx.node_cfg.node_id,
                        capacity: me.capacity,
                        labels,
                    });
                }
                if state_updated || reconcile_counter.is_multiple_of(4) {
                    ctx.reconcile_local_runtime(now).await?;
                    ctx.maybe_trigger_cert_issuance(now);
                }
                if state_updated || reconcile_counter.is_multiple_of(5) {
                    ctx.reconcile_local_neon(now, reconcile_counter.is_multiple_of(10)).await;
                    ctx.reconcile_local_do_shards().await;
                }
                if reconcile_counter.is_multiple_of(raft_backup_every_ticks)
                    && ctx.engine.is_leader()
                    && ctx.engine.raft.can_serve_linearizable_read()
                    && !ctx.raft_backup_inflight.load(Ordering::Acquire)
                {
                    let term = ctx.engine.raft.current_term();
                    let applied = ctx.engine.applied_index();
                    let durable_idx = ctx.engine.durable_applied_index();
                    let (_prev_term, prev_idx) = *ctx.raft_backup_state.lock().await;
                    if durable_idx > prev_idx
                        && ctx
                            .raft_backup_inflight
                            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                            .is_ok()
                    {
                        let target = ctx.raft_backup_target.clone();
                        let secret_key = ctx.secret_key.clone();
                        let state_snap = ctx.engine.state.clone();
                        let backup_state = ctx.raft_backup_state.clone();
                        let inflight = ctx.raft_backup_inflight.clone();
                        let hdr = crate::raft_backup::RaftBackupHeader {
                            leader_term: term,
                            applied_index: applied,
                            created_at_ms: now,
                        };
                        tokio::spawn(async move {
                            // Always check remote `(leader_term, applied_index)` header before
                            // overwriting so a SIGSTOP'd deposed leader can never clobber a newer
                            // leader's backup!
                            match crate::raft_backup::upload_raft_backup(
                                &target,
                                &secret_key,
                                hdr,
                                &state_snap,
                                true,
                            )
                            .await
                            {
                                Ok(_) => {
                                    let mut st = backup_state.lock().await;
                                    if (hdr.leader_term, durable_idx) > *st {
                                        *st = (hdr.leader_term, durable_idx);
                                    }
                                }
                                Err(e) => {
                                    eprintln!(
                                        "alakir: Core Raft S3 backup failed (term={term}, idx={applied}): {e}"
                                    );
                                }
                            }
                            inflight.store(false, Ordering::Release);
                        });
                    }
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
                    PeerFrame::Raft {
                        from,
                        from_addr,
                        msg,
                    } => {
                        // Learn return route for a newly joined leader/candidate before stepping
                        // Raft so a lagging follower that hasn't applied `AddNode(from)` yet can
                        // immediately send `AppendResp`/`VoteResp` back and catch up!
                        if let Some(addr) = from_addr
                            && from != ctx.node_cfg.node_id
                            && !ctx.peer_transport.has_peer(from)
                        {
                            let rpc_term = match msg.as_ref() {
                                RaftMsg::AppendReq(r) => Some(r.term),
                                RaftMsg::SnapshotReq(r) => Some(r.term),
                                RaftMsg::VoteReq(r) => Some(r.term),
                                _ => None,
                            };
                            if rpc_term.is_some_and(|t| t >= ctx.engine.raft.current_term()) {
                                ctx.peer_transport.upsert_peer(from, addr);
                            }
                        }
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
                    PeerFrame::SafekeeperRaft {
                        db,
                        branch,
                        from,
                        msg,
                    } => {
                        let mut neon = ctx.neon.lock().await;
                        neon.on_raft_message(db, branch, from, *msg, &ctx.peer_transport);
                    }
                    PeerFrame::DoShardRaft { shard, from, msg } => {
                        let mut do_shards = ctx.do_shards.lock().await;
                        do_shards.on_raft_message(shard, from, *msg, &ctx.peer_transport);
                    }
                    PeerFrame::WakeDo { .. } => {}
                }
            }
            Some(dreq) = do_req_rx.recv() => match dreq {
                DoDaemonReq::Propose { shard, cmd, reply } => {
                    let notify_key = match &cmd {
                        ShardCmd::CommitStep(sc) => Some(sc.key.clone()),
                        ShardCmd::EnqueueMsg { key, .. } => Some(key.clone()),
                        ShardCmd::DeliverEffect { key, .. } => Some(key.clone()),
                        _ => None,
                    };
                    let gw = ctx.do_gateway.clone();
                    let res = {
                        let mut mgr = ctx.do_shards.lock().await;
                        mgr.propose(shard, cmd, &ctx.peer_transport)
                    };
                    match res {
                        Ok(rx) => {
                            tokio::spawn(async move {
                                let out = rx.await.unwrap_or_else(|_| {
                                    DoShardProposalResult::Error("do shard waiter dropped".into())
                                });
                                if matches!(out, DoShardProposalResult::Applied(_))
                                    && let Some(k) = notify_key
                                {
                                    gw.notify_object(&k);
                                }
                                let _ = reply.send(out);
                            });
                        }
                        Err(e) => {
                            let _ = reply.send(e);
                        }
                    }
                }
                DoDaemonReq::ProposeBatch { shard, cmds, reply } => {
                    let res = {
                        let mut mgr = ctx.do_shards.lock().await;
                        mgr.propose_batch(shard, cmds, &ctx.peer_transport)
                    };
                    match res {
                        Ok(rxs) => {
                            tokio::spawn(async move {
                                let mut outcomes = Vec::with_capacity(rxs.len());
                                for rx in rxs {
                                    match rx.await {
                                        Ok(DoShardProposalResult::Applied(o)) => outcomes.push(o),
                                        Ok(other) => {
                                            let _ = reply.send(Err(other));
                                            return;
                                        }
                                        Err(_) => {
                                            let _ = reply.send(Err(DoShardProposalResult::Error(
                                                "do shard batch waiter dropped".into(),
                                            )));
                                            return;
                                        }
                                    }
                                }
                                let _ = reply.send(Ok(outcomes));
                            });
                        }
                        Err(e) => {
                            let _ = reply.send(Err(e));
                        }
                    }
                }
                DoDaemonReq::ReadIndex { shard, reply } => {
                    let res = {
                        let mut mgr = ctx.do_shards.lock().await;
                        mgr.read_index(shard, &ctx.peer_transport)
                    };
                    match res {
                        Ok(rx) => {
                            tokio::spawn(async move {
                                let out = match rx.await {
                                    Ok(Ok(idx)) => Ok(idx),
                                    Ok(Err(e)) => Err((None, e)),
                                    Err(_) => Err((None, "do shard read waiter dropped".into())),
                                };
                                let _ = reply.send(out);
                            });
                        }
                        Err(e) => {
                            let _ = reply.send(Err(e));
                        }
                    }
                }
                DoDaemonReq::EnsureDoShards { reply } => {
                    if !ctx.engine.state.do_shards.is_empty() {
                        let _ = reply.send(Ok(()));
                    } else if ctx.engine.is_leader() {
                        let _ = reply.send(ctx.bootstrap_do_shards_if_empty());
                    } else {
                        let leader_addr = ctx
                            .engine
                            .leader_id()
                            .and_then(|lid| ctx.engine.state.nodes.get(&lid))
                            .and_then(|n| n.labels.get("_api_addr"))
                            .cloned();
                        let api_token = ctx.node_cfg.api_token.clone();
                        tokio::spawn(async move {
                            let Some(addr) = leader_addr else {
                                let _ = reply.send(Err("no cluster leader available".into()));
                                return;
                            };
                            let client = crate::api::ApiClient::new(addr).with_token(api_token);
                            let res = client
                                .post::<serde_json::Value, serde_json::Value>(
                                    "/v1/do/shards/init",
                                    &serde_json::json!({}),
                                )
                                .await
                                .map(|_| ())
                                .map_err(|e| e.to_string());
                            let _ = reply.send(res);
                        });
                    }
                }
                DoDaemonReq::ProposeControl { cmd, reply } => {
                    if ctx.engine.is_leader() {
                        ctx.propose_linearizable(cmd, reply);
                    } else {
                        // Follower path: forward linearizable lease commands directly to the Core
                        // Raft leader first (falling back to other Ready peers) so neither DO
                        // workflows nor `ALAKIR_SOCK` callers stall on dead peers or see 503.
                        let my_id = ctx.node_cfg.node_id;
                        let leader_hint = ctx.engine.leader_id();
                        let mut peers: Vec<String> = Vec::new();
                        if let Some(lid) = leader_hint
                            && lid != my_id
                            && let Some(addr) = ctx
                                .engine
                                .state
                                .nodes
                                .get(&lid)
                                .and_then(|n| n.labels.get("_api_addr"))
                            && !addr.is_empty()
                        {
                            peers.push(addr.clone());
                        }
                        for node in ctx.engine.state.nodes.values() {
                            if node.id == my_id || node.status != NodeStatus::Ready {
                                continue;
                            }
                            if let Some(addr) = node.labels.get("_api_addr")
                                && !addr.is_empty()
                                && !peers.contains(addr)
                            {
                                peers.push(addr.clone());
                            }
                        }
                        let api_token = ctx.node_cfg.api_token.clone();
                        tokio::spawn(async move {
                            let resp = forward_control_lease_cmd(peers, api_token, cmd).await;
                            let _ = reply.send(resp);
                        });
                    }
                }
            },
            Some(nreq) = neon_req_rx.recv() => match nreq {
                NeonDaemonReq::SubmitCommand(cmd) => {
                    ctx.submit_command(*cmd);
                }
                NeonDaemonReq::ProposeWal {
                    db,
                    branch,
                    entry,
                    reply,
                } => {
                    let res = {
                        let mut neon = ctx.neon.lock().await;
                        neon.propose_wal(&db, &branch, entry, &ctx.peer_transport)
                    };
                    match res {
                        Ok(rx) => {
                            tokio::spawn(async move {
                                let out = rx.await.unwrap_or_else(|_| {
                                    SafekeeperAppendResult::Error("safekeeper waiter dropped".into())
                                });
                                let _ = reply.send(out);
                            });
                        }
                        Err(e) => {
                            let _ = reply.send(e);
                        }
                    }
                }
                NeonDaemonReq::ReadStatus { db, branch, reply } => {
                    let res = {
                        let mut neon = ctx.neon.lock().await;
                        neon.request_linearizable_status(&db, &branch, &ctx.peer_transport)
                    };
                    match res {
                        Ok(rx) => {
                            tokio::spawn(async move {
                                let out = match rx.await {
                                    Ok(Ok(st)) => Ok(st),
                                    Ok(Err(e)) => Err((None, e)),
                                    Err(_) => Err((None, "safekeeper read waiter dropped".into())),
                                };
                                let _ = reply.send(out);
                            });
                        }
                        Err(e) => {
                            let _ = reply.send(Err(e));
                        }
                    }
                }
            },
            Some(call) = api_rx.recv() => {
                ctx.handle_api(call.req, call.reply).await;
            }
        }
    }
    Ok(())
}

fn map_do_exec_http_err(err: DoExecError) -> HttpResponse {
    let status = match &err {
        DoExecError::NotFound(_) => 404,
        DoExecError::Conflict(_) => 409,
        DoExecError::Wasm(_) => 422,
        DoExecError::NotLeader { .. } | DoExecError::Unavailable(_) => 503,
    };
    HttpResponse::error(status, err.to_string())
}

fn generate_pg_password() -> io::Result<String> {
    let mut bytes = [0u8; 24];
    getrandom::getrandom(&mut bytes).map_err(|e| io::Error::other(e.to_string()))?;
    Ok(base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes))
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

async fn handle_nix_cache_http(
    nc: &NixBinaryCache,
    expected_token: Option<&str>,
    req: &HttpRequest,
    segs: &[&str],
) -> HttpResponse {
    if let Some(expected) = expected_token
        && req.auth_token.as_deref() != Some(expected)
    {
        return HttpResponse::error(401, "unauthorized: missing or invalid bearer token");
    }
    match (req.method.as_str(), segs) {
        ("GET", ["nix-cache", "nix-cache-info"]) => {
            HttpResponse::text(200, "text/x-nix-cache-info", nc.cache_info())
        }
        ("HEAD", ["nix-cache", "nix-cache-info"]) => {
            HttpResponse::head(200, "text/x-nix-cache-info", nc.cache_info().len() as u64)
        }
        ("GET", ["nix-cache", "pubkey"]) => HttpResponse::json(200, &nc.pubkey_response()),
        ("POST", ["nix-cache", "missing"]) => {
            match parse_json::<NixCacheMissingRequest>(&req.body, "NixCacheMissingRequest") {
                Ok(r) => match nc.missing_hashes(&r.hashes).await {
                    Ok(missing) => HttpResponse::json(200, &NixCacheMissingResponse { missing }),
                    Err(e) if e.kind() == io::ErrorKind::InvalidInput => {
                        HttpResponse::error(400, e.to_string())
                    }
                    Err(e) => HttpResponse::error(500, format!("nix-cache missing failed: {e}")),
                },
                Err(resp) => resp,
            }
        }
        ("POST", ["nix-cache", "invalidate"]) => {
            match parse_json::<NixCacheInvalidateRequest>(&req.body, "NixCacheInvalidateRequest") {
                Ok(r) => match nc.invalidate_hashes(&r.hashes).await {
                    Ok(invalidated) => {
                        HttpResponse::json(200, &NixCacheInvalidateResponse { invalidated })
                    }
                    Err(e) if e.kind() == io::ErrorKind::InvalidInput => {
                        HttpResponse::error(400, e.to_string())
                    }
                    Err(e) => HttpResponse::error(500, format!("nix-cache invalidate failed: {e}")),
                },
                Err(resp) => resp,
            }
        }
        ("HEAD", ["nix-cache", "nar", filename]) => match nc.head_nar(filename).await {
            Ok(Some(len)) => HttpResponse::head(200, "application/x-nix-nar", len),
            Ok(None) => HttpResponse::error(404, "nar not found"),
            Err(e) if e.kind() == io::ErrorKind::InvalidInput => {
                HttpResponse::error(400, e.to_string())
            }
            Err(e) => HttpResponse::error(500, format!("nix-cache head nar failed: {e}")),
        },
        ("GET", ["nix-cache", "nar", filename]) => match nc.get_nar(filename).await {
            Ok(Some(bytes)) => HttpResponse::bytes(200, "application/x-nix-nar", bytes),
            Ok(None) => HttpResponse::error(404, "nar not found"),
            Err(e) if e.kind() == io::ErrorKind::InvalidInput => {
                HttpResponse::error(400, e.to_string())
            }
            Err(e) => HttpResponse::error(500, format!("nix-cache get nar failed: {e}")),
        },
        ("PUT", ["nix-cache", "nar", filename]) => match nc.put_nar(filename, &req.body).await {
            Ok(()) => HttpResponse::text(200, "text/plain", ""),
            Err(e) if e.kind() == io::ErrorKind::InvalidInput => {
                HttpResponse::error(400, e.to_string())
            }
            Err(e) => HttpResponse::error(500, format!("nix-cache put nar failed: {e}")),
        },
        (m, ["nix-cache", entry]) if entry.ends_with(".narinfo") => {
            let hash = &entry[..entry.len() - ".narinfo".len()];
            match m {
                "HEAD" => match nc.head_narinfo(hash).await {
                    Ok(true) => HttpResponse::head(200, "text/x-nix-narinfo", 0),
                    Ok(false) => HttpResponse::error(404, "narinfo not found"),
                    Err(e) if e.kind() == io::ErrorKind::InvalidInput => {
                        HttpResponse::error(400, e.to_string())
                    }
                    Err(e) => {
                        HttpResponse::error(500, format!("nix-cache head narinfo failed: {e}"))
                    }
                },
                "GET" => match nc.get_narinfo(hash).await {
                    Ok(Some(bytes)) => HttpResponse::bytes(200, "text/x-nix-narinfo", bytes),
                    Ok(None) => HttpResponse::error(404, "narinfo not found"),
                    Err(e) if e.kind() == io::ErrorKind::InvalidInput => {
                        HttpResponse::error(400, e.to_string())
                    }
                    Err(e) => {
                        HttpResponse::error(500, format!("nix-cache get narinfo failed: {e}"))
                    }
                },
                "PUT" => match nc.put_narinfo(hash, &req.body).await {
                    Ok(_) => HttpResponse::text(200, "text/plain", ""),
                    Err(e)
                        if matches!(
                            e.kind(),
                            io::ErrorKind::InvalidInput | io::ErrorKind::InvalidData
                        ) =>
                    {
                        HttpResponse::error(400, e.to_string())
                    }
                    Err(e) => {
                        HttpResponse::error(500, format!("nix-cache put narinfo failed: {e}"))
                    }
                },
                "DELETE" => match nc.delete_narinfo(hash).await {
                    Ok(true) => HttpResponse::text(204, "text/plain", ""),
                    Ok(false) => HttpResponse::error(404, "narinfo not found"),
                    Err(e) if e.kind() == io::ErrorKind::InvalidInput => {
                        HttpResponse::error(400, e.to_string())
                    }
                    Err(e) => {
                        HttpResponse::error(500, format!("nix-cache delete narinfo failed: {e}"))
                    }
                },
                _ => HttpResponse::error(405, "method not allowed"),
            }
        }
        _ => HttpResponse::error(404, "not found"),
    }
}

fn decrypt_ci_github_creds_from(
    secrets: &BTreeMap<SecretName, alakir_core::types::SecretEntry>,
    secret_key: &SecretKey,
) -> GitHubCreds {
    let decrypt_secret = |name: &str| -> Option<String> {
        let aad = format!("secret:{name}");
        secrets
            .get(&SecretName(name.into()))
            .and_then(|sec| secret_key.decrypt(aad.as_bytes(), &sec.ciphertext).ok())
            .and_then(|b| String::from_utf8(b).ok())
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
    };
    GitHubCreds {
        app_id: decrypt_secret(SECRET_GH_APP_ID),
        private_key_pem: decrypt_secret(SECRET_GH_APP_PRIVATE_KEY),
        webhook_secret: decrypt_secret(SECRET_GH_WEBHOOK_SECRET),
        default_installation_id: decrypt_secret(SECRET_GH_INSTALLATION_ID)
            .and_then(|s| s.parse::<u64>().ok()),
        pat_token: decrypt_secret(SECRET_GH_TOKEN),
    }
}
