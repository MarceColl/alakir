use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use alakir_core::engine::EngineConfig;
use alakir_core::pg::pg_lease_name;
use alakir_core::schedule::ReconcileConfig;
use alakir_core::types::{
    AllocDesired, AllocObserved, ConcurrencyPolicy, DbName, DoClassSpec, Domain, JobSpec,
    JobStatus, JobTrigger, KvEntry, Lease, NodeRole, PgArchiveConfig, PgSpec, PgStorageMode,
    ServiceName, ServiceSpec, WorkerName, WorkerRoute,
};
use alakir_sdk::HttpRequest as SdkHttpRequest;
use base64::Engine as _;
use clap::{Args, Parser, Subcommand, ValueEnum};
use tokio::process::Command as TokioCommand;

use crate::api::{
    ApiClient, BranchView, CreateBranchRequest, DatabaseUrlResponse, DatabaseView,
    DeployWorkerRequest, DoEvictResponse, DoForkRequest, DoForkResponse, DoHttpCallRequest,
    DoHttpCallResponse, DoViewResponse, GcRequest, GcResponse, JoinRequest, JoinResponse,
    KvCasRequest, LeaseAcquireRequest, LeaseReleaseRequest, LeaseRenewRequest, LogsResponse,
    RollbackRequest, SetSecretRequest, SqlQueryRequest, StateResponse, UpsertCronRequest,
    WorkersListResponse,
};
use crate::config::NodeConfig;
use crate::daemon::spawn_daemon_full;
use crate::discovery::DiscoveryConfig;
use crate::do_shard::DoShardStatus;
use crate::ingress::IngressConfig;
use crate::ingress::tls::{AcmeHttp01Issuer, CertIssuer, SelfSignedIssuer};
use crate::neon_compute::QueryResult;
use crate::pg_archive::{ArchiveTarget, archive_wal_segment, restore_wal_segment};
use crate::runtime::mock::MockRuntime;
use crate::runtime::{UnitRuntime, detect_host_capacity};
use crate::wg::mock::MockWgRuntime;
use crate::wg::{DEFAULT_WG_PORT, WgKeypair, WgRuntime};

#[derive(Parser, Debug)]
#[command(name = "alakir", about = "Tiny Nix + systemd orchestrator")]
pub struct Cli {
    /// Control API bearer token (falls back to ALAKIR_TOKEN env var).
    #[arg(long, global = true)]
    pub api_token: Option<String>,
    #[command(subcommand)]
    pub command: Commands,
}

#[derive(ValueEnum, Debug, Clone, Copy)]
pub enum CliRole {
    Voter,
    Worker,
}

impl From<CliRole> for NodeRole {
    fn from(r: CliRole) -> Self {
        match r {
            CliRole::Voter => NodeRole::Voter,
            CliRole::Worker => NodeRole::Worker,
        }
    }
}

#[derive(Args, Debug)]
pub struct NodeInitArgs {
    #[arg(long, default_value = "/var/lib/alakir")]
    pub data_dir: PathBuf,
    #[arg(long, default_value = "127.0.0.1:7400")]
    pub addr: String,
    #[arg(long)]
    pub cache: Option<String>,
    /// Node labels as `key=value` (repeatable).
    #[arg(long = "label")]
    pub labels: Vec<String>,
}

#[derive(Subcommand, Debug)]
pub enum Commands {
    /// Bootstrap a new cluster's first node in `--data-dir`.
    Init {
        #[command(flatten)]
        node: NodeInitArgs,
        #[arg(long, default_value = "0.0.0.0:7401")]
        peer_addr: String,
        /// Optional pre-seeded join token (generated randomly if omitted).
        #[arg(long)]
        join_token: Option<String>,
        /// Optional pre-seeded API bearer token (generated randomly if omitted).
        #[arg(long)]
        init_api_token: Option<String>,
    },
    /// Join an existing cluster as a voter or stateless worker.
    Join {
        /// Control API address of the cluster leader (e.g. `198.51.100.1:7400`).
        #[arg(long)]
        peer: String,
        #[arg(long)]
        token: String,
        #[arg(long, value_enum, default_value_t = CliRole::Worker)]
        role: CliRole,
        /// Reachable mTLS peer address for this node (e.g. `198.51.100.2:7401`).
        #[arg(long)]
        peer_addr: String,
        #[command(flatten)]
        node: NodeInitArgs,
    },
    /// Print this node's join token (or `--api` for the control API bearer token).
    Token {
        #[arg(long, default_value = "/var/lib/alakir")]
        data_dir: PathBuf,
        /// Print the control API bearer token instead of the cluster join token.
        #[arg(long)]
        api: bool,
    },
    /// Run the Alakir node daemon.
    Daemon {
        #[arg(long, default_value = "/var/lib/alakir")]
        data_dir: PathBuf,
        /// Use in-memory mock systemd + WireGuard runtimes (for local dev / macOS).
        #[arg(long)]
        mock_runtime: bool,
        /// Enable in-process HTTP edge ingress (e.g. `0.0.0.0:80`).
        #[arg(long)]
        ingress_http: Option<String>,
        /// Enable in-process HTTPS edge ingress (e.g. `0.0.0.0:443`).
        #[arg(long)]
        ingress_https: Option<String>,
        /// Redirect HTTP ingress requests to HTTPS (except ACME HTTP-01 challenges).
        #[arg(long)]
        redirect_https: bool,
        /// Enable automatic Let's Encrypt ACME HTTP-01 certs on the leader with this contact email.
        #[arg(long)]
        acme_email: Option<String>,
        /// Use Let's Encrypt staging directory instead of production.
        #[arg(long)]
        acme_staging: bool,
        /// Issue self-signed TLS certs on the leader (for homelab / local dev).
        #[arg(long)]
        self_signed_certs: bool,
        /// Enable embedded `<service>.alakir` UDP DNS server (e.g. `127.0.0.1:5353`).
        #[arg(long)]
        dns_addr: Option<String>,
        /// Disable local L4 TCP VIP (`10.101.x.y`) loopback forwarder on Linux.
        #[arg(long)]
        no_vip_forwarder: bool,
        /// Bind address for embedded Temporal gRPC server (default `127.0.0.1:7233`).
        #[arg(long, default_value = "127.0.0.1:7233")]
        temporal_addr: String,
        /// Disable embedded Temporal gRPC server.
        #[arg(long)]
        no_temporal: bool,
    },
    /// Deploy a service from a JSON spec file or Nix flake attribute (e.g. `.#alakir.api`).
    Deploy {
        target: String,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
        #[arg(long)]
        cache: Option<String>,
        /// Wait for the rollout to converge (or fail loudly on unhealthy rollout).
        #[arg(long)]
        wait: bool,
        /// Timeout in seconds when `--wait` is set.
        #[arg(long, default_value_t = 60)]
        timeout: u64,
    },
    /// Show cluster nodes, services, allocations, and routes.
    Status {
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
        #[arg(long)]
        json: bool,
    },
    /// Roll a service back to a previous generation.
    Rollback {
        service: String,
        #[arg(long = "gen")]
        generation: Option<u64>,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
    /// Delete a service and drain its allocations.
    Delete {
        service: String,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
    /// Manage cluster secrets delivered via systemd LoadCredential=.
    Secret {
        #[command(subcommand)]
        action: SecretAction,
    },
    /// Read recent logs for a service.
    Logs {
        service: String,
        #[arg(long, default_value_t = 100)]
        lines: usize,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
    /// Drain workloads off a node.
    Drain {
        node_id: u64,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
    /// Mark a drained node Ready again.
    Undrain {
        node_id: u64,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
    /// Manage cluster-wide one-shot jobs.
    Job {
        #[command(subcommand)]
        action: JobAction,
    },
    /// Manage cluster-wide cron schedules.
    Cron {
        #[command(subcommand)]
        action: CronAction,
    },
    /// Read or atomically Compare-And-Swap coordination KV metadata.
    Kv {
        #[command(subcommand)]
        action: KvAction,
    },
    /// Acquire, renew, or release distributed leases with monotonic fencing tokens.
    Lease {
        #[command(subcommand)]
        action: LeaseAction,
    },
    /// Provision and manage HA Managed Postgres databases.
    Db {
        #[command(subcommand)]
        action: DbAction,
    },
    /// Internal: fenced WAL archive helper invoked by Postgres `archive_command`.
    #[command(hide = true)]
    PgArchiveWal {
        #[arg(long)]
        db: String,
        #[arg(long)]
        token: u64,
        #[arg(long)]
        target: String,
        #[arg(long)]
        wal_path: PathBuf,
        #[arg(long)]
        wal_name: String,
        #[arg(long)]
        endpoint: Option<String>,
        #[arg(long, default_value = "us-east-1")]
        region: String,
        #[arg(long)]
        api: Option<String>,
    },
    /// Internal: fenced WAL restore helper invoked by Postgres `restore_command` (PITR).
    #[command(hide = true)]
    PgRestoreWal {
        #[arg(long)]
        target: String,
        #[arg(long)]
        wal_name: String,
        #[arg(long)]
        dest: PathBuf,
        #[arg(long)]
        endpoint: Option<String>,
        #[arg(long, default_value = "us-east-1")]
        region: String,
    },
    /// Deploy and manage Elm-Wasm Workers & Durable Object classes.
    Worker {
        #[command(subcommand)]
        action: WorkerAction,
    },
    /// Inspect, invoke, fork, and evict Durable Objects and view storage shard health.
    Do {
        #[command(subcommand)]
        action: DoAction,
    },
}

#[derive(Subcommand, Debug)]
pub enum WorkerAction {
    /// Deploy or update an Elm-Wasm Worker from a `.wasm` file.
    Deploy {
        name: String,
        wasm_file: PathBuf,
        /// Route mapping `host/path` (stateless) or `host/path=ClassName` (DO class). Repeatable.
        #[arg(long = "route")]
        routes: Vec<String>,
        /// Exported DO class names (repeatable).
        #[arg(long = "do")]
        do_classes: Vec<String>,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
    /// List deployed Workers and Durable Object storage shards.
    List {
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
    /// Roll back a Worker to an earlier generation.
    Rollback {
        name: String,
        #[arg(long)]
        generation: Option<u64>,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
    /// Delete a deployed Worker.
    Delete {
        name: String,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
}

#[derive(Subcommand, Debug)]
pub enum DoAction {
    /// Inspect a Durable Object via pure `view()` (zero Raft writes; supports `--lsn` time travel).
    View {
        worker: String,
        class: String,
        id: String,
        #[arg(long)]
        lsn: Option<u64>,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
    /// Send an HTTP `Msg::Http` update to a Durable Object.
    Call {
        worker: String,
        class: String,
        id: String,
        #[arg(default_value = "/")]
        path: String,
        #[arg(long, default_value = "POST")]
        method: String,
        #[arg(long, default_value = "")]
        body: String,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
    /// Flush a Durable Object to S3 and evict it from RAM (scale-to-zero).
    Evict {
        worker: String,
        class: String,
        id: String,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
    /// Fork/clone a Durable Object's state at an optional historical `--lsn` into `dst_id`.
    Fork {
        worker: String,
        class: String,
        src_id: String,
        dst_id: String,
        #[arg(long)]
        lsn: Option<u64>,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
    /// Show live Durable Object storage shard health, leaders, fence tokens, and cache bounds.
    Shards {
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
}

#[derive(Subcommand, Debug)]
pub enum DbAction {
    /// Create a Managed Postgres database (`pg-<name>.alakir:5432` + encrypted `DATABASE_URL`).
    Create {
        name: String,
        #[arg(long, default_value_t = 1)]
        replicas: u32,
        #[arg(long, default_value_t = 0)]
        pg_port: u16,
        #[arg(long)]
        pg_bin_dir: Option<String>,
        /// Optional fenced WAL archive destination (`file:///path` or `s3://bucket/prefix`).
        #[arg(long)]
        archive: Option<String>,
        #[arg(long)]
        archive_endpoint: Option<String>,
        #[arg(long)]
        archive_region: Option<String>,
        /// Enable Level 2 separated compute/storage (Mini-Neon: Multi-Raft Safekeeper + S3 LSM PageServer).
        #[arg(long, default_value_t = false)]
        separated: bool,
        /// Optional scale-to-zero idle timeout in milliseconds (Level 2 separated mode).
        #[arg(long)]
        idle_suspend_ms: Option<u64>,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
    /// List Managed Postgres databases, VIPs, active primaries, and fencing tokens.
    List {
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
    /// Print the decrypted `DATABASE_URL` for a Managed Postgres database.
    Url {
        name: String,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
    /// Trigger a planned primary failover (promotes highest-LSN standby with `fence_token + 1`).
    Failover {
        name: String,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
    /// Create an instant O(1) Copy-on-Write branch of a Level 2 separated database.
    Branch {
        db: String,
        name: String,
        #[arg(long, default_value = "main")]
        from: String,
        #[arg(long)]
        at_lsn: Option<u64>,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
    /// List Copy-on-Write branches and storage horizons of a Level 2 separated database.
    Branches {
        db: String,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
    /// Delete a leaf branch of a Level 2 separated database.
    BranchDelete {
        db: String,
        name: String,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
    /// Suspend compute (flush to S3 + scale to zero) for a Level 2 database branch.
    Suspend {
        db: String,
        #[arg(long, default_value = "main")]
        branch: String,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
    /// Wake suspended compute for a Level 2 database branch.
    Wake {
        db: String,
        #[arg(long, default_value = "main")]
        branch: String,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
    /// Execute SQL against a Level 2 stateless compute branch (supports `AT LSN <n>` time travel!).
    Sql {
        db: String,
        sql: String,
        #[arg(long, default_value = "main")]
        branch: String,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
    /// Flush and compact a Level 2 branch into an immutable S3 ImageLayer.
    Compact {
        db: String,
        #[arg(long, default_value = "main")]
        branch: String,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
    /// Run branch-safe reachability GC and delete unreachable S3 layers.
    Gc {
        db: String,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
    /// Delete a Managed Postgres database and its generated credentials.
    Delete {
        name: String,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
}

#[derive(Subcommand, Debug)]
pub enum KvAction {
    Get {
        key: String,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
    Set {
        key: String,
        value: String,
        /// Optional expected version (`0` = create-if-absent, `N` = strict CAS).
        #[arg(long)]
        cas: Option<u64>,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
    Delete {
        key: String,
        #[arg(long)]
        cas: Option<u64>,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
}

#[derive(Subcommand, Debug)]
pub enum LeaseAction {
    Acquire {
        name: String,
        #[arg(long)]
        holder: String,
        #[arg(long, default_value_t = 10_000)]
        ttl_ms: u64,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
    Renew {
        name: String,
        #[arg(long)]
        holder: String,
        #[arg(long)]
        token: u64,
        #[arg(long, default_value_t = 10_000)]
        ttl_ms: u64,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
    Release {
        name: String,
        #[arg(long)]
        holder: String,
        #[arg(long)]
        token: u64,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
}

#[derive(ValueEnum, Debug, Clone, Copy)]
pub enum CliConcurrency {
    Forbid,
    Replace,
    Allow,
}

impl From<CliConcurrency> for ConcurrencyPolicy {
    fn from(c: CliConcurrency) -> Self {
        match c {
            CliConcurrency::Forbid => Self::Forbid,
            CliConcurrency::Replace => Self::Replace,
            CliConcurrency::Allow => Self::Allow,
        }
    }
}

#[derive(Subcommand, Debug)]
pub enum JobAction {
    /// Run a one-shot job from a JSON JobSpec file.
    Run {
        spec_file: PathBuf,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
        #[arg(long)]
        wait: bool,
        #[arg(long, default_value_t = 60)]
        timeout: u64,
    },
}

#[derive(Subcommand, Debug)]
pub enum CronAction {
    /// Create or update a cluster-wide UTC cron schedule.
    Set {
        name: String,
        schedule: String,
        spec_file: PathBuf,
        #[arg(long, value_enum, default_value_t = CliConcurrency::Forbid)]
        concurrency: CliConcurrency,
        #[arg(long)]
        paused: bool,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
    /// Delete a cluster-wide cron schedule.
    Delete {
        name: String,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
}

#[derive(Subcommand, Debug)]
pub enum SecretAction {
    Set {
        name: String,
        value: String,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
    Delete {
        name: String,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
}

pub struct JoinOpts {
    pub leader_api: String,
    pub token: String,
    pub role: NodeRole,
    pub data_dir: PathBuf,
    pub api_addr: String,
    pub peer_addr: String,
    pub binary_cache: Option<String>,
    pub labels: BTreeMap<String, String>,
}

/// Reusable join helper used by both `alakir join` CLI and multi-node integration tests.
pub async fn join_cluster(opts: JoinOpts) -> io::Result<NodeConfig> {
    let wg = WgKeypair::generate()?;
    let req = JoinRequest {
        token: opts.token,
        role: opts.role,
        peer_addr: opts.peer_addr.clone(),
        wg_pubkey: wg.pubkey_b64.clone(),
        capacity: detect_host_capacity(),
        labels: opts.labels.clone(),
    };
    let joined: JoinResponse = ApiClient::new(opts.leader_api)
        .post("/v1/join", &req)
        .await?;

    let cfg = NodeConfig {
        node_id: joined.node_id,
        role: opts.role,
        api_addr: opts.api_addr,
        peer_addr: opts.peer_addr,
        wg_port: DEFAULT_WG_PORT,
        wg_pubkey: wg.pubkey_b64.clone(),
        join_token: joined.join_token.clone(),
        api_token: joined.api_token.clone(),
        binary_cache: opts.binary_cache,
        labels: opts.labels,
        initial_voters: joined.voters.clone(),
        initial_learners: joined.learners.clone(),
        initial_peers: joined.peer_addrs.clone(),
    };
    NodeConfig::save_joined(&opts.data_dir, &joined, &wg, &cfg)?;
    Ok(cfg)
}

pub async fn run(cli: Cli) -> io::Result<()> {
    let api_token = cli.api_token.or_else(|| std::env::var("ALAKIR_TOKEN").ok());
    let client_for = |addr: String| ApiClient::new(addr).with_token(api_token.clone());

    match cli.command {
        Commands::Init {
            node,
            peer_addr,
            join_token,
            init_api_token,
        } => {
            let label_map = parse_labels(&node.labels)?;
            let mut cfg = NodeConfig::init_cluster(
                &node.data_dir,
                node.addr,
                peer_addr,
                node.cache,
                label_map,
            )?;
            if join_token.is_some() || init_api_token.is_some() {
                if let Some(t) = join_token {
                    cfg.join_token = Some(t);
                }
                if let Some(t) = init_api_token {
                    cfg.api_token = Some(t);
                }
                cfg.save(&node.data_dir)?;
            }
            println!(
                "Initialized cluster node {} at {} (api: {}, peer: {})",
                cfg.node_id.0,
                node.data_dir.display(),
                cfg.api_addr,
                cfg.peer_addr
            );
            if let Some(tok) = &cfg.join_token {
                println!("Join token: {tok}");
            }
            if let Some(tok) = &cfg.api_token {
                println!("API token:  {tok}");
            }
            Ok(())
        }
        Commands::Join {
            peer,
            token,
            role,
            peer_addr,
            node,
        } => {
            let labels = parse_labels(&node.labels)?;
            let data_dir = node.data_dir;
            let cfg = join_cluster(JoinOpts {
                leader_api: peer,
                token,
                role: role.into(),
                data_dir: data_dir.clone(),
                api_addr: node.addr,
                peer_addr,
                binary_cache: node.cache,
                labels,
            })
            .await?;
            println!(
                "Joined cluster as node-{} ({:?}) at {}",
                cfg.node_id.0,
                cfg.role,
                data_dir.display()
            );
            Ok(())
        }
        Commands::Token { data_dir, api } => {
            let cfg = NodeConfig::load(&data_dir)?;
            let tok = if api { cfg.api_token } else { cfg.join_token };
            match tok {
                Some(tok) => {
                    println!("{tok}");
                    Ok(())
                }
                None => Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    "requested token not configured on this node",
                )),
            }
        }
        Commands::Daemon {
            data_dir,
            mock_runtime,
            ingress_http,
            ingress_https,
            redirect_https,
            acme_email,
            acme_staging,
            self_signed_certs,
            dns_addr,
            no_vip_forwarder,
            temporal_addr,
            no_temporal,
        } => {
            let cfg = NodeConfig::load(&data_dir)?;
            let (runtime, wg_runtime) = build_runtimes(&data_dir, &cfg, mock_runtime).await?;
            let cert_issuer: Option<Arc<dyn CertIssuer>> = if let Some(email) = acme_email {
                Some(Arc::new(AcmeHttp01Issuer::lets_encrypt(
                    email,
                    acme_staging,
                )))
            } else if self_signed_certs {
                Some(Arc::new(SelfSignedIssuer))
            } else {
                None
            };
            let ingress_cfg = IngressConfig {
                http_addr: ingress_http,
                https_addr: ingress_https,
                redirect_https,
                backend_host_override: mock_runtime.then(|| "127.0.0.1".into()),
                cert_issuer,
                temporal_addr: (!no_temporal).then_some(temporal_addr),
            };
            let discovery_cfg = DiscoveryConfig {
                dns_addr,
                enable_vip_forwarder: cfg!(target_os = "linux")
                    && !mock_runtime
                    && !no_vip_forwarder,
                vip_bind_override: None,
                backend_host_override: mock_runtime.then(|| "127.0.0.1".into()),
            };
            let handle = spawn_daemon_full(
                &data_dir,
                runtime,
                wg_runtime,
                EngineConfig::default(),
                ingress_cfg,
                discovery_cfg,
            )
            .await?;
            println!(
                "alakir daemon node-{} ({:?}) api={} peer={} http={:?} https={:?} dns={:?} temporal={:?}",
                cfg.node_id.0,
                cfg.role,
                handle.api_addr,
                handle.peer_addr,
                handle.ingress_http_addr,
                handle.ingress_https_addr,
                handle.discovery.dns_addr,
                handle.temporal_addr
            );
            shutdown_signal().await?;
            println!("shutting down...");
            handle.shutdown().await
        }
        Commands::Deploy {
            target,
            api,
            cache,
            wait,
            timeout,
        } => {
            let spec = load_or_eval_spec(&target, cache.as_deref()).await?;
            let client = client_for(api);
            let prev_gen = if wait {
                client
                    .get::<StateResponse>("/v1/state")
                    .await
                    .ok()
                    .and_then(|s| s.state.services.get(&spec.name).map(|svc| svc.generation))
                    .unwrap_or(0)
            } else {
                0
            };
            client.post_json("/v1/deploy", &spec).await?;
            println!(
                "Deployed {} ({}, replicas={})",
                spec.name.0, spec.store_path.0, spec.replicas
            );
            if wait {
                wait_for_rollout(
                    &client,
                    &spec.name,
                    prev_gen + 1,
                    std::time::Duration::from_secs(timeout),
                )
                .await?;
            }
            Ok(())
        }
        Commands::Status { api, json } => {
            let client = client_for(api);
            if json {
                let raw = client.get_raw("/v1/state").await?;
                println!("{}", String::from_utf8_lossy(&raw));
                return Ok(());
            }
            let st: StateResponse = client.get("/v1/state").await?;
            print_status(&st);
            Ok(())
        }
        Commands::Rollback {
            service,
            generation,
            api,
        } => {
            client_for(api)
                .post_json(
                    "/v1/rollback",
                    &RollbackRequest {
                        name: ServiceName(service.clone()),
                        target_generation: generation,
                    },
                )
                .await?;
            println!("Rolled back {service}");
            Ok(())
        }
        Commands::Delete { service, api } => {
            client_for(api)
                .delete(&format!("/v1/services/{service}"))
                .await?;
            println!("Deleted {service}");
            Ok(())
        }
        Commands::Secret { action } => match action {
            SecretAction::Set { name, value, api } => {
                client_for(api)
                    .put(
                        &format!("/v1/secrets/{name}"),
                        &SetSecretRequest {
                            value: value.into_bytes(),
                        },
                    )
                    .await?;
                println!("Set secret {name}");
                Ok(())
            }
            SecretAction::Delete { name, api } => {
                client_for(api)
                    .delete(&format!("/v1/secrets/{name}"))
                    .await?;
                println!("Deleted secret {name}");
                Ok(())
            }
        },
        Commands::Logs {
            service,
            lines,
            api,
        } => {
            let parsed: LogsResponse = client_for(api)
                .get(&format!("/v1/logs/{service}?lines={lines}"))
                .await?;
            for (alloc_id, text) in parsed.logs {
                println!("=== alloc {} ===\n{}", alloc_id.0, text);
            }
            Ok(())
        }
        Commands::Drain { node_id, api } => {
            client_for(api)
                .post_empty(&format!("/v1/nodes/{node_id}/drain"))
                .await?;
            println!("Draining node {node_id}");
            Ok(())
        }
        Commands::Undrain { node_id, api } => {
            client_for(api)
                .post_empty(&format!("/v1/nodes/{node_id}/undrain"))
                .await?;
            println!("Node {node_id} marked Ready");
            Ok(())
        }
        Commands::Job { action } => match action {
            JobAction::Run {
                spec_file,
                api,
                wait,
                timeout,
            } => {
                let raw = std::fs::read_to_string(&spec_file)?;
                let spec: JobSpec = serde_json::from_str(&raw).map_err(|e| {
                    io::Error::new(io::ErrorKind::InvalidData, format!("parse JobSpec: {e}"))
                })?;
                let client = client_for(api);
                let prev_next_id = if wait {
                    client
                        .get::<StateResponse>("/v1/state")
                        .await
                        .map(|s| s.state.next_job_id)
                        .unwrap_or(1)
                } else {
                    1
                };
                client.post_json("/v1/jobs", &spec).await?;
                println!("Submitted one-shot job {}", spec.name);
                if wait {
                    wait_for_job(
                        &client,
                        prev_next_id,
                        std::time::Duration::from_secs(timeout),
                    )
                    .await?;
                }
                Ok(())
            }
        },
        Commands::Cron { action } => match action {
            CronAction::Set {
                name,
                schedule,
                spec_file,
                concurrency,
                paused,
                api,
            } => {
                let raw = std::fs::read_to_string(&spec_file)?;
                let job: JobSpec = serde_json::from_str(&raw).map_err(|e| {
                    io::Error::new(io::ErrorKind::InvalidData, format!("parse JobSpec: {e}"))
                })?;
                client_for(api)
                    .put(
                        &format!("/v1/crons/{name}"),
                        &UpsertCronRequest {
                            schedule: schedule.clone(),
                            job,
                            concurrency: concurrency.into(),
                            paused,
                        },
                    )
                    .await?;
                println!("Set cron {name} ({schedule})");
                Ok(())
            }
            CronAction::Delete { name, api } => {
                client_for(api).delete(&format!("/v1/crons/{name}")).await?;
                println!("Deleted cron {name}");
                Ok(())
            }
        },
        Commands::Kv { action } => match action {
            KvAction::Get { key, api } => {
                let entry: KvEntry = client_for(api).get(&format!("/v1/kv/{key}")).await?;
                println!(
                    "v{}  {}",
                    entry.version,
                    String::from_utf8_lossy(&entry.value)
                );
                Ok(())
            }
            KvAction::Set {
                key,
                value,
                cas,
                api,
            } => {
                let entry: KvEntry = client_for(api)
                    .put_res(
                        &format!("/v1/kv/{key}"),
                        &KvCasRequest {
                            expected_version: cas,
                            value: value.into_bytes(),
                        },
                    )
                    .await?;
                println!("Set {key} -> v{}", entry.version);
                Ok(())
            }
            KvAction::Delete { key, cas, api } => {
                let path = match cas {
                    Some(v) => format!("/v1/kv/{key}?expected_version={v}"),
                    None => format!("/v1/kv/{key}"),
                };
                client_for(api).delete(&path).await?;
                println!("Deleted {key}");
                Ok(())
            }
        },
        Commands::Lease { action } => match action {
            LeaseAction::Acquire {
                name,
                holder,
                ttl_ms,
                api,
            } => {
                let lease: Lease = client_for(api)
                    .post(
                        "/v1/leases/acquire",
                        &LeaseAcquireRequest {
                            name,
                            holder,
                            ttl_ms,
                        },
                    )
                    .await?;
                println!(
                    "Acquired {} holder={} fence_token={} expires_at_ms={}",
                    lease.name, lease.holder, lease.fence_token, lease.expires_at_ms
                );
                Ok(())
            }
            LeaseAction::Renew {
                name,
                holder,
                token,
                ttl_ms,
                api,
            } => {
                let lease: Lease = client_for(api)
                    .post(
                        "/v1/leases/renew",
                        &LeaseRenewRequest {
                            name,
                            holder,
                            fence_token: token,
                            ttl_ms,
                        },
                    )
                    .await?;
                println!(
                    "Renewed {} holder={} fence_token={} expires_at_ms={}",
                    lease.name, lease.holder, lease.fence_token, lease.expires_at_ms
                );
                Ok(())
            }
            LeaseAction::Release {
                name,
                holder,
                token,
                api,
            } => {
                client_for(api)
                    .post_json(
                        "/v1/leases/release",
                        &LeaseReleaseRequest {
                            name: name.clone(),
                            holder,
                            fence_token: token,
                        },
                    )
                    .await?;
                println!("Released {name} (fence_token={token})");
                Ok(())
            }
        },
        Commands::Db { action } => match action {
            DbAction::Create {
                name,
                replicas,
                pg_port,
                pg_bin_dir,
                archive,
                archive_endpoint,
                archive_region,
                separated,
                idle_suspend_ms,
                api,
            } => {
                let mut spec = if separated {
                    PgSpec::new_separated(name.clone(), replicas)
                } else {
                    PgSpec::new(name.clone(), replicas)
                };
                spec.pg_port = pg_port;
                spec.pg_bin_dir = pg_bin_dir;
                spec.idle_suspend_ms = idle_suspend_ms;
                spec.archive = archive.map(|target| PgArchiveConfig {
                    target,
                    endpoint: archive_endpoint,
                    region: archive_region,
                    credentials_secret: None,
                });
                let mode = if spec.storage_mode == PgStorageMode::Separated {
                    "separated/mini-neon"
                } else {
                    "replicated"
                };
                let res: serde_json::Value = client_for(api).post("/v1/databases", &spec).await?;
                println!(
                    "Created Managed Postgres '{name}' (mode={mode}, replicas={replicas}, dns=pg-{name}.alakir:5432, vip={})",
                    res.get("vip").map(|v| v.to_string()).unwrap_or_default()
                );
                Ok(())
            }
            DbAction::List { api } => {
                let views: Vec<DatabaseView> = client_for(api).get("/v1/databases").await?;
                if views.is_empty() {
                    println!("No Managed Postgres databases provisioned.");
                } else {
                    for v in views {
                        let primary = v
                            .active_primary
                            .map(|id| format!("node-{}", id.0))
                            .unwrap_or_else(|| "none".into());
                        println!(
                            "{}  dns=pg-{}.alakir:{}  vip={}  replicas={}/{}  primary={}  fence_token=#{}",
                            v.database.spec.name.0,
                            v.database.spec.name.0,
                            v.port,
                            v.vip,
                            v.database.members.len(),
                            v.database.spec.replicas,
                            primary,
                            v.fence_token
                        );
                    }
                }
                Ok(())
            }
            DbAction::Url { name, api } => {
                let res: DatabaseUrlResponse = client_for(api)
                    .get(&format!("/v1/databases/{name}/url"))
                    .await?;
                println!("{}", res.url);
                Ok(())
            }
            DbAction::Failover { name, api } => {
                client_for(api)
                    .post_empty(&format!("/v1/databases/{name}/failover"))
                    .await?;
                println!("Triggered planned failover for database '{name}'");
                Ok(())
            }
            DbAction::Branch {
                db,
                name,
                from,
                at_lsn,
                api,
            } => {
                client_for(api)
                    .post_json(
                        &format!("/v1/databases/{db}/branches"),
                        &CreateBranchRequest {
                            name: name.clone(),
                            parent: from.clone(),
                            fork_lsn: at_lsn,
                        },
                    )
                    .await?;
                println!("Created CoW branch '{db}/{name}' from '{from}' (at_lsn={at_lsn:?})");
                Ok(())
            }
            DbAction::Branches { db, api } => {
                let views: Vec<BranchView> = client_for(api)
                    .get(&format!("/v1/databases/{db}/branches"))
                    .await?;
                for v in views {
                    let parent = v
                        .meta
                        .parent
                        .as_ref()
                        .map(|p| format!("parent={}@{}", p.0, v.meta.fork_lsn))
                        .unwrap_or_else(|| "root".into());
                    let layers = v
                        .storage
                        .as_ref()
                        .map(|s| format!("deltas={} images={}", s.delta_layers, s.image_layers))
                        .unwrap_or_default();
                    println!(
                        "{}/{}  state={:?}  {}  lsn={}  s3_lsn={}  fence=#{}  {}",
                        db,
                        v.meta.name.0,
                        v.meta.compute_state,
                        parent,
                        v.meta.committed_lsn,
                        v.meta.disk_consistent_lsn,
                        v.meta.last_fence_token,
                        layers
                    );
                }
                Ok(())
            }
            DbAction::BranchDelete { db, name, api } => {
                client_for(api)
                    .delete(&format!("/v1/databases/{db}/branches/{name}"))
                    .await?;
                println!("Deleted branch '{db}/{name}'");
                Ok(())
            }
            DbAction::Suspend { db, branch, api } => {
                client_for(api)
                    .post_empty(&format!("/v1/databases/{db}/branches/{branch}/suspend"))
                    .await?;
                println!("Suspended compute for '{db}/{branch}'");
                Ok(())
            }
            DbAction::Wake { db, branch, api } => {
                client_for(api)
                    .post_empty(&format!("/v1/databases/{db}/branches/{branch}/wake"))
                    .await?;
                println!("Waking compute for '{db}/{branch}'");
                Ok(())
            }
            DbAction::Sql {
                db,
                sql,
                branch,
                api,
            } => {
                let res: QueryResult = client_for(api)
                    .post(
                        &format!("/v1/databases/{db}/branches/{branch}/sql"),
                        &SqlQueryRequest { sql },
                    )
                    .await?;
                if !res.columns.is_empty() {
                    println!("{}", res.columns.join(" | "));
                    for r in &res.rows {
                        let line: Vec<String> = r
                            .iter()
                            .map(|c| c.clone().unwrap_or_else(|| "NULL".into()))
                            .collect();
                        println!("{}", line.join(" | "));
                    }
                }
                println!("{} (lsn={})", res.command_tag, res.lsn);
                Ok(())
            }
            DbAction::Compact { db, branch, api } => {
                let res: serde_json::Value = client_for(api)
                    .post(
                        &format!("/v1/databases/{db}/branches/{branch}/compact"),
                        &serde_json::json!({}),
                    )
                    .await?;
                println!("Compacted '{db}/{branch}': {res}");
                Ok(())
            }
            DbAction::Gc { db, api } => {
                let res: GcResponse = client_for(api)
                    .post(&format!("/v1/databases/{db}/gc"), &GcRequest::default())
                    .await?;
                println!(
                    "GC deleted {} unreachable S3 layer(s) on '{db}'",
                    res.deleted_layers.len()
                );
                Ok(())
            }
            DbAction::Delete { name, api } => {
                client_for(api)
                    .delete(&format!("/v1/databases/{name}"))
                    .await?;
                println!("Deleted database '{name}'");
                Ok(())
            }
        },
        Commands::PgArchiveWal {
            db,
            token,
            target,
            wal_path,
            wal_name,
            endpoint,
            region,
            api,
        } => {
            let mut cluster_min_token = 0u64;
            if let Some(api_addr) = api {
                let lease_key = pg_lease_name(&DbName(db));
                if let Ok(lease) = client_for(api_addr)
                    .get::<Lease>(&format!("/v1/leases/{lease_key}"))
                    .await
                {
                    cluster_min_token = lease.fence_token;
                }
            }
            let arch = ArchiveTarget {
                uri: target,
                endpoint,
                region,
                creds: None,
            };
            archive_wal_segment(&arch, token, cluster_min_token, &wal_path, &wal_name).await
        }
        Commands::PgRestoreWal {
            target,
            wal_name,
            dest,
            endpoint,
            region,
        } => {
            let arch = ArchiveTarget {
                uri: target,
                endpoint,
                region,
                creds: None,
            };
            restore_wal_segment(&arch, &wal_name, &dest).await
        }
        Commands::Worker { action } => match action {
            WorkerAction::Deploy {
                name,
                wasm_file,
                routes,
                do_classes,
                api,
            } => {
                let wasm_bytes = std::fs::read(&wasm_file)?;
                let parsed_routes = parse_worker_routes(&routes)?;
                let classes = do_classes.into_iter().map(DoClassSpec::new).collect();
                let req = DeployWorkerRequest {
                    name: WorkerName(name.clone()),
                    wasm_b64: base64::engine::general_purpose::STANDARD.encode(&wasm_bytes),
                    routes: parsed_routes,
                    do_classes: classes,
                    env: BTreeMap::new(),
                    databases: Vec::new(),
                };
                let client = ApiClient::new(api).with_token(api_token);
                let _: serde_json::Value = client.post("/v1/workers", &req).await?;
                println!("deployed worker '{name}' ({} bytes)", wasm_bytes.len());
                Ok(())
            }
            WorkerAction::List { api } => {
                let client = ApiClient::new(api).with_token(api_token);
                let resp: WorkersListResponse = client.get("/v1/workers").await?;
                println!("Workers ({}):", resp.workers.len());
                for w in resp.workers {
                    println!(
                        "  {}  gen={}  wasm={}B  routes={}  classes={}",
                        w.name.0,
                        w.generation,
                        w.wasm_len,
                        w.routes.len(),
                        w.do_classes.len()
                    );
                }
                println!("DO Shards ({}):", resp.shards.len());
                for s in resp.shards {
                    println!(
                        "  shard-{}  [{:#018x}..={:#018x}]  members={:?}",
                        s.id.0, s.start_hash, s.end_hash, s.members
                    );
                }
                Ok(())
            }
            WorkerAction::Rollback {
                name,
                generation,
                api,
            } => {
                let client = ApiClient::new(api).with_token(api_token);
                let _: serde_json::Value = client
                    .post(
                        &format!("/v1/workers/{name}/rollback"),
                        &RollbackRequest {
                            name: ServiceName(name.clone()),
                            target_generation: generation,
                        },
                    )
                    .await?;
                println!("rolled back worker '{name}'");
                Ok(())
            }
            WorkerAction::Delete { name, api } => {
                let client = ApiClient::new(api).with_token(api_token);
                client.delete(&format!("/v1/workers/{name}")).await?;
                println!("deleted worker '{name}'");
                Ok(())
            }
        },
        Commands::Do { action } => match action {
            DoAction::View {
                worker,
                class,
                id,
                lsn,
                api,
            } => {
                let client = ApiClient::new(api).with_token(api_token);
                let mut path = format!("/v1/do/{worker}/{class}/{id}/view");
                if let Some(l) = lsn {
                    path.push_str(&format!("?lsn={l}"));
                }
                let resp: DoViewResponse = client.get(&path).await?;
                println!("lsn={}", resp.lsn);
                if let Some(r) = resp.response {
                    println!("{}", String::from_utf8_lossy(&r.body));
                }
                Ok(())
            }
            DoAction::Call {
                worker,
                class,
                id,
                path,
                method,
                body,
                api,
            } => {
                let client = ApiClient::new(api).with_token(api_token);
                let req = DoHttpCallRequest {
                    request: SdkHttpRequest {
                        id: 0,
                        method,
                        path,
                        query: BTreeMap::new(),
                        headers: BTreeMap::new(),
                        body: body.into_bytes(),
                    },
                    timeout_ms: Some(5_000),
                };
                let resp: DoHttpCallResponse = client
                    .post(&format!("/v1/do/{worker}/{class}/{id}/http"), &req)
                    .await?;
                println!("status={} lsn={}", resp.response.status, resp.lsn);
                println!("{}", String::from_utf8_lossy(&resp.response.body));
                Ok(())
            }
            DoAction::Evict {
                worker,
                class,
                id,
                api,
            } => {
                let client = ApiClient::new(api).with_token(api_token);
                let resp: DoEvictResponse = client
                    .post(
                        &format!("/v1/do/{worker}/{class}/{id}/evict"),
                        &serde_json::json!({}),
                    )
                    .await?;
                println!("evicted={}", resp.evicted);
                Ok(())
            }
            DoAction::Fork {
                worker,
                class,
                src_id,
                dst_id,
                lsn,
                api,
            } => {
                let client = ApiClient::new(api).with_token(api_token);
                let resp: DoForkResponse = client
                    .post(
                        &format!("/v1/do/{worker}/{class}/{src_id}/fork"),
                        &DoForkRequest { dst_id, lsn },
                    )
                    .await?;
                println!(
                    "forked {}@{} -> {}@{}",
                    resp.src, resp.src_lsn, resp.dst, resp.dst_lsn
                );
                Ok(())
            }
            DoAction::Shards { api } => {
                let client = ApiClient::new(api).with_token(api_token);
                let shards: Vec<DoShardStatus> = client.get("/v1/do/shards").await?;
                for s in shards {
                    println!(
                        "shard-{}  leader={:?}  term={}  next_fence={}  active_objs={}  timelines={}  layers={}/{}",
                        s.shard_id.0,
                        s.leader,
                        s.term,
                        s.next_fence_token,
                        s.active_objects,
                        s.cached_timelines,
                        s.cached_layers,
                        s.max_cached_layers
                    );
                }
                Ok(())
            }
        },
    }
}

fn parse_worker_routes(raw: &[String]) -> io::Result<Vec<WorkerRoute>> {
    let mut out = Vec::new();
    for item in raw {
        let (hp, do_class) = match item.split_once('=') {
            Some((left, cls)) => (left, Some(cls.to_string())),
            None => (item.as_str(), None),
        };
        let (host, path_prefix) = match hp.split_once('/') {
            Some((h, p)) => (h.to_string(), format!("/{p}")),
            None => (hp.to_string(), "/".to_string()),
        };
        if host.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("invalid worker route '{item}', expected host/path[=ClassName]"),
            ));
        }
        out.push(WorkerRoute {
            host: Domain(host),
            path_prefix,
            do_class,
        });
    }
    Ok(out)
}

async fn build_runtimes(
    data_dir: &Path,
    cfg: &NodeConfig,
    mock_runtime: bool,
) -> io::Result<(Arc<dyn UnitRuntime>, Arc<dyn WgRuntime>)> {
    if mock_runtime {
        return Ok((Arc::new(MockRuntime::new()), Arc::new(MockWgRuntime::new())));
    }
    #[cfg(target_os = "linux")]
    {
        let nix =
            crate::runtime::nix::NixCache::new(cfg.binary_cache.clone(), data_dir.join("gcroots"));
        let rt =
            crate::runtime::systemd::SystemdRuntime::connect_system(nix, data_dir.join("creds"))
                .await?;
        let wg = crate::wg::linux::KernelWgRuntime::new("alakir0");
        Ok((Arc::new(rt), Arc::new(wg)))
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (data_dir, cfg);
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "systemd + WireGuard runtimes require Linux (pass --mock-runtime on macOS)",
        ))
    }
}

async fn shutdown_signal() -> io::Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm = signal(SignalKind::terminate())?;
        tokio::select! {
            res = tokio::signal::ctrl_c() => res,
            _ = sigterm.recv() => Ok(()),
        }
    }
    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c().await
    }
}

async fn load_or_eval_spec(target: &str, cache: Option<&str>) -> io::Result<ServiceSpec> {
    let as_path = Path::new(target);
    if as_path.exists() {
        let bytes = std::fs::read(as_path)?;
        return serde_json::from_slice(&bytes)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e));
    }

    let eval = TokioCommand::new("nix")
        .args([
            "--extra-experimental-features",
            "nix-command flakes",
            "eval",
            "--json",
            target,
        ])
        .output()
        .await?;
    if !eval.status.success() {
        return Err(io::Error::other(format!(
            "nix eval --json {target} failed: {}",
            String::from_utf8_lossy(&eval.stderr)
        )));
    }
    let spec: ServiceSpec = serde_json::from_slice(&eval.stdout)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;

    if !Path::new(&spec.store_path.0).exists() {
        // Realize the derivation referenced by `<target>.store_path` (works even when the output
        // path doesn't exist locally yet!).
        let build = TokioCommand::new("nix")
            .args([
                "--extra-experimental-features",
                "nix-command flakes",
                "build",
                "--no-link",
                &format!("{target}.package"),
            ])
            .status()
            .await;
        let built = build.is_ok_and(|s| s.success());
        if !built {
            let fallback = TokioCommand::new("nix")
                .args([
                    "--extra-experimental-features",
                    "nix-command flakes",
                    "build",
                    "--no-link",
                    &spec.store_path.0,
                ])
                .status()
                .await?;
            if !fallback.success() {
                return Err(io::Error::other(format!(
                    "nix build {} failed",
                    spec.store_path.0
                )));
            }
        }
    }
    if let Some(cache_url) = cache {
        let copy = TokioCommand::new("nix")
            .args([
                "--extra-experimental-features",
                "nix-command flakes",
                "copy",
                "--to",
                cache_url,
                &spec.store_path.0,
            ])
            .status()
            .await?;
        if !copy.success() {
            return Err(io::Error::other(format!(
                "nix copy --to {cache_url} {} failed",
                spec.store_path.0
            )));
        }
    }

    Ok(spec)
}

fn parse_labels(raw: &[String]) -> io::Result<BTreeMap<String, String>> {
    let mut map = BTreeMap::new();
    for item in raw {
        let Some((k, v)) = item.split_once('=') else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("invalid label '{item}', expected key=value"),
            ));
        };
        map.insert(k.to_string(), v.to_string());
    }
    Ok(map)
}

fn print_status(st: &StateResponse) {
    println!(
        "Cluster: node={} leader={:?} term={} applied={}",
        st.node_id.0, st.leader_id, st.term, st.applied_index
    );
    println!("\nNodes ({}):", st.state.nodes.len());
    for n in st.state.nodes.values() {
        let free = st.state.free_resources(n.id);
        println!(
            "  node-{}  {:?}  {:?}  wg={}  peer={}  free={}MB/{}mCPU",
            n.id.0, n.role, n.status, n.wg_ip, n.control_addr, free.memory_mb, free.cpu_millicores
        );
    }
    println!("\nServices ({}):", st.state.services.len());
    for s in st.state.services.values() {
        let vip = st
            .service_endpoints
            .get(&s.name)
            .map(|ep| format!("  dns={}.alakir ({}:{})", s.name.0, ep.vip, ep.port))
            .unwrap_or_default();
        println!(
            "  {}  gen={}  replicas={}{}  path={}",
            s.name.0, s.generation, s.spec.replicas, vip, s.spec.store_path.0
        );
    }
    println!("\nAllocations ({}):", st.state.allocs.len());
    for a in st.state.allocs.values() {
        println!(
            "  alloc-{}  {}@gen{}  node-{}  port={}  desired={:?}  observed={:?}",
            a.id.0, a.service.0, a.generation, a.node_id.0, a.port, a.desired, a.observed
        );
    }
    if !st.routes.is_empty() {
        println!("\nRoutes ({}):", st.routes.len());
        for r in &st.routes {
            let targets: Vec<String> = r
                .backends
                .iter()
                .map(|b| format!("{}:{}", b.wg_ip, b.port))
                .collect();
            println!(
                "  {}{} -> [{}]",
                r.host.0,
                r.path_prefix,
                targets.join(", ")
            );
        }
    }
    if !st.state.crons.is_empty() {
        println!("\nCrons ({}):", st.state.crons.len());
        for c in st.state.crons.values() {
            println!(
                "  {}  schedule={:?}  concurrency={:?}  paused={}  last_slot={:?}",
                c.name.0, c.schedule, c.concurrency, c.paused, c.last_scheduled_slot_ms
            );
        }
    }
    if !st.state.jobs.is_empty() {
        println!("\nJobs ({}):", st.state.jobs.len());
        for j in st.state.jobs.values() {
            println!(
                "  job-{}  {}  trigger={:?}  attempts={}/{}  status={:?}",
                j.id.0, j.spec.name, j.trigger, j.attempts, j.spec.max_retries, j.status
            );
        }
    }
    if !st.state.databases.is_empty() {
        println!("\nDatabases ({}):", st.state.databases.len());
        for db in st.state.databases.values() {
            let svc = ServiceName(format!("pg-{}", db.spec.name.0));
            let vip = st
                .service_endpoints
                .get(&svc)
                .map(|ep| format!("{} ({}:{})", ep.vip, ep.backends.len(), ep.port))
                .unwrap_or_else(|| "-".into());
            let lease = st
                .state
                .leases
                .get(&pg_lease_name(&db.spec.name))
                .map(|l| format!("{} token=#{}", l.holder, l.fence_token))
                .unwrap_or_else(|| "none".into());
            println!(
                "  {}  dns=pg-{}.alakir:5432  vip={}  replicas={}/{}  lease={}",
                db.spec.name.0,
                db.spec.name.0,
                vip,
                db.members.len(),
                db.spec.replicas,
                lease
            );
        }
    }
}

/// Poll `/v1/state` until `service` reaches `target_gen` with all desired replicas healthy,
/// or fail fast if a `pre_deploy` migration fails or the rollout halts on unhealthy attempts.
pub async fn wait_for_rollout(
    client: &ApiClient,
    service: &ServiceName,
    target_gen: u64,
    timeout: std::time::Duration,
) -> io::Result<()> {
    let deadline = tokio::time::Instant::now() + timeout;
    let max_retries = ReconcileConfig::default().max_unhealthy_retries;
    let mut last_summary: Option<(u64, usize, usize, usize, u32)> = None;

    loop {
        let st: StateResponse = client.get("/v1/state").await?;
        if let Some(svc) = st.state.services.get(service)
            && svc.generation >= target_gen
        {
            if let Some(pre_job) = st.state.jobs.values().find(|j| {
                matches!(
                    &j.trigger,
                    JobTrigger::PreDeploy { service: s, generation }
                        if *s == *service && *generation == svc.generation
                )
            }) && let JobStatus::Failed(reason) = &pre_job.status
            {
                return Err(io::Error::other(format!(
                    "pre_deploy migration failed for {} gen={}: {reason}",
                    service.0, svc.generation
                )));
            }
            let mut healthy = 0usize;
            let mut starting = 0usize;
            let mut draining = 0usize;
            for a in st.state.allocs.values().filter(|a| a.service == *service) {
                match a.desired {
                    AllocDesired::Run if a.generation == svc.generation => match a.observed {
                        AllocObserved::Healthy => healthy += 1,
                        AllocObserved::Starting => starting += 1,
                        _ => {}
                    },
                    AllocDesired::Drain { .. } => draining += 1,
                    _ => {}
                }
            }

            let summary = (
                svc.generation,
                healthy,
                starting,
                draining,
                svc.failed_attempts,
            );
            if last_summary != Some(summary) {
                println!(
                    "  {} gen={}: {}/{} healthy (starting={}, draining={}, failed={})",
                    service.0,
                    svc.generation,
                    healthy,
                    svc.spec.replicas,
                    starting,
                    draining,
                    svc.failed_attempts
                );
                last_summary = Some(summary);
            }

            if healthy as u32 >= svc.spec.replicas && draining == 0 {
                println!(
                    "Rollout complete: {} gen={} ({}/{} healthy)",
                    service.0, svc.generation, healthy, svc.spec.replicas
                );
                return Ok(());
            }
            if svc.failed_attempts >= max_retries && healthy == 0 && starting == 0 {
                return Err(io::Error::other(format!(
                    "rollout halted for {} gen={} after {} failed attempts (previous generation untouched)",
                    service.0, svc.generation, svc.failed_attempts
                )));
            }
        }

        if tokio::time::Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!(
                    "timed out waiting for {} gen>={} after {}s",
                    service.0,
                    target_gen,
                    timeout.as_secs()
                ),
            ));
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
}

/// Poll `/v1/state` until a one-shot job (`id >= min_job_id`) reaches a terminal state.
pub async fn wait_for_job(
    client: &ApiClient,
    min_job_id: u64,
    timeout: std::time::Duration,
) -> io::Result<()> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let st: StateResponse = client.get("/v1/state").await?;
        if let Some(job) = st.state.jobs.values().find(|j| j.id.0 >= min_job_id) {
            match &job.status {
                JobStatus::Succeeded => {
                    println!(
                        "Job {} (job-{}) succeeded in {} attempt(s)",
                        job.spec.name, job.id.0, job.attempts
                    );
                    return Ok(());
                }
                JobStatus::Failed(reason) => {
                    return Err(io::Error::other(format!(
                        "job {} (job-{}) failed after {} attempt(s): {reason}",
                        job.spec.name, job.id.0, job.attempts
                    )));
                }
                JobStatus::Pending | JobStatus::Running { .. } => {}
            }
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!("timed out waiting for job after {}s", timeout.as_secs()),
            ));
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
}
