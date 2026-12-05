use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use alakir_core::capabilities::CapabilityGraph;
use alakir_core::engine::EngineConfig;
use alakir_core::pg::pg_branch_lease_name;
use alakir_core::schedule::ReconcileConfig;
use alakir_core::types::{
    AllocDesired, AllocObserved, BranchName, CasDigest, ConcurrencyPolicy, DoClassSpec, Domain,
    JobSpec, JobStatus, JobTrigger, KvEntry, Lease, NodeRole, PgArchiveConfig, PgSpec, ServiceName,
    ServiceSpec, WorkerName, WorkerRoute, WorkerSpec,
};
use alakir_sdk::HttpRequest as SdkHttpRequest;
use clap::{Args, Parser, Subcommand, ValueEnum};
use tokio::process::Command as TokioCommand;

use crate::api::{
    ApiClient, AppDeployRequest, AppDeployResponse, BranchView, CasMissingRequest,
    CasMissingResponse, CreateBranchRequest, CronDeploySpec, DatabaseUrlResponse, DatabaseView,
    DeployWorkerRequest, DoEvictResponse, DoForkRequest, DoForkResponse, DoHttpCallRequest,
    DoHttpCallResponse, DoViewResponse, GcRequest, GcResponse, JoinRequest, JoinResponse,
    KvCasRequest, LeaseAcquireRequest, LeaseReleaseRequest, LeaseRenewRequest, LogsResponse,
    RollbackRequest, RunWorkloadRequest, RunWorkloadResponse, SetSecretRequest, SqlQueryRequest,
    StateResponse, UpsertCronRequest, WorkersListResponse,
};
use crate::config::{CacheConfig, NodeConfig};
use crate::daemon::spawn_daemon_with_caches;
use crate::discovery::DiscoveryConfig;
use crate::do_shard::DoShardStatus;
use crate::ingress::IngressConfig;
use crate::ingress::tls::{AcmeHttp01Issuer, CertIssuer, SelfSignedIssuer};
use crate::neon_compute::QueryResult;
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

#[derive(Subcommand, Debug)]
pub enum CiCommand {
    /// Trigger a Nix DAG CI pipeline run on a flake ref.
    Run {
        /// Flake ref to evaluate & build (e.g. `github:kinoko-sh/alakir/main`).
        flake_ref: String,
        /// Repository slug `<owner>/<repo>` (inferred from `github:owner/repo/...` if omitted).
        #[arg(long)]
        repo: Option<String>,
        /// Specific flake output attr(s) to build (defaults to all `checks.<system>.*`).
        #[arg(long = "attr")]
        attrs: Vec<String>,
        /// Bypass `/nix-cache` and force rebuilding target derivations.
        #[arg(long)]
        no_cache: bool,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
        #[arg(long)]
        json: bool,
    },
    /// List all repositories known to Alakir CI and their latest runs.
    Repos {
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
        #[arg(long)]
        json: bool,
    },
    /// Show the DAG status of a CI run (or recent runs for a repo if `run_id` is omitted).
    Status {
        repo: String,
        run_id: Option<String>,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
        #[arg(long)]
        json: bool,
    },
    /// Invalidate cached pure results for a run's failed/specified nodes and immediately re-run them.
    Invalidate {
        repo: String,
        run_id: String,
        /// Optional specific node IDs to invalidate (defaults to all failed/skipped/cancelled nodes).
        node_ids: Vec<String>,
        /// Invalidate and rebuild every node in the run.
        #[arg(long)]
        all: bool,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
}

#[derive(Subcommand, Debug)]
pub enum NixCacheCommand {
    /// Print the cluster's Nix binary cache public signing key (`alakir-1:...`).
    Pubkey {
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
        #[arg(long)]
        json: bool,
    },
    /// Invalidate cached Nix store path(s) (32-char hash or `/nix/store/<hash>-name`) so they rebuild cleanly.
    Invalidate {
        #[arg(required = true)]
        paths: Vec<String>,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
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
        /// Reconcile exact `<service>.<tailnet>.ts.net` route hosts (and Alakir itself) as Tailscale Services,
        /// and trust loopback `Tailscale-User-Login` headers for owners or tailnet admins.
        #[arg(long)]
        tailscale_ingress: bool,
        /// Ownership tag applied to Services created/adopted by `--tailscale-ingress`.
        #[arg(long, default_value = "tag:alakir-svc")]
        tailscale_service_tag: String,
        /// Allowed Tailscale user login(s) for `Tailscale-User-Login` auth (repeatable, or `ALAKIR_TAILSCALE_OWNERS`).
        /// When omitted, all active tailnet admins (`owner`/`admin`) are allowed automatically.
        #[arg(long = "tailscale-owner")]
        tailscale_owners: Vec<String>,
        /// Tailscale Service name for Alakir's own dashboard/API (default `alakir`; pass empty string to disable).
        #[arg(long, default_value = "alakir")]
        tailscale_self_service: String,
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
        /// Local disk LRU cache cap in MiB for S3 CAS blobs (default: 256 MiB).
        #[arg(long)]
        cas_cache_mb: Option<u64>,
        /// In-memory Mini-Neon compute page buffer pool cap in MiB (default: 64 MiB).
        #[arg(long)]
        neon_page_cache_mb: Option<u64>,
        /// Maximum S3 LSM layers cached in RAM per Mini-Neon PageServer (default: 256).
        #[arg(long)]
        neon_max_cached_layers: Option<usize>,
        /// Maximum S3 LSM layers cached in RAM per DO Shard PageServer (default: 256).
        #[arg(long)]
        do_max_cached_layers: Option<usize>,
    },
    /// Deploy a Service, Worker, or full App bundle from a JSON file or Nix flake ref (e.g. `.#alakir.<sys>.default`).
    Deploy {
        target: String,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
        #[arg(long)]
        cache: Option<String>,
        /// Wait for service rollouts to converge (or fail loudly on unhealthy rollout).
        #[arg(long)]
        wait: bool,
        /// Timeout in seconds when `--wait` is set.
        #[arg(long, default_value_t = 60)]
        timeout: u64,
    },
    /// Trigger a registered Job or Workflow by name without re-supplying its definition.
    Run {
        /// Registered Job name or Workflow/DO class (`<class>` or `<worker>/<class>`).
        name: String,
        /// Optional instance ID for Workflows/DOs (auto-generated if omitted).
        id: Option<String>,
        /// Optional input payload for Workflows/DOs.
        #[arg(long)]
        input: Option<String>,
        /// Optional env overrides `KEY=VAL` for Jobs (repeatable).
        #[arg(long = "env")]
        env: Vec<String>,
        /// Fire-and-forget (`CastDo`) instead of waiting for a Workflow reply.
        #[arg(long = "async")]
        async_mode: bool,
        /// Timeout in milliseconds for synchronous Workflow calls.
        #[arg(long)]
        timeout_ms: Option<u64>,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
    /// Inspect the live deny-by-default Capability Graph ("who can access what").
    Graph {
        #[arg(long)]
        json: bool,
        #[arg(long)]
        dot: bool,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
    /// Show cluster nodes, services, allocations, and routes.
    Status {
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
        #[arg(long)]
        json: bool,
    },
    /// Show cluster-wide S3 operation counts and estimated AWS S3 costs.
    Costs {
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
        #[arg(long)]
        json: bool,
    },
    /// Trigger an immediate encrypted Core Raft ClusterState backup to S3.
    RaftBackup {
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
        #[arg(long)]
        json: bool,
    },
    /// Restore an encrypted Core Raft ClusterState backup from S3 into a local data directory (DR).
    RaftRestore {
        /// Target node data directory where the recovered Raft snapshot will be installed.
        #[arg(long)]
        data_dir: PathBuf,
        /// S3 or file:// target URI (defaults to ALAKIR_RAFT_S3_TARGET / ALAKIR_DO_S3_TARGET).
        #[arg(long)]
        s3_target: Option<String>,
        /// Optional custom S3 endpoint URL.
        #[arg(long)]
        s3_endpoint: Option<String>,
        /// AWS region (defaults to ALAKIR_RAFT_S3_REGION / AWS_REGION / us-east-1).
        #[arg(long)]
        s3_region: Option<String>,
        /// Base64 32-byte cluster SecretKey (defaults to reading `<data-dir>/secrets.key`).
        #[arg(long)]
        secret_key: Option<String>,
        /// Single-voter bootstrap NodeId for the recovered node (default: 1).
        #[arg(long, default_value_t = 1)]
        node_id: u64,
    },
    /// Inspect or invalidate entries in the built-in signed Nix Binary Cache (`/nix-cache`).
    NixCache {
        #[command(subcommand)]
        action: NixCacheCommand,
    },
    /// Run, inspect, or invalidate first-class Nix DAG CI pipelines (`/v1/ci`).
    Ci {
        #[command(subcommand)]
        action: CiCommand,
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
    /// Deploy and manage Elm-Wasm Workers & Durable Object classes.
    Worker {
        #[command(subcommand)]
        action: WorkerAction,
    },
    /// Manage Tailscale Services & Tailscale-User identity setup.
    Tailscale {
        #[command(subcommand)]
        action: TailscaleAction,
    },
    /// Inspect, invoke, fork, and evict Durable Objects and view storage shard health.
    Do {
        #[command(subcommand)]
        action: DoAction,
    },
    /// Internal entrypoint invoked by isolated CI `JobSpec` systemd units.
    #[command(name = "_ci-exec", hide = true)]
    CiExec { input_digest: String },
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
    /// Create a Managed Postgres (Mini-Neon) database (`pg-<name>.alakir:5432` + encrypted `DATABASE_URL`).
    Create {
        name: String,
        #[arg(long, default_value_t = 1)]
        replicas: u32,
        #[arg(long, default_value_t = 0)]
        pg_port: u16,
        /// Optional S3/local object store destination (`file:///path` or `s3://bucket/prefix`).
        #[arg(long)]
        archive: Option<String>,
        #[arg(long)]
        archive_endpoint: Option<String>,
        #[arg(long)]
        archive_region: Option<String>,
        /// Optional scale-to-zero idle timeout in milliseconds.
        #[arg(long)]
        idle_suspend_ms: Option<u64>,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
    /// List Managed Postgres databases, VIPs, active compute nodes, and fencing tokens.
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
    /// Create an instant O(1) Copy-on-Write branch of a Managed Postgres database.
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
    /// List Copy-on-Write branches and storage horizons of a Mini-Neon database.
    Branches {
        db: String,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
    /// Delete a leaf branch of a Mini-Neon database.
    BranchDelete {
        db: String,
        name: String,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
    /// Suspend compute (flush to S3 + scale to zero) for a Mini-Neon database branch.
    Suspend {
        db: String,
        #[arg(long, default_value = "main")]
        branch: String,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
    /// Wake suspended compute for a Mini-Neon database branch.
    Wake {
        db: String,
        #[arg(long, default_value = "main")]
        branch: String,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
    /// Execute SQL against a Mini-Neon stateless compute branch (supports `AT LSN <n>` time travel!).
    Sql {
        db: String,
        sql: String,
        #[arg(long, default_value = "main")]
        branch: String,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
    /// Flush and compact a Mini-Neon branch into an immutable S3 ImageLayer.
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
pub enum TailscaleAction {
    /// Interactive setup: save Tailscale API key & optional allowed owners list to `<data-dir>/tailscale.env`.
    Setup {
        #[arg(long, default_value = "/var/lib/alakir")]
        data_dir: PathBuf,
        /// Allowed Tailscale user login(s) (repeatable; leave empty to allow all tailnet admins).
        #[arg(long = "owner")]
        owners: Vec<String>,
        /// Tailscale Service name for Alakir itself (default `alakir`; empty string disables self-serve).
        #[arg(long, default_value = "alakir")]
        self_service: String,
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
    /// Set one or more cluster secrets.
    ///
    /// Any bare `NAME` without `=` prompts interactively with hidden input (or reads stdin when piped),
    /// keeping secrets out of your shell history:
    ///   alakir secret set CLERK_SECRET_KEY
    ///   alakir secret set CLERK_SECRET_KEY CLERK_PUBLISHABLE_KEY GATEWAY_API_TOKEN
    ///   alakir secret set K1=V1 K2=V2
    ///   alakir secret set --from-env .env
    ///   alakir secret set CLERK_PEM_PUBLIC_KEY < pub.pem
    Set {
        /// Secret names to prompt for (`NAME`) and/or inline `KEY=VALUE` pairs.
        #[arg(value_name = "NAME | KEY=VALUE")]
        pairs: Vec<String>,
        /// Load `KEY=VALUE` secrets from an env file (pass `-` to read from stdin).
        #[arg(long, value_name = "PATH")]
        from_env: Option<PathBuf>,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
    /// List secret names and versions (never prints secret values).
    List {
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
    /// Delete one or more cluster secrets by name.
    Delete {
        #[arg(required = true)]
        names: Vec<String>,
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
            tailscale_ingress,
            tailscale_service_tag,
            tailscale_owners,
            tailscale_self_service,
            ingress_https,
            redirect_https,
            acme_email,
            acme_staging,
            self_signed_certs,
            dns_addr,
            no_vip_forwarder,
            temporal_addr,
            no_temporal,
            cas_cache_mb,
            neon_page_cache_mb,
            neon_max_cached_layers,
            do_max_cached_layers,
        } => {
            let cfg = NodeConfig::load(&data_dir)?;
            let mut cache_cfg = CacheConfig::from_env();
            if let Some(mb) = cas_cache_mb {
                cache_cfg.cas_disk_bytes = mb.saturating_mul(1024 * 1024);
            }
            if let Some(mb) = neon_page_cache_mb {
                cache_cfg.neon_page_cache_bytes = mb.saturating_mul(1024 * 1024);
            }
            if let Some(n) = neon_max_cached_layers {
                cache_cfg.neon_max_cached_layers = n.max(1);
            }
            if let Some(n) = do_max_cached_layers {
                cache_cfg.do_max_cached_layers = n.max(1);
            }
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
            let (effective_ingress_http, tailscale) = if tailscale_ingress {
                // Default to the standard local edge ingress used by the packaged unit.
                let addr = ingress_http
                    .clone()
                    .unwrap_or_else(|| "127.0.0.1:7480".to_string());
                let cli_path = std::env::var("ALAKIR_TAILSCALE_BIN")
                    .unwrap_or_else(|_| "tailscale".to_string());
                let mut ts_cfg = crate::tailscale::TailscaleConfig::from_env_and_dir(
                    Some(&data_dir),
                    Some(&addr),
                    tailscale_service_tag,
                    cli_path,
                    &tailscale_owners,
                )?;
                let file_env = crate::tailscale::read_tailscale_env_file(&data_dir);
                let effective_self = std::env::var("ALAKIR_TAILSCALE_SELF_SERVICE")
                    .ok()
                    .or_else(|| file_env.get("ALAKIR_TAILSCALE_SELF_SERVICE").cloned())
                    .unwrap_or(tailscale_self_service);
                let trimmed_self = effective_self.trim();
                if !trimmed_self.is_empty() {
                    let label = trimmed_self
                        .to_ascii_lowercase()
                        .strip_prefix("svc:")
                        .unwrap_or(&trimmed_self.to_ascii_lowercase())
                        .to_string();
                    ts_cfg.self_service = Some(crate::tailscale::SelfServiceTarget {
                        service_name: format!("svc:{label}"),
                        target: String::new(),
                    });
                }
                (Some(addr), Some(ts_cfg))
            } else {
                (ingress_http, None)
            };
            let ingress_cfg = IngressConfig {
                http_addr: effective_ingress_http,
                https_addr: ingress_https,
                redirect_https,
                backend_host_override: mock_runtime.then(|| "127.0.0.1".into()),
                cert_issuer,
                temporal_addr: (!no_temporal).then_some(temporal_addr),
                tailscale,
            };
            let discovery_cfg = DiscoveryConfig {
                dns_addr,
                enable_vip_forwarder: cfg!(target_os = "linux")
                    && !mock_runtime
                    && !no_vip_forwarder,
                vip_bind_override: None,
                backend_host_override: mock_runtime.then(|| "127.0.0.1".into()),
            };
            let handle = spawn_daemon_with_caches(
                &data_dir,
                runtime,
                wg_runtime,
                EngineConfig::default(),
                ingress_cfg,
                discovery_cfg,
                cache_cfg,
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
            let client = client_for(api);
            deploy_unified_target(&client, &target, cache.as_deref(), wait, timeout).await
        }
        Commands::Run {
            name,
            id,
            input,
            env,
            async_mode,
            timeout_ms,
            api,
        } => {
            let client = client_for(api);
            let env_map = parse_labels(&env)?;
            let resp: RunWorkloadResponse = client
                .post(
                    &format!("/v1/run/{name}"),
                    &RunWorkloadRequest {
                        id,
                        input,
                        input_b64: None,
                        env: env_map,
                        async_mode,
                        timeout_ms,
                    },
                )
                .await?;
            match resp.kind.as_str() {
                "job" => {
                    println!(
                        "Triggered job '{}' (job_run_id={})",
                        resp.name,
                        resp.job_run_id.unwrap_or(0)
                    );
                }
                _ => {
                    println!(
                        "Ran workflow '{}/{}/{}' (lsn={:?})",
                        resp.worker.as_deref().unwrap_or(""),
                        resp.class.as_deref().unwrap_or(""),
                        resp.id.as_deref().unwrap_or(""),
                        resp.lsn
                    );
                    if let Some(txt) = resp.output_utf8 {
                        println!("{txt}");
                    } else if let Some(b64) = resp.output_b64 {
                        println!("base64:{b64}");
                    }
                }
            }
            Ok(())
        }
        Commands::Graph { json, dot, api } => {
            let client = client_for(api);
            if dot {
                let raw = client.get_raw("/v1/graph?format=dot").await?;
                print!("{}", String::from_utf8_lossy(&raw));
                return Ok(());
            }
            if json {
                let raw = client.get_raw("/v1/graph").await?;
                println!("{}", String::from_utf8_lossy(&raw));
                return Ok(());
            }
            let graph: CapabilityGraph = client.get("/v1/graph").await?;
            println!(
                "Capability Graph ({} nodes, {} edges):",
                graph.nodes.len(),
                graph.edges.len()
            );
            for e in &graph.edges {
                println!("  {} --[{}]--> {}", e.from, e.capability, e.to);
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
        Commands::Costs { api, json } => {
            let client = client_for(api);
            if json {
                let raw = client.get_raw("/v1/costs").await?;
                println!("{}", String::from_utf8_lossy(&raw));
                return Ok(());
            }
            let resp: crate::api::ClusterS3CostResponse = client.get("/v1/costs").await?;
            let c = &resp.cluster_total;
            let t = &c.total;
            println!(
                "AWS S3 Cost Estimate ({} nodes, uptime {}s, model={}):",
                resp.nodes.len(),
                c.uptime_secs,
                c.rates.pricing_model
            );
            println!(
                "  Projected monthly total: ${:.4}/mo (requests: ${:.4}/mo, storage: ${:.4}/mo for {:.2} MB)",
                c.estimated_monthly_total_usd,
                c.projected_monthly_request_cost_usd,
                c.estimated_monthly_storage_cost_usd,
                c.storage_bytes as f64 / 1_000_000.0
            );
            println!(
                "  Operations: PUT={} LIST={} GET={} RANGE_GET={} HEAD={} DELETE={} (so far: ${:.6})",
                t.puts, t.lists, t.gets, t.range_gets, t.heads, t.deletes, c.request_cost_usd
            );
            println!("  By subsystem:");
            for (name, s) in &c.by_subsystem {
                println!(
                    "    {:<10} PUT/LIST={:<8} GET/RNG/HEAD={:<8} DEL={:<6} up={:.1}KB down={:.1}KB cost=${:.6}",
                    name,
                    s.class_a_ops(),
                    s.class_b_ops(),
                    s.deletes,
                    s.bytes_put as f64 / 1024.0,
                    s.bytes_get as f64 / 1024.0,
                    s.request_cost_usd()
                );
            }
            Ok(())
        }
        Commands::RaftBackup { api, json } => {
            let client = client_for(api);
            let res: crate::raft_backup::RaftBackupResult = client
                .post("/v1/raft/backup", &serde_json::json!({}))
                .await?;
            if json {
                println!("{}", serde_json::to_string_pretty(&res)?);
            } else {
                println!(
                    "Backed up Core Raft state to {} (term={}, applied_index={}, {} bytes)",
                    res.key, res.leader_term, res.applied_index, res.bytes
                );
            }
            Ok(())
        }
        Commands::RaftRestore {
            data_dir,
            s3_target,
            s3_endpoint,
            s3_region,
            secret_key,
            node_id,
        } => {
            let target = if let Some(uri) = s3_target {
                crate::pg_archive::ArchiveTarget {
                    uri,
                    endpoint: s3_endpoint,
                    region: s3_region
                        .or_else(|| std::env::var("AWS_REGION").ok().filter(|s| !s.is_empty()))
                        .unwrap_or_else(|| "us-east-1".into()),
                    creds: None,
                }
            } else {
                crate::raft_backup::default_raft_backup_target(&data_dir)
            };
            let key = if let Some(b64) = secret_key {
                let k = crate::crypto::SecretKey::from_b64(&b64)?;
                k.save_to_dir(&data_dir)?;
                k
            } else {
                crate::crypto::SecretKey::load_from_dir(&data_dir)?
            };
            let (hdr, state) = crate::raft_backup::restore_raft_backup_to_dir(
                &target,
                &key,
                &data_dir,
                alakir_core::types::NodeId(node_id),
            )
            .await?;
            println!(
                "Restored Core Raft state from {} into {} (backed_up term={}, index={} -> bootstrap node-{}): {} services, {} workers, {} databases, {} DO shards, {} secrets, {} certs",
                crate::raft_backup::raft_backup_key(hdr.leader_term, hdr.applied_index),
                data_dir.display(),
                hdr.leader_term,
                hdr.applied_index,
                node_id,
                state.services.len(),
                state.workers.len(),
                state.databases.len(),
                state.do_shards.len(),
                state.secrets.len(),
                state.certs.len(),
            );
            Ok(())
        }
        Commands::NixCache { action } => match action {
            NixCacheCommand::Pubkey { api, json } => {
                let res: crate::nix_cache::NixCachePubkeyResponse =
                    client_for(api).get("/nix-cache/pubkey").await?;
                if json {
                    println!("{}", serde_json::to_string_pretty(&res)?);
                } else {
                    println!("{}", res.public_key);
                }
                Ok(())
            }
            NixCacheCommand::Invalidate { paths, api } => {
                let mut hashes = Vec::with_capacity(paths.len());
                for p in paths {
                    let base = p.rsplit('/').next().unwrap_or(p.as_str());
                    let hash = base.split('-').next().unwrap_or(base);
                    if !alakir_core::nix_cache::is_valid_store_hash(hash) {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidInput,
                            format!("invalid Nix store path or hash: {p}"),
                        ));
                    }
                    hashes.push(hash.to_string());
                }
                let res: crate::nix_cache::NixCacheInvalidateResponse = client_for(api)
                    .post(
                        "/nix-cache/invalidate",
                        &crate::nix_cache::NixCacheInvalidateRequest { hashes },
                    )
                    .await?;
                println!("Invalidated {} cached Nix store path(s)", res.invalidated);
                Ok(())
            }
        },
        Commands::Ci { action } => match action {
            CiCommand::Run {
                flake_ref,
                repo,
                attrs,
                no_cache,
                api,
                json,
            } => {
                let inferred_repo = repo.unwrap_or_else(|| {
                    if let Some(rest) = flake_ref.strip_prefix("github:") {
                        let mut parts = rest.split('/');
                        if let (Some(o), Some(r)) = (parts.next(), parts.next()) {
                            return format!("{o}/{r}");
                        }
                    }
                    "local/repo".to_string()
                });
                let run: alakir_core::ci::CiRunState = client_for(api)
                    .post(
                        "/v1/ci/runs",
                        &crate::ci::StartCiRunRequest {
                            repo: inferred_repo,
                            flake_ref,
                            attrs,
                            effects: Vec::new(),
                            git_rev: None,
                            git_ref: None,
                            trigger: Some("cli".into()),
                            installation_id: None,
                            no_cache,
                        },
                    )
                    .await?;
                if json {
                    println!("{}", serde_json::to_string_pretty(&run)?);
                } else {
                    println!(
                        "Started CI run {}/{} ({:?}) for {}",
                        run.repo, run.run_id, run.status, run.flake_ref
                    );
                }
                Ok(())
            }
            CiCommand::Repos { api, json } => {
                let repos: Vec<alakir_core::ci::CiRepoState> =
                    client_for(api).get("/v1/ci/repos").await?;
                if json {
                    println!("{}", serde_json::to_string_pretty(&repos)?);
                } else if repos.is_empty() {
                    println!("No CI repositories recorded yet.");
                } else {
                    for r in &repos {
                        let latest = r
                            .recent_runs
                            .first()
                            .map(|run| format!("{} ({:?})", run.run_id, run.status))
                            .unwrap_or_else(|| "none".into());
                        println!(
                            "{:<36} runs={:<4} latest={}",
                            r.repo,
                            r.recent_runs.len(),
                            latest
                        );
                    }
                }
                Ok(())
            }
            CiCommand::Status {
                repo,
                run_id,
                api,
                json,
            } => {
                let client = client_for(api);
                if let Some(rid) = run_id {
                    let run: alakir_core::ci::CiRunState =
                        client.get(&format!("/v1/ci/runs/{repo}/{rid}")).await?;
                    if json {
                        println!("{}", serde_json::to_string_pretty(&run)?);
                    } else {
                        println!(
                            "CI Run {}/{}  status={:?}  flake={}",
                            run.repo, run.run_id, run.status, run.flake_ref
                        );
                        for n in run.nodes.values() {
                            println!(
                                "  {:<10} {:<40} system={:<14} attempts={} id={}",
                                format!("{:?}", n.status),
                                n.label,
                                n.kind.system(),
                                n.attempts,
                                n.id
                            );
                        }
                    }
                } else {
                    let st: alakir_core::ci::CiRepoState =
                        client.get(&format!("/v1/ci/repos/{repo}")).await?;
                    if json {
                        println!("{}", serde_json::to_string_pretty(&st)?);
                    } else {
                        println!("CI Runs for {} ({} recent):", st.repo, st.recent_runs.len());
                        for r in &st.recent_runs {
                            println!(
                                "  {:<8} {:<11} nodes={} (passed={} cached={} failed={}) {}",
                                r.run_id,
                                format!("{:?}", r.status),
                                r.total_nodes,
                                r.passed_nodes,
                                r.cached_nodes,
                                r.failed_nodes,
                                r.flake_ref
                            );
                        }
                    }
                }
                Ok(())
            }
            CiCommand::Invalidate {
                repo,
                run_id,
                node_ids,
                all,
                api,
            } => {
                let res: crate::ci::InvalidateCiRunResponse = client_for(api)
                    .post(
                        &format!("/v1/ci/runs/{repo}/{run_id}/invalidate"),
                        &crate::ci::InvalidateCiRunRequest { node_ids, all },
                    )
                    .await?;
                println!(
                    "Invalidated {} Nix cache entry/entries and re-queued {}/{} ({:?})",
                    res.invalidated_hashes, res.run.repo, res.run.run_id, res.run.status
                );
                Ok(())
            }
        },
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
            SecretAction::Set {
                pairs,
                from_env,
                api,
            } => {
                let from_env_stdin = matches!(from_env.as_deref(), Some(p) if p == Path::new("-"));
                let env_text = match from_env {
                    Some(path) if path == Path::new("-") => {
                        let mut buf = String::new();
                        std::io::Read::read_to_string(&mut std::io::stdin(), &mut buf)?;
                        Some(buf)
                    }
                    Some(path) => Some(std::fs::read_to_string(&path).map_err(|e| {
                        io::Error::new(e.kind(), format!("read --from-env {}: {e}", path.display()))
                    })?),
                    None => None,
                };
                let (mut entries, prompt_names) = plan_secret_set(env_text.as_deref(), &pairs)?;
                if !prompt_names.is_empty() {
                    if from_env_stdin {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidInput,
                            "cannot combine `--from-env -` with bare secret names that require prompting",
                        ));
                    }
                    for (k, v) in read_secret_values_interactive(&prompt_names)? {
                        entries.insert(k, v);
                    }
                }
                let client = client_for(api);
                for (name, value) in &entries {
                    let encoded = crate::do_backend::percent_encode_segment(name);
                    client
                        .put(
                            &format!("/v1/secrets/{encoded}"),
                            &SetSecretRequest {
                                value: value.as_bytes().to_vec(),
                            },
                        )
                        .await?;
                    println!("Set secret {name}");
                }
                if entries.len() > 1 {
                    println!("Set {} secrets", entries.len());
                }
                Ok(())
            }
            SecretAction::List { api } => {
                let st: StateResponse = client_for(api).get("/v1/state").await?;
                if st.state.secrets.is_empty() {
                    println!("(no secrets)");
                } else {
                    for (name, entry) in &st.state.secrets {
                        println!("{}  v{}", name.0, entry.version);
                    }
                }
                Ok(())
            }
            SecretAction::Delete { names, api } => {
                let client = client_for(api);
                for name in names {
                    let encoded = crate::do_backend::percent_encode_segment(&name);
                    client.delete(&format!("/v1/secrets/{encoded}")).await?;
                    println!("Deleted secret {name}");
                }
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
                archive,
                archive_endpoint,
                archive_region,
                idle_suspend_ms,
                api,
            } => {
                let mut spec = PgSpec::new(name.clone(), replicas);
                spec.pg_port = pg_port;
                spec.idle_suspend_ms = idle_suspend_ms;
                spec.archive = archive.map(|target| PgArchiveConfig {
                    target,
                    endpoint: archive_endpoint,
                    region: archive_region,
                    credentials_secret: None,
                });
                let res: serde_json::Value = client_for(api).post("/v1/databases", &spec).await?;
                println!(
                    "Created Managed Postgres '{name}' (replicas={replicas}, dns=pg-{name}.alakir:5432, vip={})",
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
                let digest = crate::cas::CasStore::compute_digest(&wasm_bytes);
                let client = ApiClient::new(api).with_token(api_token);
                // Content-addressed upload deduplication: only upload Wasm if missing from S3 CAS.
                let missing: crate::api::CasMissingResponse = client
                    .post(
                        "/v1/cas/missing",
                        &crate::api::CasMissingRequest {
                            digests: vec![digest.clone()],
                        },
                    )
                    .await?;
                if !missing.missing.is_empty() {
                    let _ = client.post_raw_bytes("/v1/cas", &wasm_bytes).await?;
                }
                let req = DeployWorkerRequest {
                    name: WorkerName(name.clone()),
                    wasm_digest: Some(digest.clone()),
                    wasm_len: Some(wasm_bytes.len() as u64),
                    wasm_b64: None,
                    assets_digest: None,
                    routes: parsed_routes,
                    do_classes: classes,
                    env: BTreeMap::new(),
                    secret_env: BTreeMap::new(),
                    required_secrets: Vec::new(),
                    databases: Vec::new(),
                    max_fuel: None,
                    max_memory_mb: None,
                    reply_timeout_ms: None,
                    capabilities: None,
                };
                let _: serde_json::Value = client.post("/v1/workers", &req).await?;
                println!(
                    "deployed worker '{name}' ({} bytes, {digest})",
                    wasm_bytes.len()
                );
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
        Commands::Tailscale { action } => match action {
            TailscaleAction::Setup {
                data_dir,
                owners,
                self_service,
            } => {
                use std::io::{BufRead, IsTerminal, Write};

                let existing = crate::tailscale::read_tailscale_env_file(&data_dir);

                // 1. Tailscale API key (env -> masked `*` next-line TTY prompt -> keep existing)
                let api_key = if let Ok(v) = std::env::var("TAILSCALE_API_KEY")
                    && !v.trim().is_empty()
                {
                    let trimmed = v.trim().to_string();
                    crate::tailscale::validate_tailscale_api_key(&trimmed)
                        .map_err(|msg| io::Error::new(io::ErrorKind::InvalidInput, msg))?;
                    Some(trimmed)
                } else if std::io::stdin().is_terminal() {
                    const KEYS_URL: &str = "https://console.tailscale.com/admin/settings/keys";
                    if std::io::stdout().is_terminal() {
                        println!(
                            "Create a Tailscale API access token at: \x1b]8;;{KEYS_URL}\x1b\\\x1b[4;36m{KEYS_URL}\x1b[0m\x1b]8;;\x1b\\"
                        );
                    } else {
                        println!("Create a Tailscale API access token at: {KEYS_URL}");
                    }
                    println!(
                        "Note: use an API access token (`tskey-api-...`), NOT a node auth key (`tskey-auth-...`)."
                    );
                    let hint = if existing.contains_key("TAILSCALE_API_KEY") {
                        "Tailscale API key (tskey-api-..., Enter to keep existing):"
                    } else {
                        "Tailscale API key (tskey-api-..., Enter to skip API auto-provisioning):"
                    };
                    loop {
                        let entered = read_masked_secret_next_line(hint)?;
                        let trimmed = entered.trim();
                        if trimmed.is_empty() {
                            break existing.get("TAILSCALE_API_KEY").cloned();
                        }
                        match crate::tailscale::validate_tailscale_api_key(trimmed) {
                            Ok(()) => break Some(trimmed.to_string()),
                            Err(msg) => {
                                eprintln!("Invalid key: {msg}\n");
                            }
                        }
                    }
                } else {
                    existing.get("TAILSCALE_API_KEY").cloned()
                };

                // 2. Owners list (CLI flags -> next-line interactive prompt -> blank = allow tailnet admins)
                let final_owners: Vec<String> = if !owners.is_empty() {
                    owners
                        .iter()
                        .flat_map(|s| crate::tailscale::parse_owners_list(s))
                        .collect()
                } else if std::io::stdin().is_terminal() {
                    let current = existing
                        .get("ALAKIR_TAILSCALE_OWNERS")
                        .map(String::as_str)
                        .unwrap_or("");
                    if current.is_empty() {
                        println!(
                            "\nAllowed Tailscale owners (comma-separated logins, Enter = allow all tailnet admins):"
                        );
                    } else {
                        println!(
                            "\nAllowed Tailscale owners [current: {current}] (Enter = keep, 'admins' = allow all tailnet admins):"
                        );
                    }
                    print!("> ");
                    let _ = std::io::stdout().flush();
                    let mut line = String::new();
                    std::io::stdin().lock().read_line(&mut line)?;
                    let trimmed = line.trim();
                    if trimmed.eq_ignore_ascii_case("admins") {
                        Vec::new()
                    } else if trimmed.is_empty() {
                        crate::tailscale::parse_owners_list(current)
                            .into_iter()
                            .collect()
                    } else {
                        crate::tailscale::parse_owners_list(trimmed)
                            .into_iter()
                            .collect()
                    }
                } else {
                    existing
                        .get("ALAKIR_TAILSCALE_OWNERS")
                        .map(|s| crate::tailscale::parse_owners_list(s).into_iter().collect())
                        .unwrap_or_default()
                };

                let self_svc = if self_service.trim().is_empty() {
                    None
                } else {
                    Some(self_service.trim())
                };
                let saved_path = crate::tailscale::save_tailscale_env_file(
                    &data_dir,
                    api_key.as_deref(),
                    &final_owners,
                    self_svc,
                )?;
                println!(
                    "Saved Tailscale config to {} (mode 0600)",
                    saved_path.display()
                );

                if !final_owners.is_empty() {
                    println!("Allowed owners: {}", final_owners.join(", "));
                } else {
                    println!("Allowed users:  all active tailnet admins (owner/admin)");
                }
                if let Some(svc) = self_svc {
                    println!("Self service:   svc:{svc} (will serve Alakir dashboard/API)");
                }

                // Live key verification + admin preview when an API key was provided.
                if let Some(key) = api_key {
                    let verify_cfg = crate::tailscale::TailscaleConfig {
                        ingress: "127.0.0.1:7480".parse().unwrap(),
                        service_tag: crate::tailscale::DEFAULT_SERVICE_TAG.to_string(),
                        api_key: Some(key),
                        oauth_client_id: String::new(),
                        oauth_client_secret: String::new(),
                        oauth_scopes: Vec::new(),
                        self_service: None,
                        owners: final_owners.iter().cloned().collect(),
                        api_base: std::env::var("ALAKIR_TAILSCALE_API_URL")
                            .unwrap_or_else(|_| crate::tailscale::DEFAULT_API_BASE.to_string()),
                        cli_path: "tailscale".to_string(),
                        cli_timeout: std::time::Duration::from_secs(10),
                        reconcile_interval: crate::tailscale::DEFAULT_RECONCILE_INTERVAL,
                    };
                    match crate::tailscale::fetch_admin_logins(&verify_cfg).await {
                        Ok(admins) => {
                            let list: Vec<String> = admins.into_iter().collect();
                            println!(
                                "Verified Tailscale API key — {} active admin(s): {}",
                                list.len(),
                                list.join(", ")
                            );
                        }
                        Err(err) => {
                            eprintln!("Warning: could not verify Tailscale API key: {err}");
                        }
                    }
                }
                println!(
                    "\nStart or restart daemon with:\n  alakir daemon --data-dir {} --tailscale-ingress",
                    data_dir.display()
                );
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
                        &DoForkRequest {
                            dst_id,
                            lsn,
                            override_state_b64: None,
                        },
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
        Commands::CiExec { input_digest } => crate::ci::run_ci_exec_cli(&input_digest).await,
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
        let cache_url = cfg.binary_cache.clone().or_else(|| {
            let local_api = cfg
                .api_addr
                .strip_prefix("0.0.0.0:")
                .map(|port| format!("127.0.0.1:{port}"))
                .or_else(|| {
                    cfg.api_addr
                        .strip_prefix("[::]:")
                        .map(|port| format!("[::1]:{port}"))
                })
                .unwrap_or_else(|| cfg.api_addr.clone());
            Some(format!("http://{local_api}/nix-cache"))
        });
        let cache_pubkey = crate::crypto::SecretKey::load_from_dir(data_dir)
            .ok()
            .and_then(|sk| {
                sk.derive_nix_signing_key(crate::crypto::DEFAULT_NIX_SIGNING_KEY_NAME)
                    .ok()
            })
            .map(|nk| nk.public_key_string());
        let nix = crate::runtime::nix::NixCache::new(cache_url, data_dir.join("gcroots"))
            .with_auth(cache_pubkey, cfg.api_token.clone());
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

async fn load_or_eval_json(target: &str) -> io::Result<(serde_json::Value, bool)> {
    let as_path = Path::new(target);
    if as_path.exists() {
        let bytes = std::fs::read(as_path)?;
        let val = serde_json::from_slice(&bytes)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        return Ok((val, false));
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
    let val = serde_json::from_slice(&eval.stdout)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    Ok((val, true))
}

async fn ensure_nix_store_path(
    store_path: &str,
    flake_hint: Option<&str>,
    cache: Option<&str>,
) -> io::Result<()> {
    if !Path::new(store_path).exists() {
        let mut built = false;
        if let Some(hint) = flake_hint {
            built = TokioCommand::new("nix")
                .args([
                    "--extra-experimental-features",
                    "nix-command flakes",
                    "build",
                    "--no-link",
                    &format!("{hint}.package"),
                ])
                .status()
                .await
                .is_ok_and(|s| s.success());
        }
        if !built {
            let fallback = TokioCommand::new("nix")
                .args([
                    "--extra-experimental-features",
                    "nix-command flakes",
                    "build",
                    "--no-link",
                    store_path,
                ])
                .status()
                .await?;
            if !fallback.success() {
                return Err(io::Error::other(format!("nix build {store_path} failed")));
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
                store_path,
            ])
            .status()
            .await?;
        if !copy.success() {
            return Err(io::Error::other(format!(
                "nix copy --to {cache_url} {store_path} failed"
            )));
        }
    }
    Ok(())
}

async fn upload_cas_dedup(client: &ApiClient, blobs: Vec<Vec<u8>>) -> io::Result<Vec<CasDigest>> {
    if blobs.is_empty() {
        return Ok(Vec::new());
    }
    let digests: Vec<CasDigest> = blobs
        .iter()
        .map(|b| crate::cas::CasStore::compute_digest(b))
        .collect();
    let missing: CasMissingResponse = client
        .post(
            "/v1/cas/missing",
            &CasMissingRequest {
                digests: digests.clone(),
            },
        )
        .await?;
    let missing_set: std::collections::BTreeSet<CasDigest> = missing.missing.into_iter().collect();
    for (digest, bytes) in digests.iter().zip(blobs.iter()) {
        if missing_set.contains(digest) {
            let _ = client.post_raw_bytes("/v1/cas", bytes).await?;
        }
    }
    Ok(digests)
}

fn guess_content_type(path: &Path) -> &'static str {
    match path
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or("")
        .to_ascii_lowercase()
        .as_str()
    {
        "html" | "htm" => "text/html; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "js" | "mjs" => "application/javascript; charset=utf-8",
        "json" => "application/json",
        "svg" => "image/svg+xml",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "webp" => "image/webp",
        "ico" => "image/x-icon",
        "woff2" => "font/woff2",
        "wasm" => "application/wasm",
        "txt" => "text/plain; charset=utf-8",
        _ => "application/octet-stream",
    }
}

fn walk_dir_files(root: &Path, dir: &Path, out: &mut Vec<(String, PathBuf)>) -> io::Result<()> {
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let p = entry.path();
        if p.is_dir() {
            walk_dir_files(root, &p, out)?;
        } else if p.is_file() {
            let rel = p
                .strip_prefix(root)
                .unwrap_or(&p)
                .to_string_lossy()
                .replace('\\', "/");
            out.push((format!("/{rel}"), p));
        }
    }
    Ok(())
}

async fn upload_assets_dir(client: &ApiClient, dir: &Path) -> io::Result<CasDigest> {
    let mut files = Vec::new();
    walk_dir_files(dir, dir, &mut files)?;
    files.sort_by(|a, b| a.0.cmp(&b.0));

    let mut blobs = Vec::with_capacity(files.len());
    for (_, path) in &files {
        blobs.push(std::fs::read(path)?);
    }
    let digests = upload_cas_dedup(client, blobs).await?;

    let mut manifest = BTreeMap::new();
    for ((rel, path), digest) in files.into_iter().zip(digests) {
        manifest.insert(
            rel,
            serde_json::json!({
                "digest": digest.0,
                "content_type": guess_content_type(&path),
            }),
        );
    }
    let manifest_bytes = serde_json::to_vec(&manifest).map_err(io::Error::other)?;
    let manifest_digests = upload_cas_dedup(client, vec![manifest_bytes]).await?;
    Ok(manifest_digests.into_iter().next().unwrap())
}

/// Resolve a Worker JSON object that may contain `wasm_path` and/or `assets_dir` into a `WorkerSpec`
/// by uploading missing blobs to S3 CAS.
async fn materialize_worker_spec(
    client: &ApiClient,
    mut obj: serde_json::Map<String, serde_json::Value>,
) -> io::Result<WorkerSpec> {
    if let Some(wasm_path) = obj
        .remove("wasm_path")
        .and_then(|v| v.as_str().map(str::to_string))
    {
        let p = PathBuf::from(&wasm_path);
        let bytes = std::fs::read(&p).map_err(|e| {
            io::Error::new(
                e.kind(),
                format!("failed to read wasm_path '{wasm_path}': {e}"),
            )
        })?;
        let wasm_len = bytes.len() as u64;
        let digest = upload_cas_dedup(client, vec![bytes])
            .await?
            .into_iter()
            .next()
            .unwrap();
        obj.insert("wasm_digest".into(), serde_json::Value::String(digest.0));
        obj.insert("wasm_len".into(), serde_json::Value::from(wasm_len));
    }
    if let Some(assets_dir) = obj
        .remove("assets_dir")
        .and_then(|v| v.as_str().map(str::to_string))
    {
        let dir = PathBuf::from(&assets_dir);
        let assets_digest = upload_assets_dir(client, &dir).await?;
        obj.insert(
            "assets_digest".into(),
            serde_json::Value::String(assets_digest.0),
        );
    }
    serde_json::from_value(serde_json::Value::Object(obj)).map_err(|e| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid WorkerSpec: {e}"),
        )
    })
}

fn collect_named_list(
    val: Option<serde_json::Value>,
) -> io::Result<Vec<serde_json::Map<String, serde_json::Value>>> {
    match val {
        None | Some(serde_json::Value::Null) => Ok(Vec::new()),
        Some(serde_json::Value::Array(arr)) => arr
            .into_iter()
            .map(|v| {
                v.as_object()
                    .cloned()
                    .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "expected object"))
            })
            .collect(),
        Some(serde_json::Value::Object(map)) => map
            .into_iter()
            .map(|(k, v)| {
                let mut obj = v.as_object().cloned().ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("entry '{k}' must be object"),
                    )
                })?;
                obj.entry("name").or_insert(serde_json::Value::String(k));
                Ok(obj)
            })
            .collect(),
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "expected array or map",
        )),
    }
}

async fn deploy_unified_target(
    client: &ApiClient,
    target: &str,
    cache: Option<&str>,
    wait: bool,
    timeout: u64,
) -> io::Result<()> {
    let (val, from_nix) = load_or_eval_json(target).await?;
    let Some(obj) = val.as_object() else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "deploy target must evaluate to a JSON object",
        ));
    };

    let is_app_bundle = obj.get("kind").and_then(|v| v.as_str()) == Some("app")
        || obj.contains_key("services")
        || obj.contains_key("workers")
        || obj.contains_key("jobs")
        || obj.contains_key("crons");

    if is_app_bundle {
        let mut bundle = AppDeployRequest::default();
        for db_obj in collect_named_list(obj.get("databases").cloned())? {
            let db: PgSpec = serde_json::from_value(serde_json::Value::Object(db_obj))
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("PgSpec: {e}")))?;
            bundle.databases.push(db);
        }
        for svc_obj in collect_named_list(obj.get("services").cloned())? {
            let svc: ServiceSpec = serde_json::from_value(serde_json::Value::Object(svc_obj))
                .map_err(|e| {
                    io::Error::new(io::ErrorKind::InvalidData, format!("ServiceSpec: {e}"))
                })?;
            if from_nix {
                ensure_nix_store_path(&svc.store_path.0, None, cache).await?;
            }
            bundle.services.push(svc);
        }
        for job_obj in collect_named_list(obj.get("jobs").cloned())? {
            let job: JobSpec = serde_json::from_value(serde_json::Value::Object(job_obj))
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("JobSpec: {e}")))?;
            if from_nix {
                ensure_nix_store_path(&job.store_path.0, None, cache).await?;
            }
            bundle.jobs.push(job);
        }
        for cron_obj in collect_named_list(obj.get("crons").cloned())? {
            let cron: CronDeploySpec = serde_json::from_value(serde_json::Value::Object(cron_obj))
                .map_err(|e| {
                    io::Error::new(io::ErrorKind::InvalidData, format!("CronDeploySpec: {e}"))
                })?;
            if from_nix {
                ensure_nix_store_path(&cron.job.store_path.0, None, cache).await?;
            }
            bundle.crons.push(cron);
        }
        for w_obj in collect_named_list(obj.get("workers").cloned())? {
            let w = materialize_worker_spec(client, w_obj).await?;
            bundle.workers.push(w);
        }

        let prev_gens: BTreeMap<ServiceName, u64> = if wait && !bundle.services.is_empty() {
            client
                .get::<StateResponse>("/v1/state")
                .await
                .map(|s| {
                    s.state
                        .services
                        .into_iter()
                        .map(|(k, v)| (k, v.generation))
                        .collect()
                })
                .unwrap_or_default()
        } else {
            BTreeMap::new()
        };

        let resp: AppDeployResponse = client.post("/v1/apps/deploy", &bundle).await?;
        println!(
            "Deployed app bundle (databases={}, services={}, workers={}, jobs={}, crons={})",
            resp.databases, resp.services, resp.workers, resp.jobs, resp.crons
        );
        if wait {
            for svc in &bundle.services {
                let target_gen = prev_gens.get(&svc.name).copied().unwrap_or(0) + 1;
                wait_for_rollout(
                    client,
                    &svc.name,
                    target_gen,
                    std::time::Duration::from_secs(timeout),
                )
                .await?;
            }
        }
        return Ok(());
    }

    if obj.contains_key("wasm_path") || obj.contains_key("wasm_digest") {
        let w = materialize_worker_spec(client, obj.clone()).await?;
        let req = DeployWorkerRequest {
            name: w.name.clone(),
            wasm_digest: Some(w.wasm_digest.clone()),
            wasm_len: Some(w.wasm_len),
            wasm_b64: None,
            assets_digest: w.assets_digest.clone(),
            routes: w.routes,
            do_classes: w.do_classes,
            env: w.env,
            secret_env: w.secret_env,
            required_secrets: w.required_secrets,
            databases: w.databases,
            max_fuel: w.max_fuel,
            max_memory_mb: w.max_memory_mb,
            reply_timeout_ms: w.reply_timeout_ms,
            capabilities: w.capabilities,
        };
        let _: serde_json::Value = client.post("/v1/workers", &req).await?;
        println!(
            "Deployed worker '{}' ({} bytes, {})",
            w.name.0, w.wasm_len, w.wasm_digest
        );
        return Ok(());
    }

    // Legacy / single ServiceSpec deploy.
    let spec: ServiceSpec =
        serde_json::from_value(val).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    if from_nix {
        ensure_nix_store_path(&spec.store_path.0, Some(target), cache).await?;
    }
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
            client,
            &spec.name,
            prev_gen + 1,
            std::time::Duration::from_secs(timeout),
        )
        .await?;
    }
    Ok(())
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
                .get(&pg_branch_lease_name(&db.spec.name, &BranchName::main()))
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
                    AllocDesired::Drain { .. } | AllocDesired::Stop | AllocDesired::Run => {
                        draining += 1
                    }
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

/// Parse `.env`-formatted lines into `(key, value)` pairs.
/// Supports blank lines, `#` comments, optional `export ` prefix, single/double quotes,
/// and `\n` / `\r` / `\t` / `\"` / `\\` escapes inside double-quoted values.
fn parse_env_file_contents(contents: &str) -> io::Result<Vec<(String, String)>> {
    let mut out = Vec::new();
    for (idx, raw_line) in contents.lines().enumerate() {
        let line_no = idx + 1;
        let line = raw_line.trim_end_matches('\r').trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let line = line.strip_prefix("export ").map(str::trim).unwrap_or(line);
        let Some((k, raw_v)) = line.split_once('=') else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("env file line {line_no}: expected KEY=VALUE"),
            ));
        };
        let key = k.trim();
        if key.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("env file line {line_no}: empty secret name"),
            ));
        }
        let v_trimmed = raw_v.trim();
        let val = if let Some(inner) = v_trimmed
            .strip_prefix('"')
            .and_then(|s| s.strip_suffix('"'))
        {
            unescape_double_quoted(inner)
        } else if let Some(inner) = v_trimmed
            .strip_prefix('\'')
            .and_then(|s| s.strip_suffix('\''))
        {
            inner.to_string()
        } else {
            v_trimmed.to_string()
        };
        out.push((key.to_string(), val));
    }
    Ok(out)
}

fn unescape_double_quoted(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c == '\\'
            && let Some(next) = chars.next()
        {
            match next {
                'n' => out.push('\n'),
                'r' => out.push('\r'),
                't' => out.push('\t'),
                '"' => out.push('"'),
                '\\' => out.push('\\'),
                other => {
                    out.push('\\');
                    out.push(other);
                }
            }
        } else {
            out.push(c);
        }
    }
    out
}

/// Plan `alakir secret set` from `--from-env` and positional args into:
/// - `inline`: already-known `KEY -> VALUE` pairs (`--from-env` + `KEY=VALUE` args)
/// - `prompt_names`: bare secret names (no `=`) whose values should be prompted with hidden input
///   (or read from piped stdin).
fn plan_secret_set(
    from_env_text: Option<&str>,
    pairs: &[String],
) -> io::Result<(BTreeMap<String, String>, Vec<String>)> {
    let mut inline = BTreeMap::new();
    let mut prompt_names = Vec::new();
    if let Some(text) = from_env_text {
        for (k, v) in parse_env_file_contents(text)? {
            inline.insert(k, v);
        }
    }

    for arg in pairs {
        if let Some((k, v)) = arg.split_once('=') {
            let key = k.trim();
            if key.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("invalid secret argument '{arg}': empty secret name"),
                ));
            }
            inline.insert(key.to_string(), v.to_string());
        } else {
            let key = arg.trim();
            if key.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "secret name must not be empty",
                ));
            }
            if !prompt_names.iter().any(|n| n == key) {
                prompt_names.push(key.to_string());
            }
        }
    }

    if inline.is_empty() && prompt_names.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "no secrets provided; use `alakir secret set NAME [NAME2 ...]`, `alakir secret set K1=V1 K2=V2`, or `--from-env .env`",
        ));
    }
    Ok((inline, prompt_names))
}

/// Prompt for secret values with terminal echo disabled (or read piped stdin for a single secret).
fn read_secret_values_interactive(names: &[String]) -> io::Result<Vec<(String, String)>> {
    use std::io::{BufRead, IsTerminal, Read, Write};

    let stdin = std::io::stdin();
    if !stdin.is_terminal() {
        if names.len() != 1 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "stdin is not a TTY: pass a single secret name when piping stdin (or use `--from-env -`)",
            ));
        }
        let mut buf = String::new();
        stdin.lock().read_to_string(&mut buf)?;
        let val = buf
            .strip_suffix("\r\n")
            .or_else(|| buf.strip_suffix('\n'))
            .unwrap_or(&buf)
            .to_string();
        return Ok(vec![(names[0].clone(), val)]);
    }

    struct EchoGuard;
    impl Drop for EchoGuard {
        fn drop(&mut self) {
            let _ = std::process::Command::new("stty")
                .arg("echo")
                .stdin(std::process::Stdio::inherit())
                .status();
        }
    }

    let mut out = Vec::with_capacity(names.len());
    let mut stderr = std::io::stderr();
    let mut reader = stdin.lock();
    for name in names {
        write!(stderr, "Enter value for {name}: ")?;
        stderr.flush()?;
        let _echo_disabled = std::process::Command::new("stty")
            .arg("-echo")
            .stdin(std::process::Stdio::inherit())
            .status()
            .ok()
            .filter(|s| s.success())
            .map(|_| EchoGuard);
        let mut line = String::new();
        let n = reader.read_line(&mut line)?;
        drop(_echo_disabled);
        writeln!(stderr)?;
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!("aborted while reading secret '{name}'"),
            ));
        }
        let val = line
            .strip_suffix("\r\n")
            .or_else(|| line.strip_suffix('\n'))
            .unwrap_or(&line)
            .to_string();
        out.push((name.clone(), val));
    }
    Ok(out)
}

/// Prompt for a secret with the entry on the next line (`> `) and dimmed shadow `*`
/// characters echoed for every typed/pasted character (handling backspace and paste escape codes).
fn read_masked_secret_next_line(prompt: &str) -> io::Result<String> {
    use std::io::{IsTerminal, Read, Write};

    let mut out = io::stderr();
    writeln!(out, "{prompt}")?;
    write!(out, "> ")?;
    out.flush()?;

    let mut stdin = io::stdin().lock();
    if !io::stdin().is_terminal() {
        let mut line = String::new();
        io::BufRead::read_line(&mut stdin, &mut line)?;
        return Ok(line
            .strip_suffix("\r\n")
            .or_else(|| line.strip_suffix('\n'))
            .unwrap_or(&line)
            .to_string());
    }

    struct RawTtyGuard(Option<String>);
    impl Drop for RawTtyGuard {
        fn drop(&mut self) {
            if let Some(saved) = &self.0 {
                let _ = std::process::Command::new("stty")
                    .arg(saved)
                    .stdin(std::process::Stdio::inherit())
                    .status();
            } else {
                let _ = std::process::Command::new("stty")
                    .args(["echo", "icanon"])
                    .stdin(std::process::Stdio::inherit())
                    .status();
            }
        }
    }

    let saved = std::process::Command::new("stty")
        .arg("-g")
        .stdin(std::process::Stdio::inherit())
        .output()
        .ok()
        .filter(|o| o.status.success())
        .and_then(|o| String::from_utf8(o.stdout).ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    let _guard = std::process::Command::new("stty")
        .args(["-echo", "-icanon", "min", "1", "time", "0"])
        .stdin(std::process::Stdio::inherit())
        .status()
        .ok()
        .filter(|s| s.success())
        .map(|_| RawTtyGuard(saved));

    let use_ansi = io::stderr().is_terminal();
    let mut value = String::new();
    let mut byte = [0u8; 1];
    let mut in_escape = false;

    loop {
        let n = stdin.read(&mut byte)?;
        if n == 0 {
            writeln!(out)?;
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "aborted"));
        }
        let b = byte[0];
        if in_escape {
            // Consume CSI / bracketed paste sequences (e.g. ESC [ 2 0 0 ~) until final byte.
            if (0x40..=0x7e).contains(&b) {
                in_escape = false;
            }
            continue;
        }
        match b {
            0x1b => {
                in_escape = true;
            }
            b'\r' | b'\n' => {
                writeln!(out)?;
                out.flush()?;
                return Ok(value);
            }
            0x03 | 0x04 => {
                writeln!(out)?;
                out.flush()?;
                return Err(io::Error::new(io::ErrorKind::Interrupted, "aborted"));
            }
            0x08 | 0x7f => {
                if value.pop().is_some() {
                    write!(out, "\x08 \x08")?;
                    out.flush()?;
                }
            }
            0x20..=0x7e => {
                value.push(b as char);
                if use_ansi {
                    write!(out, "\x1b[2m*\x1b[0m")?;
                } else {
                    write!(out, "*")?;
                }
                out.flush()?;
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod secret_cli_tests {
    use super::*;

    #[test]
    fn secret_set_supports_prompt_multi_and_env_file() {
        let (inline, prompts) = plan_secret_set(
            None,
            &["CLERK_SECRET_KEY".into(), "GATEWAY_API_TOKEN".into()],
        )
        .unwrap();
        assert!(inline.is_empty());
        assert_eq!(prompts, vec!["CLERK_SECRET_KEY", "GATEWAY_API_TOKEN"]);

        let (multi, prompts) =
            plan_secret_set(None, &["A=1".into(), "B=two=2".into(), "C=".into()]).unwrap();
        assert!(prompts.is_empty());
        assert_eq!(multi.len(), 3);
        assert_eq!(multi["A"], "1");
        assert_eq!(multi["B"], "two=2");
        assert_eq!(multi["C"], "");

        let env_file = r#"
            # comment
            export CLERK_SECRET_KEY="sk_live_123"
            CLERK_PEM_PUBLIC_KEY="-----BEGIN PUBLIC KEY-----\nABC\n-----END PUBLIC KEY-----"
            SINGLE='raw\nliteral'
            PLAIN=hello
        "#;
        let (merged, prompts) = plan_secret_set(
            Some(env_file),
            &["PLAIN=overridden".into(), "EXTRA_SECRET".into()],
        )
        .unwrap();
        assert_eq!(merged["CLERK_SECRET_KEY"], "sk_live_123");
        assert_eq!(
            merged["CLERK_PEM_PUBLIC_KEY"],
            "-----BEGIN PUBLIC KEY-----\nABC\n-----END PUBLIC KEY-----"
        );
        assert_eq!(merged["SINGLE"], r"raw\nliteral");
        assert_eq!(merged["PLAIN"], "overridden");
        assert_eq!(prompts, vec!["EXTRA_SECRET"]);
    }

    #[test]
    fn secret_set_clap_parses_multi_and_api_flag() {
        let cli = Cli::try_parse_from([
            "alakir",
            "secret",
            "set",
            "CLERK_SECRET_KEY",
            "B=2",
            "--api",
            "16.171.116.8:7400",
        ])
        .unwrap();
        match cli.command {
            Commands::Secret {
                action:
                    SecretAction::Set {
                        pairs,
                        from_env,
                        api,
                    },
            } => {
                assert_eq!(pairs, vec!["CLERK_SECRET_KEY", "B=2"]);
                assert!(from_env.is_none());
                assert_eq!(api, "16.171.116.8:7400");
            }
            other => panic!("unexpected parsed command: {other:?}"),
        }
    }
}
