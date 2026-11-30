use std::collections::BTreeMap;
use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(transparent))]
pub struct NodeId(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(transparent))]
pub struct AllocId(pub u64);

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(transparent))]
pub struct ServiceName(pub String);

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(transparent))]
pub struct SecretName(pub String);

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(transparent))]
pub struct Domain(pub String);

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(transparent))]
pub struct StorePath(pub String);

/// IPv4 address on the cluster WireGuard mesh (e.g. 10.100.x.y).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct WgIp(pub [u8; 4]);

impl fmt::Display for WgIp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let [a, b, c, d] = self.0;
        write!(f, "{a}.{b}.{c}.{d}")
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum NodeRole {
    Voter,
    Worker,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum NodeStatus {
    Ready,
    Draining,
    Down,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Resources {
    pub memory_mb: u64,
    pub cpu_millicores: u32,
}

impl Resources {
    pub const ZERO: Self = Self {
        memory_mb: 0,
        cpu_millicores: 0,
    };

    pub const fn new(memory_mb: u64, cpu_millicores: u32) -> Self {
        Self {
            memory_mb,
            cpu_millicores,
        }
    }

    pub fn saturating_add(self, rhs: Self) -> Self {
        Self {
            memory_mb: self.memory_mb.saturating_add(rhs.memory_mb),
            cpu_millicores: self.cpu_millicores.saturating_add(rhs.cpu_millicores),
        }
    }

    pub fn saturating_sub(self, rhs: Self) -> Self {
        Self {
            memory_mb: self.memory_mb.saturating_sub(rhs.memory_mb),
            cpu_millicores: self.cpu_millicores.saturating_sub(rhs.cpu_millicores),
        }
    }

    pub fn fits(self, need: Self) -> bool {
        self.memory_mb >= need.memory_mb && self.cpu_millicores >= need.cpu_millicores
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Node {
    pub id: NodeId,
    pub role: NodeRole,
    pub wg_pubkey: String,
    pub wg_ip: WgIp,
    pub control_addr: String,
    pub labels: BTreeMap<String, String>,
    pub capacity: Resources,
    pub status: NodeStatus,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum UpdateStrategy {
    #[default]
    Rolling,
    Recreate,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Route {
    pub host: Domain,
    pub path_prefix: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum HealthCheck {
    HttpGet { path: String },
    Tcp,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ServiceSpec {
    pub name: ServiceName,
    pub store_path: StorePath,
    pub exec: Vec<String>,
    pub replicas: u32,
    #[cfg_attr(feature = "serde", serde(default))]
    pub routes: Vec<Route>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub healthcheck: Option<HealthCheck>,
    pub resources: Resources,
    #[cfg_attr(feature = "serde", serde(default))]
    pub env: BTreeMap<String, String>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub secrets: Vec<SecretName>,
    /// Environment variables injected from cluster secrets (`ENV_VAR -> SecretName`).
    #[cfg_attr(feature = "serde", serde(default))]
    pub secret_env: BTreeMap<String, SecretName>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub placement: BTreeMap<String, String>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub strategy: UpdateStrategy,
    /// Optional stable internal TCP port exposed via `<service>.alakir` VIP (defaults to 80).
    #[cfg_attr(feature = "serde", serde(default))]
    pub internal_port: Option<u16>,
    /// Optional one-shot pre-deploy migration job that must succeed before serving allocations
    /// for a new generation start.
    #[cfg_attr(feature = "serde", serde(default))]
    pub pre_deploy: Option<JobSpec>,
}

impl ServiceSpec {
    pub fn effective_internal_port(&self) -> u16 {
        self.internal_port.unwrap_or(80)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct JobRunId(pub u64);

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct CronName(pub String);

#[cfg(feature = "serde")]
fn default_job_retries() -> u32 {
    3
}

/// Specification for a cluster-wide one-shot job (manual run, `pre_deploy` migration, or cron).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct JobSpec {
    pub name: String,
    pub store_path: StorePath,
    pub exec: Vec<String>,
    pub resources: Resources,
    #[cfg_attr(feature = "serde", serde(default))]
    pub env: BTreeMap<String, String>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub secrets: Vec<SecretName>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub secret_env: BTreeMap<String, SecretName>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub placement: BTreeMap<String, String>,
    #[cfg_attr(feature = "serde", serde(default = "default_job_retries"))]
    pub max_retries: u32,
}

impl JobSpec {
    /// Project a `JobSpec` into a `ServiceSpec` so `Alloc`, resource accounting, and credential
    /// rendering stay completely unified.
    pub fn to_alloc_spec(&self) -> ServiceSpec {
        ServiceSpec {
            name: ServiceName(format!("job:{}", self.name)),
            store_path: self.store_path.clone(),
            exec: self.exec.clone(),
            replicas: 1,
            routes: Vec::new(),
            healthcheck: None,
            resources: self.resources,
            env: self.env.clone(),
            secrets: self.secrets.clone(),
            secret_env: self.secret_env.clone(),
            placement: self.placement.clone(),
            strategy: UpdateStrategy::Recreate,
            internal_port: None,
            pre_deploy: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum JobTrigger {
    Manual,
    Cron { name: CronName, slot_ms: u64 },
    PreDeploy { service: ServiceName, generation: u64 },
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum JobStatus {
    Pending,
    Running { alloc_id: AllocId },
    Succeeded,
    Failed(String),
}

impl JobStatus {
    pub fn is_terminal(&self) -> bool {
        matches!(self, Self::Succeeded | Self::Failed(_))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct JobRun {
    pub id: JobRunId,
    pub spec: JobSpec,
    pub trigger: JobTrigger,
    pub attempts: u32,
    pub status: JobStatus,
    pub created_at_ms: u64,
    pub finished_at_ms: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum ConcurrencyPolicy {
    #[default]
    Forbid,
    Replace,
    Allow,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct CronJob {
    pub name: CronName,
    pub schedule: String,
    pub job: JobSpec,
    #[cfg_attr(feature = "serde", serde(default))]
    pub concurrency: ConcurrencyPolicy,
    #[cfg_attr(feature = "serde", serde(default))]
    pub paused: bool,
    #[cfg_attr(feature = "serde", serde(default))]
    pub created_at_ms: u64,
    #[cfg_attr(feature = "serde", serde(default))]
    pub last_scheduled_slot_ms: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum AllocKind {
    #[default]
    Service,
    OneShot { job_run_id: JobRunId },
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ServiceRevision {
    pub generation: u64,
    pub spec: ServiceSpec,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Service {
    pub name: ServiceName,
    pub generation: u64,
    pub spec: ServiceSpec,
    pub history: Vec<ServiceRevision>,
    pub failed_attempts: u32,
}

/// Leader-owned desired lifecycle state of an immutable allocation.
/// Monotonic: `Run -> Drain -> Stop`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum AllocDesired {
    Run,
    Drain { since_ms: u64 },
    Stop,
}

impl AllocDesired {
    pub(crate) fn rank(self) -> u8 {
        match self {
            Self::Run => 0,
            Self::Drain { .. } => 1,
            Self::Stop => 2,
        }
    }
}

/// Agent-owned observed state of an allocation on its assigned node.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum AllocObserved {
    Unknown,
    Pulling,
    Starting,
    Healthy,
    /// Clean exit (code 0) for a `OneShot` allocation.
    Succeeded,
    Unhealthy(String),
    Stopped,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct SecretEntry {
    pub version: u64,
    pub ciphertext: Vec<u8>,
}

/// Versioned metadata entry in Alakir's Raft-replicated CAS-KV store (Chubby primitive).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct KvEntry {
    pub version: u64,
    pub value: Vec<u8>,
    pub updated_at_ms: u64,
}

/// Coarse-grained distributed lease with a strictly monotonic fencing token (Chubby primitive).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Lease {
    pub name: String,
    pub holder: String,
    /// Strictly increasing across all acquisitions ever (1, 2, 3, ...); never reused.
    pub fence_token: u64,
    pub expires_at_ms: u64,
    pub ttl_ms: u64,
}

impl Lease {
    pub fn is_expired(&self, now_ms: u64) -> bool {
        now_ms >= self.expires_at_ms
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Alloc {
    pub id: AllocId,
    #[cfg_attr(feature = "serde", serde(default))]
    pub kind: AllocKind,
    pub service: ServiceName,
    pub generation: u64,
    pub node_id: NodeId,
    pub port: u16,
    pub spec: ServiceSpec,
    /// Snapshot of referenced secret versions when this allocation was created.
    #[cfg_attr(feature = "serde", serde(default))]
    pub secret_versions: BTreeMap<SecretName, u64>,
    pub desired: AllocDesired,
    pub observed: AllocObserved,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct TlsCert {
    pub domain: Domain,
    pub cert_pem: Vec<u8>,
    pub key_encrypted: Vec<u8>,
    pub expires_at_ms: u64,
}

/// Periodic / on-change status report sent from a node agent to the leader.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct NodeReport {
    pub node_id: NodeId,
    pub allocs: BTreeMap<AllocId, AllocObserved>,
}
