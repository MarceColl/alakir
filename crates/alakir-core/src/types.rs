use std::collections::BTreeMap;
use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NodeId(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AllocId(pub u64);

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ServiceName(pub String);

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SecretName(pub String);

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Domain(pub String);

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StorePath(pub String);

/// IPv4 address on the cluster WireGuard mesh (e.g. 10.100.x.y).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WgIp(pub [u8; 4]);

impl fmt::Display for WgIp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let [a, b, c, d] = self.0;
        write!(f, "{a}.{b}.{c}.{d}")
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum NodeRole {
    Voter,
    Worker,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum NodeStatus {
    Ready,
    Draining,
    Down,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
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
pub enum UpdateStrategy {
    #[default]
    Rolling,
    Recreate,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Route {
    pub host: Domain,
    pub path_prefix: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HealthCheck {
    HttpGet { path: String },
    Tcp,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServiceSpec {
    pub name: ServiceName,
    pub store_path: StorePath,
    pub exec: Vec<String>,
    pub replicas: u32,
    pub routes: Vec<Route>,
    pub healthcheck: Option<HealthCheck>,
    pub resources: Resources,
    pub env: BTreeMap<String, String>,
    pub secrets: Vec<SecretName>,
    pub placement: BTreeMap<String, String>,
    pub strategy: UpdateStrategy,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServiceRevision {
    pub generation: u64,
    pub spec: ServiceSpec,
}

#[derive(Debug, Clone, PartialEq, Eq)]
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
pub enum AllocObserved {
    Unknown,
    Pulling,
    Starting,
    Healthy,
    Unhealthy(String),
    Stopped,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Alloc {
    pub id: AllocId,
    pub service: ServiceName,
    pub generation: u64,
    pub node_id: NodeId,
    pub port: u16,
    pub spec: ServiceSpec,
    pub desired: AllocDesired,
    pub observed: AllocObserved,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsCert {
    pub domain: Domain,
    pub cert_pem: Vec<u8>,
    pub key_encrypted: Vec<u8>,
    pub expires_at_ms: u64,
}

/// Periodic / on-change status report sent from a node agent to the leader.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeReport {
    pub node_id: NodeId,
    pub allocs: BTreeMap<AllocId, AllocObserved>,
}
