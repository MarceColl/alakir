use std::collections::{BTreeMap, BTreeSet};

use crate::capabilities::KnownResources;
use crate::pg::{parse_pg_holder, pg_lease_name};
use crate::types::{
    Alloc, AllocDesired, AllocId, AllocKind, AllocObserved, BranchName, CasDigest, CronJob,
    CronName, Database, DbName, DoShardSpec, Domain, JobDef, JobRun, JobRunId, JobSpec, JobStatus,
    JobTrigger, KvEntry, Lease, MAX_KV_VALUE_BYTES, MAX_SECRET_BYTES, Node, NodeId, NodeRole,
    NodeStatus, PgBranch, PgComputeState, PgSpec, Resources, SecretEntry, SecretName, Service,
    ServiceName, ServiceRevision, ServiceSpec, ShardId, TlsCert, WgIp, Worker, WorkerName,
    WorkerRevision, WorkerSpec,
};

const MAX_SERVICE_HISTORY: usize = 16;
const MAX_TERMINAL_JOBS: usize = 64;

#[cfg(feature = "serde")]
fn default_one() -> u64 {
    1
}

/// Deterministic, replicated cluster state.
///
/// All updates go through `ClusterState::apply` so every Raft voter and
/// learner converges to the exact same state.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ClusterState {
    pub next_alloc_id: u64,
    #[cfg_attr(feature = "serde", serde(default = "default_one"))]
    pub next_job_id: u64,
    #[cfg_attr(feature = "serde", serde(default = "default_one"))]
    pub next_fence_token: u64,
    /// Strictly monotonic NodeId allocator so removed node IDs are never reused across rejoins.
    #[cfg_attr(feature = "serde", serde(default = "default_one"))]
    pub next_node_id: u64,
    pub next_wg_host: u32,
    pub nodes: BTreeMap<NodeId, Node>,
    pub services: BTreeMap<ServiceName, Service>,
    pub allocs: BTreeMap<AllocId, Alloc>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub jobs: BTreeMap<JobRunId, JobRun>,
    /// Registered one-shot Job definitions (separated from `jobs` runs so `alakir run <name>` needs no spec).
    #[cfg_attr(feature = "serde", serde(default))]
    pub job_defs: BTreeMap<String, JobDef>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub crons: BTreeMap<CronName, CronJob>,
    /// Versioned CAS-KV store for cluster & app coordination metadata.
    #[cfg_attr(feature = "serde", serde(default))]
    pub kv: BTreeMap<String, KvEntry>,
    /// Distributed leases with strictly monotonic fencing tokens.
    #[cfg_attr(feature = "serde", serde(default))]
    pub leases: BTreeMap<String, Lease>,
    /// Managed Postgres databases (Mini-Neon separated storage: Safekeeper + PageServer + CoW branches).
    #[cfg_attr(feature = "serde", serde(default))]
    pub databases: BTreeMap<DbName, Database>,
    /// Deployed Elm-Wasm Workers & Durable Object class definitions.
    #[cfg_attr(feature = "serde", serde(default))]
    pub workers: BTreeMap<WorkerName, Worker>,
    /// Range-sharded RF=3 Durable Object storage shard topology.
    #[cfg_attr(feature = "serde", serde(default))]
    pub do_shards: BTreeMap<ShardId, DoShardSpec>,
    pub secrets: BTreeMap<SecretName, SecretEntry>,
    pub certs: BTreeMap<Domain, TlsCert>,
    /// Active ACME HTTP-01 challenge tokens (`token -> key_authorization`), replicated so
    /// any edge node can answer `/.well-known/acme-challenge/<token>` from local memory.
    #[cfg_attr(feature = "serde", serde(default))]
    pub acme_challenges: BTreeMap<String, String>,
}

/// Linearizable outcome returned by `ClusterState::apply_mut` at the exact log index where a
/// command is applied (used by Raft leaders to return exact CAS / Lease results to callers).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommandOutcome {
    Ok,
    Conflict,
    Kv(KvEntry),
    Lease(Lease),
    JobRun(JobRunId),
}

impl CommandOutcome {
    pub fn is_ok(&self) -> bool {
        !matches!(self, Self::Conflict)
    }
}

/// Append-only state machine commands replicated via Raft.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Command {
    AddNode {
        id: NodeId,
        role: NodeRole,
        wg_pubkey: String,
        control_addr: String,
        labels: BTreeMap<String, String>,
        capacity: Resources,
    },
    RemoveNode {
        id: NodeId,
    },
    SetNodeStatus {
        id: NodeId,
        status: NodeStatus,
    },
    UpdateNodeCapacity {
        id: NodeId,
        capacity: Resources,
        labels: BTreeMap<String, String>,
    },
    DeployService {
        spec: ServiceSpec,
    },
    RollbackService {
        name: ServiceName,
        target_generation: Option<u64>,
    },
    DeleteService {
        name: ServiceName,
    },
    CreateAlloc {
        id: AllocId,
        service: ServiceName,
        generation: u64,
        node_id: NodeId,
        port: u16,
        spec: ServiceSpec,
    },
    SetAllocDesired {
        id: AllocId,
        desired: AllocDesired,
    },
    ReportAlloc {
        id: AllocId,
        observed: AllocObserved,
    },
    PruneAlloc {
        id: AllocId,
    },
    SetSecret {
        name: SecretName,
        encrypted_blob: Vec<u8>,
    },
    DeleteSecret {
        name: SecretName,
    },
    SetCert {
        cert: TlsCert,
    },
    SetAcmeChallenge {
        token: String,
        key_auth: String,
    },
    ClearAcmeChallenge {
        token: String,
    },
    RunJob {
        spec: JobSpec,
        trigger: JobTrigger,
        now_ms: u64,
    },
    /// Register or update a reusable one-shot Job definition (Definition vs Run separation).
    UpsertJobDef {
        spec: JobSpec,
        now_ms: u64,
    },
    /// Delete a registered Job definition by name.
    DeleteJobDef {
        name: String,
    },
    /// Trigger a registered Job definition by name with optional env overrides.
    RunJobByName {
        name: String,
        #[cfg_attr(feature = "serde", serde(default))]
        env_override: BTreeMap<String, String>,
        now_ms: u64,
    },
    CreateJobAlloc {
        id: AllocId,
        job_run_id: JobRunId,
        node_id: NodeId,
    },
    RequeueJob {
        id: JobRunId,
    },
    FinishJob {
        id: JobRunId,
        succeeded: bool,
        reason: Option<String>,
        now_ms: u64,
    },
    UpsertCron {
        cron: CronJob,
    },
    DeleteCron {
        name: CronName,
    },
    /// Atomic Compare-And-Swap on the Raft KV store:
    /// - `expected_version: None` -> unconditional upsert (increments version)
    /// - `expected_version: Some(0)` -> create only if key does not exist
    /// - `expected_version: Some(v)` -> update only if current `version == v`
    KvCas {
        key: String,
        expected_version: Option<u64>,
        value: Vec<u8>,
        now_ms: u64,
    },
    KvDelete {
        key: String,
        expected_version: Option<u64>,
    },
    /// Acquire a lease if absent or expired (`now_ms >= expires_at_ms`), allocating a fresh
    /// strictly monotonic `fence_token`.
    AcquireLease {
        name: String,
        holder: String,
        ttl_ms: u64,
        now_ms: u64,
    },
    /// Renew an active lease only if `holder` and `fence_token` match and lease has not expired.
    RenewLease {
        name: String,
        holder: String,
        fence_token: u64,
        ttl_ms: u64,
        now_ms: u64,
    },
    /// Voluntarily release a lease only if `holder` and `fence_token` match.
    ReleaseLease {
        name: String,
        holder: String,
        fence_token: u64,
    },
    /// Provision a Managed Postgres (Mini-Neon) database (credentials stored as encrypted secrets).
    CreateDatabase {
        spec: PgSpec,
        url_secret: SecretName,
        password_secret: SecretName,
        now_ms: u64,
    },
    /// Delete a Managed Postgres database and clear its branch leases.
    DeleteDatabase {
        name: DbName,
    },
    /// Reconciler-assigned member nodes for a Managed Postgres database.
    SetDbMembers {
        name: DbName,
        members: Vec<NodeId>,
    },
    /// O(1) Copy-on-Write branch creation for a Managed Postgres database.
    CreateDbBranch {
        db: DbName,
        branch: BranchName,
        parent: BranchName,
        fork_lsn: Option<u64>,
        now_ms: u64,
    },
    /// Delete a leaf branch of a Managed Postgres database (rejects deleting `"main"` or a branch with children).
    DeleteDbBranch {
        db: DbName,
        branch: BranchName,
    },
    /// Update compute lifecycle state for a branch (Scale-to-Zero suspend / wake-on-connect).
    SetDbComputeState {
        db: DbName,
        branch: BranchName,
        state: PgComputeState,
        now_ms: u64,
    },
    /// Report latest committed LSN, S3 disk-consistent LSN, and active compute for a branch.
    ReportDbBranchStorage {
        db: DbName,
        branch: BranchName,
        committed_lsn: u64,
        disk_consistent_lsn: u64,
        fence_token: u64,
        active_compute: Option<NodeId>,
        now_ms: u64,
    },
    /// Deploy or update an Elm-Wasm Worker (and its Durable Object classes).
    DeployWorker {
        spec: WorkerSpec,
        now_ms: u64,
    },
    /// Roll back a Worker to an earlier generation in its revision history.
    RollbackWorker {
        name: WorkerName,
        target_generation: Option<u64>,
    },
    /// Delete a deployed Worker definition.
    DeleteWorker {
        name: WorkerName,
    },
    /// Upsert a Durable Object storage shard's range and RF=3 member placement.
    SetDoShard {
        shard: DoShardSpec,
    },
}

impl Command {
    /// Returns `true` for ephemeral Chubby lease operations whose expiry updates do not require
    /// triggering periodic Core Raft S3 backups when durable cluster state is otherwise idle.
    pub fn is_ephemeral_lease_op(&self) -> bool {
        matches!(
            self,
            Self::AcquireLease { .. } | Self::RenewLease { .. } | Self::ReleaseLease { .. }
        )
    }
}

impl Default for ClusterState {
    fn default() -> Self {
        Self::new()
    }
}

impl ClusterState {
    pub fn new() -> Self {
        Self {
            next_alloc_id: 1,
            next_job_id: 1,
            next_fence_token: 1,
            next_node_id: 2,
            next_wg_host: 1,
            nodes: BTreeMap::new(),
            services: BTreeMap::new(),
            allocs: BTreeMap::new(),
            jobs: BTreeMap::new(),
            job_defs: BTreeMap::new(),
            crons: BTreeMap::new(),
            kv: BTreeMap::new(),
            leases: BTreeMap::new(),
            databases: BTreeMap::new(),
            workers: BTreeMap::new(),
            do_shards: BTreeMap::new(),
            secrets: BTreeMap::new(),
            certs: BTreeMap::new(),
            acme_challenges: BTreeMap::new(),
        }
    }

    pub fn node_is_down(&self, node_id: NodeId) -> bool {
        self.nodes
            .get(&node_id)
            .is_none_or(|n| n.status == NodeStatus::Down)
    }

    pub fn can_prune(&self, alloc: &Alloc) -> bool {
        alloc.desired == AllocDesired::Stop
            && (alloc.observed == AllocObserved::Stopped || self.node_is_down(alloc.node_id))
    }

    /// Return all S3 CAS digests currently referenced by `ClusterState` (active workers + revision histories).
    pub fn cas_roots(&self) -> BTreeSet<CasDigest> {
        let mut roots = BTreeSet::new();
        for w in self.workers.values() {
            if w.spec.wasm_digest.is_valid() {
                roots.insert(w.spec.wasm_digest.clone());
            }
            if let Some(a) = &w.spec.assets_digest
                && a.is_valid()
            {
                roots.insert(a.clone());
            }
            for rev in &w.history {
                if rev.spec.wasm_digest.is_valid() {
                    roots.insert(rev.spec.wasm_digest.clone());
                }
                if let Some(a) = &rev.spec.assets_digest
                    && a.is_valid()
                {
                    roots.insert(a.clone());
                }
            }
        }
        roots
    }

    /// Pure state transition: returns a new `ClusterState` with `cmd` applied.
    pub fn apply(&self, cmd: &Command) -> Self {
        let mut next = self.clone();
        let _ = next.apply_mut(cmd);
        next
    }

    /// Apply `cmd` in place, returning its exact linearizable `CommandOutcome`.
    pub fn apply_mut(&mut self, cmd: &Command) -> CommandOutcome {
        match cmd {
            Command::AddNode {
                id,
                role,
                wg_pubkey,
                control_addr,
                labels,
                capacity,
            } => {
                if self.nodes.contains_key(id) {
                    return CommandOutcome::Conflict;
                }
                let wg_ip = alloc_wg_ip(self.next_wg_host);
                self.next_wg_host = self.next_wg_host.saturating_add(1);
                self.next_node_id = self.next_node_id.max(id.0.saturating_add(1));
                self.nodes.insert(
                    *id,
                    Node {
                        id: *id,
                        role: *role,
                        wg_pubkey: wg_pubkey.clone(),
                        wg_ip,
                        control_addr: control_addr.clone(),
                        labels: labels.clone(),
                        capacity: *capacity,
                        status: NodeStatus::Ready,
                    },
                );
            }
            Command::RemoveNode { id } => {
                self.nodes.remove(id);
            }
            Command::SetNodeStatus { id, status } => {
                if let Some(node) = self.nodes.get_mut(id) {
                    node.status = *status;
                }
            }
            Command::UpdateNodeCapacity {
                id,
                capacity,
                labels,
            } => {
                if let Some(node) = self.nodes.get_mut(id) {
                    node.capacity = *capacity;
                    node.labels = labels.clone();
                }
            }
            Command::DeployService { spec } => {
                if let Some(caps) = &spec.capabilities {
                    let known = KnownResources::from_state(self);
                    // Enforce secrets, databases, and binding consistency fail-closed in Raft.
                    if caps.secrets.iter().any(|s| !known.secrets.contains(s))
                        || caps.databases.iter().any(|d| !known.databases.contains(d))
                        || spec
                            .secrets
                            .iter()
                            .chain(spec.secret_env.values())
                            .any(|s| !caps.allows_secret(s))
                        || spec.databases.iter().any(|d| !caps.allows_database(d))
                    {
                        return CommandOutcome::Conflict;
                    }
                }
                let name = spec.name.clone();
                match self.services.get_mut(&name) {
                    Some(svc) => {
                        let prev = ServiceRevision {
                            generation: svc.generation,
                            spec: svc.spec.clone(),
                        };
                        svc.history.push(prev);
                        if svc.history.len() > MAX_SERVICE_HISTORY {
                            let excess = svc.history.len() - MAX_SERVICE_HISTORY;
                            svc.history.drain(0..excess);
                        }
                        svc.generation += 1;
                        svc.spec = spec.clone();
                        svc.failed_attempts = 0;
                    }
                    None => {
                        self.services.insert(
                            name.clone(),
                            Service {
                                name,
                                generation: 1,
                                spec: spec.clone(),
                                history: Vec::new(),
                                failed_attempts: 0,
                            },
                        );
                    }
                }
            }
            Command::RollbackService {
                name,
                target_generation,
            } => {
                let target_spec = self
                    .services
                    .get(name)
                    .and_then(|svc| match target_generation {
                        Some(target_gen) => svc
                            .history
                            .iter()
                            .rev()
                            .find(|r| r.generation == *target_gen)
                            .map(|r| r.spec.clone()),
                        None => svc.history.last().map(|r| r.spec.clone()),
                    });
                if let Some(spec) = target_spec {
                    self.apply_mut(&Command::DeployService { spec });
                }
            }
            Command::DeleteService { name } => {
                self.services.remove(name);
            }
            Command::CreateAlloc {
                id,
                service,
                generation,
                node_id,
                port,
                spec,
            } => {
                if self.allocs.contains_key(id) {
                    return CommandOutcome::Conflict;
                }
                let Some(node) = self.nodes.get(node_id) else {
                    return CommandOutcome::Conflict;
                };
                if node.status != NodeStatus::Ready {
                    return CommandOutcome::Conflict;
                }
                if !self.free_resources(*node_id).fits(spec.resources) {
                    return CommandOutcome::Conflict;
                }
                if self.used_ports(*node_id).contains(port) {
                    return CommandOutcome::Conflict;
                }
                if id.0 >= self.next_alloc_id {
                    self.next_alloc_id = id.0.saturating_add(1);
                }
                let secret_versions = self.secret_versions_for(spec);
                self.allocs.insert(
                    *id,
                    Alloc {
                        id: *id,
                        kind: AllocKind::Service,
                        service: service.clone(),
                        generation: *generation,
                        node_id: *node_id,
                        port: *port,
                        spec: spec.clone(),
                        secret_versions,
                        desired: AllocDesired::Run,
                        observed: AllocObserved::Unknown,
                    },
                );
            }
            Command::SetAllocDesired { id, desired } => {
                if let Some(alloc) = self.allocs.get_mut(id) {
                    // Desired state is strictly monotonic: Run -> Drain -> Stop.
                    if desired.rank() > alloc.desired.rank() {
                        alloc.desired = *desired;
                    }
                }
            }
            Command::ReportAlloc { id, observed } => {
                let Some(alloc) = self.allocs.get_mut(id) else {
                    return CommandOutcome::Conflict;
                };
                let was_unhealthy = matches!(alloc.observed, AllocObserved::Unhealthy(_));
                let service_name = alloc.service.clone();
                let alloc_gen = alloc.generation;
                alloc.observed = observed.clone();

                if let Some(svc) = self.services.get_mut(&service_name)
                    && svc.generation == alloc_gen
                {
                    match observed {
                        AllocObserved::Healthy => svc.failed_attempts = 0,
                        AllocObserved::Unhealthy(_) if !was_unhealthy => {
                            svc.failed_attempts = svc.failed_attempts.saturating_add(1);
                        }
                        _ => {}
                    }
                }
            }
            Command::PruneAlloc { id } => {
                if self.allocs.get(id).is_some_and(|a| self.can_prune(a)) {
                    self.allocs.remove(id);
                }
            }
            Command::SetSecret {
                name,
                encrypted_blob,
            } => {
                if encrypted_blob.len() > MAX_SECRET_BYTES {
                    return CommandOutcome::Conflict;
                }
                let next_ver = self
                    .secrets
                    .get(name)
                    .map_or(1, |e| e.version.saturating_add(1));
                self.secrets.insert(
                    name.clone(),
                    SecretEntry {
                        version: next_ver,
                        ciphertext: encrypted_blob.clone(),
                    },
                );
            }
            Command::DeleteSecret { name } => {
                self.secrets.remove(name);
            }
            Command::SetCert { cert } => {
                self.certs.insert(cert.domain.clone(), cert.clone());
            }
            Command::SetAcmeChallenge { token, key_auth } => {
                self.acme_challenges.insert(token.clone(), key_auth.clone());
            }
            Command::ClearAcmeChallenge { token } => {
                self.acme_challenges.remove(token);
            }
            Command::RunJob {
                spec,
                trigger,
                now_ms,
            } => {
                match trigger {
                    JobTrigger::PreDeploy {
                        service,
                        generation,
                    } => {
                        let exists = self.jobs.values().any(|j| {
                            matches!(
                                &j.trigger,
                                JobTrigger::PreDeploy { service: s, generation: g }
                                    if s == service && g == generation
                            )
                        });
                        if exists {
                            return CommandOutcome::Conflict;
                        }
                    }
                    JobTrigger::Cron { name, slot_ms } => {
                        let Some(cron) = self.crons.get_mut(name) else {
                            return CommandOutcome::Conflict;
                        };
                        if cron
                            .last_scheduled_slot_ms
                            .is_some_and(|prev| *slot_ms <= prev)
                        {
                            return CommandOutcome::Conflict;
                        }
                        cron.last_scheduled_slot_ms = Some(*slot_ms);
                    }
                    JobTrigger::Manual => {}
                }
                let id = JobRunId(self.next_job_id);
                self.next_job_id = self.next_job_id.saturating_add(1);
                self.jobs.insert(
                    id,
                    JobRun {
                        id,
                        spec: spec.clone(),
                        trigger: trigger.clone(),
                        attempts: 0,
                        status: JobStatus::Pending,
                        created_at_ms: *now_ms,
                        finished_at_ms: None,
                    },
                );
                return CommandOutcome::JobRun(id);
            }
            Command::UpsertJobDef { spec, now_ms } => {
                if spec.name.is_empty() || spec.exec.is_empty() {
                    return CommandOutcome::Conflict;
                }
                if let Some(caps) = &spec.capabilities {
                    let known = KnownResources::from_state(self);
                    if caps.secrets.iter().any(|s| !known.secrets.contains(s))
                        || caps.databases.iter().any(|d| !known.databases.contains(d))
                        || spec
                            .secrets
                            .iter()
                            .chain(spec.secret_env.values())
                            .any(|s| !caps.allows_secret(s))
                        || spec.databases.iter().any(|d| !caps.allows_database(d))
                    {
                        return CommandOutcome::Conflict;
                    }
                }
                match self.job_defs.get_mut(&spec.name) {
                    Some(existing) => {
                        if existing.spec == *spec {
                            return CommandOutcome::Ok;
                        }
                        existing.generation = existing.generation.saturating_add(1);
                        existing.spec = spec.clone();
                    }
                    None => {
                        self.job_defs.insert(
                            spec.name.clone(),
                            JobDef {
                                name: spec.name.clone(),
                                generation: 1,
                                spec: spec.clone(),
                                created_at_ms: *now_ms,
                            },
                        );
                    }
                }
            }
            Command::DeleteJobDef { name } => {
                if self.job_defs.remove(name).is_none() {
                    return CommandOutcome::Conflict;
                }
            }
            Command::RunJobByName {
                name,
                env_override,
                now_ms,
            } => {
                let Some(def) = self.job_defs.get(name) else {
                    return CommandOutcome::Conflict;
                };
                let mut spec = def.spec.clone();
                for (k, v) in env_override {
                    spec.env.insert(k.clone(), v.clone());
                }
                let id = JobRunId(self.next_job_id);
                self.next_job_id = self.next_job_id.saturating_add(1);
                self.jobs.insert(
                    id,
                    JobRun {
                        id,
                        spec,
                        trigger: JobTrigger::Manual,
                        attempts: 0,
                        status: JobStatus::Pending,
                        created_at_ms: *now_ms,
                        finished_at_ms: None,
                    },
                );
                return CommandOutcome::JobRun(id);
            }
            Command::CreateJobAlloc {
                id,
                job_run_id,
                node_id,
            } => {
                if self.allocs.contains_key(id) {
                    return CommandOutcome::Conflict;
                }
                let Some(job) = self.jobs.get(job_run_id) else {
                    return CommandOutcome::Conflict;
                };
                if job.status != JobStatus::Pending {
                    return CommandOutcome::Conflict;
                }
                let Some(node) = self.nodes.get(node_id) else {
                    return CommandOutcome::Conflict;
                };
                if node.status != NodeStatus::Ready {
                    return CommandOutcome::Conflict;
                }
                if !self.free_resources(*node_id).fits(job.spec.resources) {
                    return CommandOutcome::Conflict;
                }
                if id.0 >= self.next_alloc_id {
                    self.next_alloc_id = id.0.saturating_add(1);
                }
                let alloc_spec = job.spec.to_alloc_spec();
                let secret_versions = self.secret_versions_for(&alloc_spec);
                let job_mut = self.jobs.get_mut(job_run_id).unwrap();
                job_mut.attempts = job_mut.attempts.saturating_add(1);
                job_mut.status = JobStatus::Running { alloc_id: *id };
                self.allocs.insert(
                    *id,
                    Alloc {
                        id: *id,
                        kind: AllocKind::OneShot {
                            job_run_id: *job_run_id,
                        },
                        service: alloc_spec.name.clone(),
                        generation: job_run_id.0,
                        node_id: *node_id,
                        port: 0,
                        spec: alloc_spec,
                        secret_versions,
                        desired: AllocDesired::Run,
                        observed: AllocObserved::Unknown,
                    },
                );
            }
            Command::RequeueJob { id } => {
                if let Some(job) = self.jobs.get_mut(id)
                    && matches!(job.status, JobStatus::Running { .. })
                {
                    job.status = JobStatus::Pending;
                }
            }
            Command::FinishJob {
                id,
                succeeded,
                reason,
                now_ms,
            } => {
                if let Some(job) = self.jobs.get_mut(id)
                    && !job.status.is_terminal()
                {
                    job.status = if *succeeded {
                        JobStatus::Succeeded
                    } else {
                        JobStatus::Failed(
                            reason.clone().unwrap_or_else(|| "job failed".to_string()),
                        )
                    };
                    job.finished_at_ms = Some(*now_ms);
                }
                self.prune_old_terminal_jobs();
            }
            Command::UpsertCron { cron } => {
                let mut next = cron.clone();
                // Preserve last_scheduled_slot_ms across schedule/spec updates so slots aren't re-fired.
                if let Some(prev) = self.crons.get(&cron.name)
                    && next.last_scheduled_slot_ms.is_none()
                {
                    next.last_scheduled_slot_ms = prev.last_scheduled_slot_ms;
                }
                self.crons.insert(next.name.clone(), next);
            }
            Command::DeleteCron { name } => {
                self.crons.remove(name);
            }
            Command::KvCas {
                key,
                expected_version,
                value,
                now_ms,
            } => {
                if value.len() > MAX_KV_VALUE_BYTES {
                    return CommandOutcome::Conflict;
                }
                let cur_ver = self.kv.get(key).map_or(0, |e| e.version);
                if let Some(exp) = expected_version
                    && cur_ver != *exp
                {
                    return CommandOutcome::Conflict;
                }
                let entry = KvEntry {
                    version: cur_ver.saturating_add(1),
                    value: value.clone(),
                    updated_at_ms: *now_ms,
                };
                self.kv.insert(key.clone(), entry.clone());
                return CommandOutcome::Kv(entry);
            }
            Command::KvDelete {
                key,
                expected_version,
            } => {
                let Some(cur) = self.kv.get(key) else {
                    return if expected_version.is_none() {
                        CommandOutcome::Ok
                    } else {
                        CommandOutcome::Conflict
                    };
                };
                if let Some(exp) = expected_version
                    && cur.version != *exp
                {
                    return CommandOutcome::Conflict;
                }
                self.kv.remove(key);
            }
            Command::AcquireLease {
                name,
                holder,
                ttl_ms,
                now_ms,
            } => {
                if *ttl_ms == 0 || name.is_empty() || holder.is_empty() {
                    return CommandOutcome::Conflict;
                }
                if let Some(existing) = self.leases.get(name)
                    && !existing.is_expired(*now_ms)
                {
                    return CommandOutcome::Conflict;
                }
                let fence_token = self.next_fence_token;
                self.next_fence_token = self.next_fence_token.saturating_add(1);
                let lease = Lease {
                    name: name.clone(),
                    holder: holder.clone(),
                    fence_token,
                    expires_at_ms: now_ms.saturating_add(*ttl_ms),
                    ttl_ms: *ttl_ms,
                };
                self.leases.insert(name.clone(), lease.clone());
                // Stamp Mini-Neon branch fence_token (`pg/<db>/<branch>/primary`) so branch
                // fence tokens stay strictly monotonic even across suspend/release cycles.
                if let Some(rest) = name.strip_prefix("pg/")
                    && let Some(mid) = rest.strip_suffix("/primary")
                    && let Some((db_s, br_s)) = mid.split_once('/')
                    && let Some(db) = self.databases.get_mut(&DbName(db_s.to_string()))
                    && let Some(br) = db.branches.get_mut(&BranchName(br_s.to_string()))
                {
                    br.last_fence_token = br.last_fence_token.max(fence_token);
                    br.active_compute = parse_pg_holder(holder);
                }
                return CommandOutcome::Lease(lease);
            }
            Command::RenewLease {
                name,
                holder,
                fence_token,
                ttl_ms,
                now_ms,
            } => {
                if *ttl_ms == 0 {
                    return CommandOutcome::Conflict;
                }
                let Some(existing) = self.leases.get_mut(name) else {
                    return CommandOutcome::Conflict;
                };
                if existing.holder != *holder
                    || existing.fence_token != *fence_token
                    || existing.is_expired(*now_ms)
                {
                    return CommandOutcome::Conflict;
                }
                existing.expires_at_ms = now_ms.saturating_add(*ttl_ms);
                existing.ttl_ms = *ttl_ms;
                return CommandOutcome::Lease(existing.clone());
            }
            Command::ReleaseLease {
                name,
                holder,
                fence_token,
            } => {
                let matches = self
                    .leases
                    .get(name)
                    .is_some_and(|l| l.holder == *holder && l.fence_token == *fence_token);
                if !matches {
                    return CommandOutcome::Conflict;
                }
                self.leases.remove(name);
            }
            Command::CreateDatabase {
                spec,
                url_secret,
                password_secret,
                now_ms,
            } => {
                if !spec.name.is_valid() || self.databases.contains_key(&spec.name) {
                    return CommandOutcome::Conflict;
                }
                let mut spec = spec.clone();
                spec.replicas = spec.replicas.max(1);
                if spec.pg_port == 0 {
                    let used: BTreeSet<u16> =
                        self.databases.values().map(|d| d.spec.pg_port).collect();
                    spec.pg_port = (5432..=5932).find(|p| !used.contains(p)).unwrap_or(5432);
                }
                let mut branches = BTreeMap::new();
                let main = BranchName::main();
                branches.insert(
                    main.clone(),
                    PgBranch {
                        name: main,
                        parent: None,
                        fork_lsn: 0,
                        compute_state: PgComputeState::Active,
                        committed_lsn: 0,
                        disk_consistent_lsn: 0,
                        last_fence_token: 0,
                        active_compute: None,
                        last_activity_ms: *now_ms,
                        created_at_ms: *now_ms,
                    },
                );
                self.databases.insert(
                    spec.name.clone(),
                    Database {
                        spec,
                        members: Vec::new(),
                        url_secret: url_secret.clone(),
                        password_secret: password_secret.clone(),
                        branches,
                        created_at_ms: *now_ms,
                    },
                );
            }
            Command::DeleteDatabase { name } => {
                if let Some(removed) = self.databases.remove(name) {
                    for br in removed.branches.keys() {
                        self.leases
                            .remove(&format!("pg/{}/{}/primary", name.0, br.0));
                    }
                }
                self.leases.remove(&pg_lease_name(name));
            }
            Command::SetDbMembers { name, members } => {
                if let Some(db) = self.databases.get_mut(name) {
                    db.members = members.clone();
                }
            }
            Command::CreateDbBranch {
                db,
                branch,
                parent,
                fork_lsn,
                now_ms,
            } => {
                let valid_name = !branch.0.is_empty()
                    && branch.0.len() <= 63
                    && branch.0.bytes().all(|b| {
                        b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_'
                    });
                let Some(database) = self.databases.get_mut(db) else {
                    return CommandOutcome::Conflict;
                };
                if !valid_name || database.branches.contains_key(branch) {
                    return CommandOutcome::Conflict;
                }
                let Some(parent_br) = database.branches.get(parent) else {
                    return CommandOutcome::Conflict;
                };
                let chosen_lsn = fork_lsn.unwrap_or(parent_br.committed_lsn);
                let new_parent_lsn = parent_br.committed_lsn.max(chosen_lsn);
                if let Some(p) = database.branches.get_mut(parent) {
                    p.committed_lsn = new_parent_lsn;
                }
                database.branches.insert(
                    branch.clone(),
                    PgBranch {
                        name: branch.clone(),
                        parent: Some(parent.clone()),
                        fork_lsn: chosen_lsn,
                        compute_state: PgComputeState::Active,
                        committed_lsn: chosen_lsn,
                        disk_consistent_lsn: chosen_lsn,
                        last_fence_token: 0,
                        active_compute: None,
                        last_activity_ms: *now_ms,
                        created_at_ms: *now_ms,
                    },
                );
            }
            Command::DeleteDbBranch { db, branch } => {
                let Some(database) = self.databases.get_mut(db) else {
                    return CommandOutcome::Conflict;
                };
                if branch.0 == "main" || !database.branches.contains_key(branch) {
                    return CommandOutcome::Conflict;
                }
                let has_children = database
                    .branches
                    .values()
                    .any(|b| b.parent.as_ref() == Some(branch));
                if has_children {
                    return CommandOutcome::Conflict;
                }
                database.branches.remove(branch);
                self.leases
                    .remove(&format!("pg/{}/{}/primary", db.0, branch.0));
            }
            Command::SetDbComputeState {
                db,
                branch,
                state,
                now_ms,
            } => {
                let Some(database) = self.databases.get_mut(db) else {
                    return CommandOutcome::Conflict;
                };
                let Some(br) = database.branches.get_mut(branch) else {
                    return CommandOutcome::Conflict;
                };
                br.compute_state = *state;
                if *state == PgComputeState::Suspended {
                    br.active_compute = None;
                }
                if matches!(*state, PgComputeState::Waking | PgComputeState::Active) {
                    br.last_activity_ms = br.last_activity_ms.max(*now_ms);
                }
            }
            Command::ReportDbBranchStorage {
                db,
                branch,
                committed_lsn,
                disk_consistent_lsn,
                fence_token,
                active_compute,
                now_ms,
            } => {
                if let Some(database) = self.databases.get_mut(db)
                    && let Some(br) = database.branches.get_mut(branch)
                {
                    br.committed_lsn = br.committed_lsn.max(*committed_lsn);
                    br.disk_consistent_lsn = br.disk_consistent_lsn.max(*disk_consistent_lsn);
                    br.last_fence_token = br.last_fence_token.max(*fence_token);
                    if active_compute.is_some() {
                        br.active_compute = *active_compute;
                    }
                    br.last_activity_ms = br.last_activity_ms.max(*now_ms);
                }
            }
            Command::DeployWorker { spec, now_ms } => {
                if !spec.name.is_valid()
                    || !spec.wasm_digest.is_valid()
                    || spec.assets_digest.as_ref().is_some_and(|d| !d.is_valid())
                {
                    return CommandOutcome::Conflict;
                }
                if spec
                    .required_secrets
                    .iter()
                    .chain(spec.secret_env.values())
                    .any(|s| !self.secrets.contains_key(s))
                {
                    return CommandOutcome::Conflict;
                }
                if let Some(caps) = &spec.capabilities {
                    let known = KnownResources::from_state(self);
                    if caps.secrets.iter().any(|s| !known.secrets.contains(s))
                        || caps.databases.iter().any(|d| !known.databases.contains(d))
                        || spec
                            .required_secrets
                            .iter()
                            .chain(spec.secret_env.values())
                            .any(|s| !caps.allows_secret(s))
                        || spec.databases.iter().any(|d| !caps.allows_database(d))
                    {
                        return CommandOutcome::Conflict;
                    }
                }
                match self.workers.get_mut(&spec.name) {
                    Some(existing) => {
                        if existing.spec == *spec {
                            return CommandOutcome::Ok;
                        }
                        existing.history.push(WorkerRevision {
                            generation: existing.generation,
                            spec: existing.spec.clone(),
                        });
                        if existing.history.len() > MAX_SERVICE_HISTORY {
                            let excess = existing.history.len() - MAX_SERVICE_HISTORY;
                            existing.history.drain(0..excess);
                        }
                        existing.generation = existing.generation.saturating_add(1);
                        existing.spec = spec.clone();
                    }
                    None => {
                        self.workers.insert(
                            spec.name.clone(),
                            Worker {
                                name: spec.name.clone(),
                                generation: 1,
                                spec: spec.clone(),
                                history: Vec::new(),
                                created_at_ms: *now_ms,
                            },
                        );
                    }
                }
            }
            Command::RollbackWorker {
                name,
                target_generation,
            } => {
                if let Some(worker) = self.workers.get_mut(name) {
                    let target = match target_generation {
                        Some(target_gen) => worker
                            .history
                            .iter()
                            .find(|r| r.generation == *target_gen)
                            .cloned(),
                        None => worker.history.last().cloned(),
                    };
                    if let Some(rev) = target {
                        worker.history.push(WorkerRevision {
                            generation: worker.generation,
                            spec: worker.spec.clone(),
                        });
                        if worker.history.len() > MAX_SERVICE_HISTORY {
                            let excess = worker.history.len() - MAX_SERVICE_HISTORY;
                            worker.history.drain(0..excess);
                        }
                        worker.generation = worker.generation.saturating_add(1);
                        worker.spec = rev.spec;
                    } else {
                        return CommandOutcome::Conflict;
                    }
                } else {
                    return CommandOutcome::Conflict;
                }
            }
            Command::DeleteWorker { name } => {
                self.workers.remove(name);
            }
            Command::SetDoShard { shard } => {
                if shard.start_hash > shard.end_hash {
                    return CommandOutcome::Conflict;
                }
                self.do_shards.insert(shard.id, shard.clone());
            }
        }
        CommandOutcome::Ok
    }

    fn prune_old_terminal_jobs(&mut self) {
        let mut terminal_ids: Vec<JobRunId> = self
            .jobs
            .values()
            .filter(|j| {
                if !j.status.is_terminal() {
                    return false;
                }
                // Keep the current generation's PreDeploy result so reconcile_service doesn't re-run it!
                if let JobTrigger::PreDeploy {
                    service,
                    generation,
                } = &j.trigger
                    && self
                        .services
                        .get(service)
                        .is_some_and(|s| s.generation == *generation)
                {
                    return false;
                }
                true
            })
            .map(|j| j.id)
            .collect();
        if terminal_ids.len() > MAX_TERMINAL_JOBS {
            let excess = terminal_ids.len() - MAX_TERMINAL_JOBS;
            for id in terminal_ids.drain(0..excess) {
                self.jobs.remove(&id);
            }
        }
    }

    /// Pure function: current version map for every secret referenced by `spec`
    /// (file credentials, `secret_env`, and auto-bound `databases`). Missing secrets report version `0`.
    pub fn secret_versions_for(&self, spec: &ServiceSpec) -> BTreeMap<SecretName, u64> {
        let mut versions = BTreeMap::new();
        let eff_env = spec.effective_secret_env();
        for name in spec.secrets.iter().chain(eff_env.values()) {
            let ver = self.secrets.get(name).map_or(0, |e| e.version);
            versions.insert(name.clone(), ver);
        }
        versions
    }

    /// Pure function: total resources reserved by all live (unpruned) allocations on `node_id`.
    pub fn used_resources(&self, node_id: NodeId) -> Resources {
        self.allocs
            .values()
            .filter(|a| a.node_id == node_id)
            .fold(Resources::ZERO, |acc, a| {
                acc.saturating_add(a.spec.resources)
            })
    }

    /// Pure function: available resources on `node_id`.
    pub fn free_resources(&self, node_id: NodeId) -> Resources {
        let Some(node) = self.nodes.get(&node_id) else {
            return Resources::ZERO;
        };
        node.capacity.saturating_sub(self.used_resources(node_id))
    }

    /// Pure function: ports currently reserved on `node_id` (ignores `port == 0` one-shots).
    pub fn used_ports(&self, node_id: NodeId) -> BTreeSet<u16> {
        self.allocs
            .values()
            .filter(|a| a.node_id == node_id && a.port != 0)
            .map(|a| a.port)
            .collect()
    }
}

fn alloc_wg_ip(host_num: u32) -> WgIp {
    // 10.100.<hi>.<lo>, avoiding .0 and .255 on the last octet.
    let n = host_num.max(1);
    let hi = ((n - 1) / 254) as u8;
    let lo = (((n - 1) % 254) + 1) as u8;
    WgIp([10, 100, hi, lo])
}
