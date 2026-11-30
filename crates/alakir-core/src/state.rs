use std::collections::{BTreeMap, BTreeSet};

use crate::types::{
    Alloc, AllocDesired, AllocId, AllocKind, AllocObserved, CronJob, CronName, Domain, JobRun,
    JobRunId, JobSpec, JobStatus, JobTrigger, Node, NodeId, NodeRole, NodeStatus, Resources,
    SecretEntry, SecretName, Service, ServiceName, ServiceRevision, ServiceSpec, TlsCert, WgIp,
};

const MAX_SERVICE_HISTORY: usize = 16;
const MAX_TERMINAL_JOBS: usize = 64;

#[cfg(feature = "serde")]
fn default_next_job_id() -> u64 {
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
    #[cfg_attr(feature = "serde", serde(default = "default_next_job_id"))]
    pub next_job_id: u64,
    pub next_wg_host: u32,
    pub nodes: BTreeMap<NodeId, Node>,
    pub services: BTreeMap<ServiceName, Service>,
    pub allocs: BTreeMap<AllocId, Alloc>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub jobs: BTreeMap<JobRunId, JobRun>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub crons: BTreeMap<CronName, CronJob>,
    pub secrets: BTreeMap<SecretName, SecretEntry>,
    pub certs: BTreeMap<Domain, TlsCert>,
    /// Active ACME HTTP-01 challenge tokens (`token -> key_authorization`), replicated so
    /// any edge node can answer `/.well-known/acme-challenge/<token>` from local memory.
    #[cfg_attr(feature = "serde", serde(default))]
    pub acme_challenges: BTreeMap<String, String>,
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
            next_wg_host: 1,
            nodes: BTreeMap::new(),
            services: BTreeMap::new(),
            allocs: BTreeMap::new(),
            jobs: BTreeMap::new(),
            crons: BTreeMap::new(),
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

    /// Pure state transition: returns a new `ClusterState` with `cmd` applied.
    pub fn apply(&self, cmd: &Command) -> Self {
        let mut next = self.clone();
        next.apply_mut(cmd);
        next
    }

    pub(crate) fn apply_mut(&mut self, cmd: &Command) {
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
                    return;
                }
                let wg_ip = alloc_wg_ip(self.next_wg_host);
                self.next_wg_host = self.next_wg_host.saturating_add(1);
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
                let target_spec = self.services.get(name).and_then(|svc| match target_generation {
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
                    return;
                }
                let Some(node) = self.nodes.get(node_id) else {
                    return;
                };
                if node.status != NodeStatus::Ready {
                    return;
                }
                if !self.free_resources(*node_id).fits(spec.resources) {
                    return;
                }
                if self.used_ports(*node_id).contains(port) {
                    return;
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
                    return;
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
                self.acme_challenges
                    .insert(token.clone(), key_auth.clone());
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
                            return;
                        }
                    }
                    JobTrigger::Cron { name, slot_ms } => {
                        let Some(cron) = self.crons.get_mut(name) else {
                            return;
                        };
                        if cron
                            .last_scheduled_slot_ms
                            .is_some_and(|prev| *slot_ms <= prev)
                        {
                            return;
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
            }
            Command::CreateJobAlloc {
                id,
                job_run_id,
                node_id,
            } => {
                if self.allocs.contains_key(id) {
                    return;
                }
                let Some(job) = self.jobs.get(job_run_id) else {
                    return;
                };
                if job.status != JobStatus::Pending {
                    return;
                }
                let Some(node) = self.nodes.get(node_id) else {
                    return;
                };
                if node.status != NodeStatus::Ready {
                    return;
                }
                if !self.free_resources(*node_id).fits(job.spec.resources) {
                    return;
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
                            reason
                                .clone()
                                .unwrap_or_else(|| "job failed".to_string()),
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
        }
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
    /// (both file credentials and `secret_env`). Missing secrets report version `0`.
    pub fn secret_versions_for(&self, spec: &ServiceSpec) -> BTreeMap<SecretName, u64> {
        let mut versions = BTreeMap::new();
        for name in spec.secrets.iter().chain(spec.secret_env.values()) {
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
            .fold(Resources::ZERO, |acc, a| acc.saturating_add(a.spec.resources))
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
