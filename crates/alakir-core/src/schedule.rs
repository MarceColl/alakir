use std::collections::BTreeMap;

use crate::cron::CronSchedule;
use crate::do_shard::{DEFAULT_DO_SHARD_RF, DEFAULT_DO_SHARDS, initial_shard_ranges};
use crate::state::{ClusterState, Command};
use crate::types::{
    AllocDesired, AllocId, AllocKind, AllocObserved, ConcurrencyPolicy, DoShardSpec, JobRunId,
    JobSpec, JobStatus, JobTrigger, NodeId, NodeReport, NodeRole, NodeStatus, Resources,
    ServiceName, ServiceSpec, UpdateStrategy,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReconcileConfig {
    pub drain_grace_ms: u64,
    pub port_min: u16,
    pub port_max: u16,
    pub max_unhealthy_retries: u32,
}

impl Default for ReconcileConfig {
    fn default() -> Self {
        Self {
            drain_grace_ms: 10_000,
            port_min: 20_000,
            port_max: 60_000,
            max_unhealthy_retries: 2,
        }
    }
}

/// Leader-local ephemeral liveness tracker (kept OFF Raft to avoid WAL churn).
#[derive(Debug, Clone, Default)]
pub struct LivenessTracker {
    last_seen_ms: BTreeMap<NodeId, u64>,
}

impl LivenessTracker {
    pub fn new() -> Self {
        Self::default()
    }

    /// Call on leader election so every Ready node gets a full grace period.
    pub fn reset_for_leader(&mut self, state: &ClusterState, now_ms: u64) {
        self.last_seen_ms.clear();
        for (&id, node) in &state.nodes {
            if node.status != NodeStatus::Down {
                self.last_seen_ms.insert(id, now_ms);
            }
        }
    }

    pub fn record_heartbeat(&mut self, node_id: NodeId, now_ms: u64) {
        self.last_seen_ms.insert(node_id, now_ms);
    }

    /// Emit status transition commands ONLY when a node flips Ready <-> Down.
    pub fn check_liveness(
        &self,
        state: &ClusterState,
        now_ms: u64,
        timeout_ms: u64,
    ) -> Vec<Command> {
        let mut cmds = Vec::new();
        for (&id, node) in &state.nodes {
            let last_seen = self.last_seen_ms.get(&id).copied();
            let alive = last_seen.is_some_and(|t| now_ms.saturating_sub(t) <= timeout_ms);
            match (node.status, alive) {
                (NodeStatus::Ready | NodeStatus::Draining, false) => {
                    cmds.push(Command::SetNodeStatus {
                        id,
                        status: NodeStatus::Down,
                    });
                }
                (NodeStatus::Down, true) => {
                    cmds.push(Command::SetNodeStatus {
                        id,
                        status: NodeStatus::Ready,
                    });
                }
                _ => {}
            }
        }
        cmds
    }
}

/// Diff an incoming agent `NodeReport` against `ClusterState`, emitting
/// `Command::ReportAlloc` ONLY for allocations whose observed state changed.
pub fn diff_node_report(state: &ClusterState, report: &NodeReport) -> Vec<Command> {
    let mut cmds = Vec::new();
    for (&alloc_id, observed) in &report.allocs {
        let Some(alloc) = state.allocs.get(&alloc_id) else {
            continue;
        };
        if alloc.node_id != report.node_id {
            continue;
        }
        if &alloc.observed != observed {
            cmds.push(Command::ReportAlloc {
                id: alloc_id,
                observed: observed.clone(),
            });
        }
    }
    cmds
}

fn drain_or_stop(is_healthy: bool, now_ms: u64) -> AllocDesired {
    if is_healthy {
        AllocDesired::Drain { since_ms: now_ms }
    } else {
        AllocDesired::Stop
    }
}

fn set_desired_all(
    working: &mut ClusterState,
    ids: impl IntoIterator<Item = AllocId>,
    desired: AllocDesired,
    emit: &mut impl FnMut(&mut ClusterState, Command),
) {
    for id in ids {
        emit(working, Command::SetAllocDesired { id, desired });
    }
}

/// Pure leader reconciliation loop: computes the commands required to move
/// `state` closer to desired cluster state at logical time `now_ms`.
pub fn reconcile(state: &ClusterState, now_ms: u64, cfg: &ReconcileConfig) -> Vec<Command> {
    let mut working = state.clone();
    let mut cmds = Vec::new();

    let mut emit = |working: &mut ClusterState, cmd: Command| {
        working.apply_mut(&cmd);
        cmds.push(cmd);
    };

    // 1. Mark allocations on Down or removed nodes as Stop.
    let down_allocs: Vec<AllocId> = working
        .allocs
        .values()
        .filter(|a| a.desired != AllocDesired::Stop && working.node_is_down(a.node_id))
        .map(|a| a.id)
        .collect();
    set_desired_all(&mut working, down_allocs, AllocDesired::Stop, &mut emit);

    // 2. Finish draining allocations whose grace window elapsed.
    let drained_allocs: Vec<AllocId> = working
        .allocs
        .values()
        .filter(|a| match a.desired {
            AllocDesired::Drain { since_ms } => {
                now_ms.saturating_sub(since_ms) >= cfg.drain_grace_ms
            }
            _ => false,
        })
        .map(|a| a.id)
        .collect();
    set_desired_all(&mut working, drained_allocs, AllocDesired::Stop, &mut emit);

    // 3. Prune stopped allocations (or Stop allocations on Down/removed nodes).
    let pruneable: Vec<AllocId> = working
        .allocs
        .values()
        .filter(|a| working.can_prune(a))
        .map(|a| a.id)
        .collect();
    for id in pruneable {
        emit(&mut working, Command::PruneAlloc { id });
    }

    // 4. Stop/drain service allocations belonging to deleted services.
    let orphaned: Vec<(AllocId, bool)> = working
        .allocs
        .values()
        .filter(|a| {
            a.kind == AllocKind::Service
                && a.desired == AllocDesired::Run
                && !working.services.contains_key(&a.service)
        })
        .map(|a| (a.id, a.observed == AllocObserved::Healthy))
        .collect();
    for (id, is_healthy) in orphaned {
        emit(
            &mut working,
            Command::SetAllocDesired {
                id,
                desired: drain_or_stop(is_healthy, now_ms),
            },
        );
    }

    // 5. Reconcile each active service (including pre_deploy migration gates).
    let service_names: Vec<ServiceName> = working.services.keys().cloned().collect();
    for svc_name in service_names {
        reconcile_service(&mut working, &svc_name, now_ms, cfg, &mut emit);
    }

    // 6. Fire due cluster-wide cron slots.
    reconcile_crons(&mut working, now_ms, &mut emit);

    // 7. Reconcile one-shot JobRuns (allocation, completion, node-loss failover, bounded retries).
    reconcile_jobs(&mut working, now_ms, &mut emit);

    // 8. Reconcile Managed Postgres database member placement.
    reconcile_databases(&mut working, &mut emit);

    // 9. Reconcile range-sharded RF=3 Durable Object storage shards when workers are deployed.
    reconcile_do_shards(&mut working, &mut emit);

    // 10. Reap expired ephemeral `ci/drv/*` Chubby leases (fenced by holder + fence_token) so
    //     crashed builders never leave dead build locks in `ClusterState.leases`.
    let expired_drv_leases: Vec<(String, String, u64)> = working
        .leases
        .values()
        .filter(|l| l.name.starts_with(crate::ci::CI_DRV_LEASE_PREFIX) && l.is_expired(now_ms))
        .map(|l| (l.name.clone(), l.holder.clone(), l.fence_token))
        .collect();
    for (name, holder, fence_token) in expired_drv_leases {
        emit(
            &mut working,
            Command::ReleaseLease {
                name,
                holder,
                fence_token,
            },
        );
    }

    cmds
}

fn reconcile_do_shards(
    working: &mut ClusterState,
    emit: &mut impl FnMut(&mut ClusterState, Command),
) {
    if working.workers.is_empty() && working.do_shards.is_empty() {
        return;
    }

    let voter_count = working
        .nodes
        .values()
        .filter(|n| n.role == NodeRole::Voter)
        .count();
    let target_rf = DEFAULT_DO_SHARD_RF.min(voter_count.max(1));

    // Initialize default contiguous range shards covering `0..=u64::MAX` on first worker deploy.
    if working.do_shards.is_empty() {
        for (id, start_hash, end_hash) in initial_shard_ranges(DEFAULT_DO_SHARDS) {
            let mut members = Vec::new();
            while members.len() < target_rf {
                let mut candidates: Vec<(usize, NodeId)> = working
                    .nodes
                    .values()
                    .filter(|n| {
                        n.role == NodeRole::Voter
                            && n.status == NodeStatus::Ready
                            && !members.contains(&n.id)
                    })
                    .map(|n| {
                        let hosted = working
                            .do_shards
                            .values()
                            .filter(|s| s.members.contains(&n.id))
                            .count();
                        (hosted, n.id)
                    })
                    .collect();
                candidates.sort();
                let Some((_, pick)) = candidates.first().copied() else {
                    break;
                };
                members.push(pick);
            }
            if !members.is_empty() {
                emit(
                    working,
                    Command::SetDoShard {
                        shard: DoShardSpec {
                            id,
                            start_hash,
                            end_hash,
                            members,
                        },
                    },
                );
            }
        }
        return;
    }

    let shard_ids: Vec<_> = working.do_shards.keys().copied().collect();
    for id in shard_ids {
        let Some(shard) = working.do_shards.get(&id).cloned() else {
            continue;
        };
        let mut members: Vec<NodeId> = shard
            .members
            .iter()
            .copied()
            .filter(|nid| working.nodes.contains_key(nid))
            .collect();
        if members.len() > target_rf {
            members.truncate(target_rf);
        }
        while members.len() < target_rf {
            let mut candidates: Vec<(usize, NodeId)> = working
                .nodes
                .values()
                .filter(|n| {
                    n.role == NodeRole::Voter
                        && n.status == NodeStatus::Ready
                        && !members.contains(&n.id)
                })
                .map(|n| {
                    let hosted = working
                        .do_shards
                        .values()
                        .filter(|s| s.members.contains(&n.id))
                        .count();
                    (hosted, n.id)
                })
                .collect();
            candidates.sort();
            let Some((_, pick)) = candidates.first().copied() else {
                break;
            };
            members.push(pick);
        }
        if members != shard.members {
            emit(
                working,
                Command::SetDoShard {
                    shard: DoShardSpec { members, ..shard },
                },
            );
        }
    }
}

fn reconcile_databases(
    working: &mut ClusterState,
    emit: &mut impl FnMut(&mut ClusterState, Command),
) {
    let db_names: Vec<_> = working.databases.keys().cloned().collect();
    for name in db_names {
        let Some(db) = working.databases.get(&name).cloned() else {
            continue;
        };
        let target = (db.spec.replicas.max(1)) as usize;
        // Retain existing members still registered in cluster (keep temporarily Down nodes so
        // their WAL/data dir survives brief reboots/partitions).
        let mut members: Vec<NodeId> = db
            .members
            .iter()
            .copied()
            .filter(|id| working.nodes.contains_key(id))
            .collect();
        if members.len() > target {
            members.truncate(target);
        }

        while members.len() < target {
            let mut candidates: Vec<(usize, NodeId)> = working
                .nodes
                .values()
                .filter(|n| {
                    n.status == NodeStatus::Ready
                        && !members.contains(&n.id)
                        && db
                            .spec
                            .placement
                            .iter()
                            .all(|(k, v)| n.labels.get(k) == Some(v))
                })
                .map(|n| {
                    let hosted = working
                        .databases
                        .values()
                        .filter(|d| d.members.contains(&n.id))
                        .count();
                    (hosted, n.id)
                })
                .collect();
            candidates.sort();
            let Some((_, pick)) = candidates.first().copied() else {
                break;
            };
            members.push(pick);
        }

        if members != db.members {
            emit(working, Command::SetDbMembers { name, members });
        }
    }
}

#[derive(Default)]
struct SvcAllocs {
    failed: Vec<AllocId>,
    obsolete_unhealthy: Vec<AllocId>,
    obsolete_healthy: Vec<AllocId>,
    cur_running: Vec<(AllocId, bool)>,
    any_obsolete: bool,
}

fn partition_service_allocs(state: &ClusterState, svc: &crate::types::Service) -> SvcAllocs {
    let want_secrets = state.secret_versions_for(&svc.spec);
    let mut part = SvcAllocs::default();
    for a in state
        .allocs
        .values()
        .filter(|a| a.kind == AllocKind::Service && a.service == svc.name)
    {
        let is_cur = a.generation == svc.generation
            && a.secret_versions == want_secrets
            && state
                .nodes
                .get(&a.node_id)
                .is_some_and(|n| n.status == NodeStatus::Ready);
        if !is_cur {
            part.any_obsolete = true;
        }
        if a.desired != AllocDesired::Run {
            continue;
        }
        if matches!(
            a.observed,
            AllocObserved::Unhealthy(_) | AllocObserved::Stopped
        ) {
            part.failed.push(a.id);
        } else if !is_cur {
            if a.observed == AllocObserved::Healthy {
                part.obsolete_healthy.push(a.id);
            } else {
                part.obsolete_unhealthy.push(a.id);
            }
        } else {
            part.cur_running
                .push((a.id, a.observed == AllocObserved::Healthy));
        }
    }
    part
}

fn reconcile_service(
    working: &mut ClusterState,
    svc_name: &ServiceName,
    now_ms: u64,
    cfg: &ReconcileConfig,
    emit: &mut impl FnMut(&mut ClusterState, Command),
) {
    let Some(svc) = working.services.get(svc_name).cloned() else {
        return;
    };

    // Pre-deploy migration gate: wait for (service, generation) one-shot to succeed before
    // starting any serving allocations for this generation (previous generation stays untouched!).
    if let Some(pre) = &svc.spec.pre_deploy {
        let existing = working
            .jobs
            .values()
            .find(|j| {
                matches!(
                    &j.trigger,
                    JobTrigger::PreDeploy { service, generation }
                        if *service == svc.name && *generation == svc.generation
                )
            })
            .map(|j| j.status.clone());
        match existing {
            None => {
                emit(
                    working,
                    Command::RunJob {
                        spec: pre.clone(),
                        trigger: JobTrigger::PreDeploy {
                            service: svc.name.clone(),
                            generation: svc.generation,
                        },
                        now_ms,
                    },
                );
                return;
            }
            Some(JobStatus::Succeeded) => {}
            Some(JobStatus::Pending | JobStatus::Running { .. } | JobStatus::Failed(_)) => {
                return;
            }
        }
    }

    let part = partition_service_allocs(working, &svc);

    // 5a. Stop any desired=Run alloc that reported Unhealthy or Stopped.
    set_desired_all(working, part.failed, AllocDesired::Stop, emit);

    // 5b. Stop obsolete (old gen or draining-node) allocs that are NOT healthy (never served traffic).
    set_desired_all(working, part.obsolete_unhealthy, AllocDesired::Stop, emit);

    // 5c. Recreate strategy: drain all obsolete allocs and wait until pruned before starting new ones.
    if svc.spec.strategy == UpdateStrategy::Recreate {
        set_desired_all(
            working,
            part.obsolete_healthy,
            AllocDesired::Drain { since_ms: now_ms },
            emit,
        );
        if part.any_obsolete {
            return;
        }
        // No obsolete allocs left -> fall through to scale down / scale up with old_running = 0.
        scale_current(working, &svc, part.cur_running, 0, now_ms, cfg, emit);
        return;
    }

    // 5d. Drain obsolete healthy allocs ONLY when total healthy exceeds target (zero-downtime!).
    let cur_healthy = part.cur_running.iter().filter(|(_, h)| *h).count() as u32;
    let old_healthy_len = part.obsolete_healthy.len();
    let total_healthy = cur_healthy.saturating_add(old_healthy_len as u32);
    let to_drain = total_healthy
        .saturating_sub(svc.spec.replicas)
        .min(old_healthy_len as u32) as usize;
    set_desired_all(
        working,
        part.obsolete_healthy.into_iter().take(to_drain),
        AllocDesired::Drain { since_ms: now_ms },
        emit,
    );
    let old_running = (old_healthy_len - to_drain) as u32;

    scale_current(
        working,
        &svc,
        part.cur_running,
        old_running,
        now_ms,
        cfg,
        emit,
    );
}

fn scale_current(
    working: &mut ClusterState,
    svc: &crate::types::Service,
    mut cur_running: Vec<(AllocId, bool)>,
    old_running: u32,
    now_ms: u64,
    cfg: &ReconcileConfig,
    emit: &mut impl FnMut(&mut ClusterState, Command),
) {
    // 5e. Scale down current allocs if we have more current desired=Run allocs than replicas.
    if cur_running.len() as u32 > svc.spec.replicas {
        // Prefer stopping non-healthy ones first, then highest AllocId.
        cur_running.sort_by_key(|(id, healthy)| (*healthy, std::cmp::Reverse(*id)));
        let to_drop = cur_running.len() - svc.spec.replicas as usize;
        for (id, is_healthy) in cur_running.into_iter().take(to_drop) {
            emit(
                working,
                Command::SetAllocDesired {
                    id,
                    desired: drain_or_stop(is_healthy, now_ms),
                },
            );
        }
        return;
    }

    // 5f. Scale up / surge new current allocs (rolling max_surge = 1).
    if svc.failed_attempts >= cfg.max_unhealthy_retries {
        // Broken rollout halted safely — old generation stays untouched.
        return;
    }

    let cur_in_flight = cur_running.len() as u32;
    let need_current = svc.spec.replicas.saturating_sub(cur_in_flight);
    if need_current == 0 {
        return;
    }

    let max_total = if old_running > 0 {
        svc.spec.replicas.saturating_add(1)
    } else {
        svc.spec.replicas
    };
    let total_running = cur_in_flight.saturating_add(old_running);
    let slots = max_total.saturating_sub(total_running).min(need_current);

    for _ in 0..slots {
        let Some((node_id, port)) = pick_node(working, &svc.spec, cfg) else {
            break;
        };
        let id = AllocId(working.next_alloc_id);
        emit(
            working,
            Command::CreateAlloc {
                id,
                service: svc.name.clone(),
                generation: svc.generation,
                node_id,
                port,
                spec: svc.spec.clone(),
            },
        );
    }
}

fn reconcile_crons(
    working: &mut ClusterState,
    now_ms: u64,
    emit: &mut impl FnMut(&mut ClusterState, Command),
) {
    let crons: Vec<_> = working.crons.values().cloned().collect();
    for cron in crons {
        if cron.paused {
            continue;
        }
        let Ok(sched) = CronSchedule::parse(&cron.schedule) else {
            continue;
        };
        let min_slot_ms = cron
            .last_scheduled_slot_ms
            .map(|s| s.saturating_add(60_000))
            .unwrap_or(cron.created_at_ms);
        let Some(slot_ms) = sched.latest_due_slot_ms(now_ms, min_slot_ms) else {
            continue;
        };

        let active_runs: Vec<(JobRunId, Option<AllocId>)> = working
            .jobs
            .values()
            .filter(|j| {
                !j.status.is_terminal()
                    && matches!(&j.trigger, JobTrigger::Cron { name, .. } if *name == cron.name)
            })
            .map(|j| {
                let alloc_id = match j.status {
                    JobStatus::Running { alloc_id } => Some(alloc_id),
                    _ => None,
                };
                (j.id, alloc_id)
            })
            .collect();

        if !active_runs.is_empty() {
            match cron.concurrency {
                ConcurrencyPolicy::Forbid => continue,
                ConcurrencyPolicy::Replace => {
                    for (jid, maybe_aid) in active_runs {
                        if let Some(aid) = maybe_aid {
                            emit(
                                working,
                                Command::SetAllocDesired {
                                    id: aid,
                                    desired: AllocDesired::Stop,
                                },
                            );
                        }
                        emit(
                            working,
                            Command::FinishJob {
                                id: jid,
                                succeeded: false,
                                reason: Some("replaced by newer cron slot".into()),
                                now_ms,
                            },
                        );
                    }
                }
                ConcurrencyPolicy::Allow => {}
            }
        }

        emit(
            working,
            Command::RunJob {
                spec: cron.job.clone(),
                trigger: JobTrigger::Cron {
                    name: cron.name.clone(),
                    slot_ms,
                },
                now_ms,
            },
        );
    }
}

fn reconcile_jobs(
    working: &mut ClusterState,
    now_ms: u64,
    emit: &mut impl FnMut(&mut ClusterState, Command),
) {
    let job_ids: Vec<JobRunId> = working
        .jobs
        .values()
        .filter(|j| !j.status.is_terminal())
        .map(|j| j.id)
        .collect();

    for jid in job_ids {
        let Some(job) = working.jobs.get(&jid).cloned() else {
            continue;
        };
        let max_retries = job.spec.max_retries.max(1);

        if let JobStatus::Running { alloc_id } = job.status {
            match working.allocs.get(&alloc_id).cloned() {
                Some(alloc) if alloc.observed == AllocObserved::Succeeded => {
                    emit(
                        working,
                        Command::SetAllocDesired {
                            id: alloc_id,
                            desired: AllocDesired::Stop,
                        },
                    );
                    emit(
                        working,
                        Command::FinishJob {
                            id: jid,
                            succeeded: true,
                            reason: None,
                            now_ms,
                        },
                    );
                    continue;
                }
                Some(alloc)
                    if alloc.desired == AllocDesired::Stop
                        || matches!(
                            alloc.observed,
                            AllocObserved::Unhealthy(_) | AllocObserved::Stopped
                        ) =>
                {
                    if alloc.desired != AllocDesired::Stop {
                        emit(
                            working,
                            Command::SetAllocDesired {
                                id: alloc_id,
                                desired: AllocDesired::Stop,
                            },
                        );
                    }
                    let err = match &alloc.observed {
                        AllocObserved::Unhealthy(msg) => msg.clone(),
                        _ => "allocation stopped before succeeding".into(),
                    };
                    if job.attempts < max_retries {
                        emit(working, Command::RequeueJob { id: jid });
                    } else {
                        emit(
                            working,
                            Command::FinishJob {
                                id: jid,
                                succeeded: false,
                                reason: Some(err),
                                now_ms,
                            },
                        );
                        continue;
                    }
                }
                Some(_) => {
                    // Still actively running on a live node.
                    continue;
                }
                None => {
                    // Alloc was pruned (e.g. its node died) before succeeding -> failover!
                    if job.attempts < max_retries {
                        emit(working, Command::RequeueJob { id: jid });
                    } else {
                        emit(
                            working,
                            Command::FinishJob {
                                id: jid,
                                succeeded: false,
                                reason: Some("node lost before job completed".into()),
                                now_ms,
                            },
                        );
                        continue;
                    }
                }
            }
        }

        // Now Pending (either initially or freshly requeued for retry/failover).
        let Some(job_now) = working.jobs.get(&jid).cloned() else {
            continue;
        };
        if job_now.status != JobStatus::Pending {
            continue;
        }
        if job_now.attempts >= max_retries {
            emit(
                working,
                Command::FinishJob {
                    id: jid,
                    succeeded: false,
                    reason: Some("max retries exceeded".into()),
                    now_ms,
                },
            );
            continue;
        }
        if let Some(node_id) = pick_node_for_job(working, &job_now.spec) {
            let id = AllocId(working.next_alloc_id);
            emit(
                working,
                Command::CreateJobAlloc {
                    id,
                    job_run_id: jid,
                    node_id,
                },
            );
        }
    }
}

/// Filter -> Score -> Pick the least-loaded `Ready` node that fits `job_spec`.
pub fn pick_node_for_job(state: &ClusterState, spec: &JobSpec) -> Option<NodeId> {
    let mut best: Option<(u64, NodeId)> = None;
    for (&node_id, node) in &state.nodes {
        if node.status != NodeStatus::Ready {
            continue;
        }
        if !spec
            .placement
            .iter()
            .all(|(k, v)| node.labels.get(k) == Some(v))
        {
            continue;
        }
        if !state.free_resources(node_id).fits(spec.resources) {
            continue;
        }
        let util_bps = utilization_bps(state.used_resources(node_id), node.capacity);
        let candidate = (util_bps, node_id);
        if best.is_none_or(|b| candidate < b) {
            best = Some(candidate);
        }
    }
    best.map(|(_, node_id)| node_id)
}

/// Filter -> Score -> Pick a node and lowest free port for `spec`.
pub fn pick_node(
    state: &ClusterState,
    spec: &ServiceSpec,
    cfg: &ReconcileConfig,
) -> Option<(NodeId, u16)> {
    let mut best: Option<(u32, u64, NodeId, u16)> = None;

    for (&node_id, node) in &state.nodes {
        if node.status != NodeStatus::Ready {
            continue;
        }
        // Placement labels must all match.
        if !spec
            .placement
            .iter()
            .all(|(k, v)| node.labels.get(k) == Some(v))
        {
            continue;
        }
        let free = state.free_resources(node_id);
        if !free.fits(spec.resources) {
            continue;
        }
        let used_ports = state.used_ports(node_id);
        let Some(port) = (cfg.port_min..=cfg.port_max).find(|p| !used_ports.contains(p)) else {
            continue;
        };

        // Score 1: spread replicas of the same service across nodes.
        let same_svc = state
            .allocs
            .values()
            .filter(|a| {
                a.node_id == node_id && a.service == spec.name && a.desired == AllocDesired::Run
            })
            .count() as u32;

        // Score 2: lowest max(mem_util, cpu_util) scaled to 0..10_000 (fixed-point, no floats!).
        let util_bps = utilization_bps(state.used_resources(node_id), node.capacity);

        let candidate = (same_svc, util_bps, node_id, port);
        if best.is_none_or(|b| (candidate.0, candidate.1, candidate.2) < (b.0, b.1, b.2)) {
            best = Some(candidate);
        }
    }

    best.map(|(_, _, node_id, port)| (node_id, port))
}

fn utilization_bps(used: Resources, cap: Resources) -> u64 {
    let mem_bps = used
        .memory_mb
        .saturating_mul(10_000)
        .checked_div(cap.memory_mb)
        .unwrap_or(10_000);
    let cpu_bps = (used.cpu_millicores as u64)
        .saturating_mul(10_000)
        .checked_div(cap.cpu_millicores as u64)
        .unwrap_or(10_000);
    mem_bps.max(cpu_bps)
}
