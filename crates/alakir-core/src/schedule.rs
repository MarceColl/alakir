use std::collections::BTreeMap;

use crate::state::{ClusterState, Command};
use crate::types::{
    Alloc, AllocDesired, AllocId, AllocObserved, NodeId, NodeReport, NodeStatus, Resources,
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
        .filter(|a| {
            a.desired != AllocDesired::Stop
                && working
                    .nodes
                    .get(&a.node_id)
                    .is_none_or(|n| n.status == NodeStatus::Down)
        })
        .map(|a| a.id)
        .collect();
    for id in down_allocs {
        emit(
            &mut working,
            Command::SetAllocDesired {
                id,
                desired: AllocDesired::Stop,
            },
        );
    }

    // 2. Finish draining allocations whose grace window elapsed.
    let drained_allocs: Vec<AllocId> = working
        .allocs
        .values()
        .filter(|a| match a.desired {
            AllocDesired::Drain { since_ms } => now_ms.saturating_sub(since_ms) >= cfg.drain_grace_ms,
            _ => false,
        })
        .map(|a| a.id)
        .collect();
    for id in drained_allocs {
        emit(
            &mut working,
            Command::SetAllocDesired {
                id,
                desired: AllocDesired::Stop,
            },
        );
    }

    // 3. Prune stopped allocations (or Stop allocations on Down/removed nodes).
    let pruneable: Vec<AllocId> = working
        .allocs
        .values()
        .filter(|a| {
            a.desired == AllocDesired::Stop
                && (a.observed == AllocObserved::Stopped
                    || working
                        .nodes
                        .get(&a.node_id)
                        .is_none_or(|n| n.status == NodeStatus::Down))
        })
        .map(|a| a.id)
        .collect();
    for id in pruneable {
        emit(&mut working, Command::PruneAlloc { id });
    }

    // 4. Stop/drain allocations belonging to deleted services.
    let orphaned: Vec<(AllocId, bool)> = working
        .allocs
        .values()
        .filter(|a| a.desired == AllocDesired::Run && !working.services.contains_key(&a.service))
        .map(|a| (a.id, a.observed == AllocObserved::Healthy))
        .collect();
    for (id, is_healthy) in orphaned {
        let desired = if is_healthy {
            AllocDesired::Drain { since_ms: now_ms }
        } else {
            AllocDesired::Stop
        };
        emit(&mut working, Command::SetAllocDesired { id, desired });
    }

    // 5. Reconcile each active service.
    let service_names: Vec<ServiceName> = working.services.keys().cloned().collect();
    for svc_name in service_names {
        reconcile_service(&mut working, &svc_name, now_ms, cfg, &mut emit);
    }

    cmds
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

    // 5a. Stop any desired=Run alloc that reported Unhealthy or Stopped.
    let failed_ids: Vec<AllocId> = working
        .allocs
        .values()
        .filter(|a| {
            a.service == *svc_name
                && a.desired == AllocDesired::Run
                && matches!(
                    a.observed,
                    AllocObserved::Unhealthy(_) | AllocObserved::Stopped
                )
        })
        .map(|a| a.id)
        .collect();
    for id in failed_ids {
        emit(
            working,
            Command::SetAllocDesired {
                id,
                desired: AllocDesired::Stop,
            },
        );
    }

    let is_current_and_ready = |state: &ClusterState, a: &Alloc| -> bool {
        a.generation == svc.generation
            && state
                .nodes
                .get(&a.node_id)
                .is_some_and(|n| n.status == NodeStatus::Ready)
    };

    // 5b. Stop obsolete (old gen or draining-node) allocs that are NOT healthy (never served traffic).
    let obsolete_unhealthy: Vec<AllocId> = working
        .allocs
        .values()
        .filter(|a| {
            a.service == *svc_name
                && a.desired == AllocDesired::Run
                && !is_current_and_ready(working, a)
                && a.observed != AllocObserved::Healthy
        })
        .map(|a| a.id)
        .collect();
    for id in obsolete_unhealthy {
        emit(
            working,
            Command::SetAllocDesired {
                id,
                desired: AllocDesired::Stop,
            },
        );
    }

    // 5c. Recreate strategy: drain/stop all obsolete allocs before starting new ones.
    if svc.spec.strategy == UpdateStrategy::Recreate {
        let obsolete_healthy: Vec<AllocId> = working
            .allocs
            .values()
            .filter(|a| {
                a.service == *svc_name
                    && a.desired == AllocDesired::Run
                    && !is_current_and_ready(working, a)
            })
            .map(|a| a.id)
            .collect();
        for id in obsolete_healthy {
            emit(
                working,
                Command::SetAllocDesired {
                    id,
                    desired: AllocDesired::Drain { since_ms: now_ms },
                },
            );
        }
        // Wait until all obsolete allocs are fully pruned before scheduling new ones.
        let any_obsolete_left = working
            .allocs
            .values()
            .any(|a| a.service == *svc_name && !is_current_and_ready(working, a));
        if any_obsolete_left {
            return;
        }
    }

    // 5d. Drain obsolete healthy allocs ONLY when total healthy exceeds target (zero-downtime!).
    let cur_healthy = working
        .allocs
        .values()
        .filter(|a| {
            a.service == *svc_name
                && a.desired == AllocDesired::Run
                && is_current_and_ready(working, a)
                && a.observed == AllocObserved::Healthy
        })
        .count() as u32;

    let old_healthy: Vec<AllocId> = working
        .allocs
        .values()
        .filter(|a| {
            a.service == *svc_name
                && a.desired == AllocDesired::Run
                && !is_current_and_ready(working, a)
                && a.observed == AllocObserved::Healthy
        })
        .map(|a| a.id)
        .collect();

    let total_healthy = cur_healthy.saturating_add(old_healthy.len() as u32);
    let excess_healthy = total_healthy.saturating_sub(svc.spec.replicas);
    for id in old_healthy.into_iter().take(excess_healthy as usize) {
        emit(
            working,
            Command::SetAllocDesired {
                id,
                desired: AllocDesired::Drain { since_ms: now_ms },
            },
        );
    }

    // 5e. Scale down current allocs if we have more current desired=Run allocs than replicas.
    let cur_running: Vec<(AllocId, bool)> = working
        .allocs
        .values()
        .filter(|a| {
            a.service == *svc_name
                && a.desired == AllocDesired::Run
                && is_current_and_ready(working, a)
        })
        .map(|a| (a.id, a.observed == AllocObserved::Healthy))
        .collect();

    if cur_running.len() as u32 > svc.spec.replicas {
        // Prefer stopping non-healthy ones first, then highest AllocId.
        let mut sorted = cur_running;
        sorted.sort_by_key(|(id, healthy)| (*healthy, std::cmp::Reverse(*id)));
        let to_drop = sorted.len() - svc.spec.replicas as usize;
        for (id, is_healthy) in sorted.into_iter().take(to_drop) {
            let desired = if is_healthy {
                AllocDesired::Drain { since_ms: now_ms }
            } else {
                AllocDesired::Stop
            };
            emit(working, Command::SetAllocDesired { id, desired });
        }
        return;
    }

    // 5f. Scale up / surge new current allocs (rolling max_surge = 1).
    if svc.failed_attempts >= cfg.max_unhealthy_retries {
        // Broken rollout halted safely — old generation stays untouched.
        return;
    }

    let cur_in_flight = working
        .allocs
        .values()
        .filter(|a| {
            a.service == *svc_name
                && a.desired == AllocDesired::Run
                && is_current_and_ready(working, a)
        })
        .count() as u32;

    let old_running = working
        .allocs
        .values()
        .filter(|a| {
            a.service == *svc_name
                && a.desired == AllocDesired::Run
                && !is_current_and_ready(working, a)
        })
        .count() as u32;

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
                a.node_id == node_id
                    && a.service == spec.name
                    && a.desired == AllocDesired::Run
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
