use std::collections::BTreeMap;

use crate::raft::{
    ConfigChange, HardState, LogEntry, LogPayload, MembershipConfig, PersistEffect, RaftConfig,
    RaftEffect, RaftEvent, RaftMsg, RaftNode, RaftRole, Snapshot,
};
use crate::schedule::{LivenessTracker, ReconcileConfig, diff_node_report, reconcile};
use crate::state::{ClusterState, Command, CommandOutcome};
use crate::types::{NodeId, NodeReport};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EngineConfig {
    pub raft: RaftConfig,
    pub reconcile: ReconcileConfig,
    /// Node heartbeat timeout in ms before leader marks a node Down.
    pub node_timeout_ms: u64,
    /// Take a Raft snapshot every N applied log entries.
    pub snapshot_interval: u64,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            raft: RaftConfig::default(),
            reconcile: ReconcileConfig::default(),
            node_timeout_ms: 10_000,
            snapshot_interval: 64,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(clippy::large_enum_variant)]
pub enum NodeEvent {
    Tick {
        now_ms: u64,
    },
    RaftMessage {
        from: NodeId,
        msg: RaftMsg<Command, ClusterState>,
        now_ms: u64,
    },
    Heartbeat {
        report: NodeReport,
        now_ms: u64,
    },
    Propose(Command),
    ProposeConfig(ConfigChange),
    ReadIndex(u64),
}

/// Ordered side-effects emitted by `NodeEngine::step`.
///
/// Persist effects are always emitted before `SendRaft`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NodeEffect {
    Persist(PersistEffect<Command, ClusterState>),
    SendRaft {
        to: NodeId,
        msg: RaftMsg<Command, ClusterState>,
    },
    /// Local `ClusterState` changed; node shell should re-run `diff_units`, `diff_wg`,
    /// and publish a fresh `derive_routes` snapshot.
    StateUpdated,
    /// Linearizable ReadIndex confirmed by quorum; safe to serve once `applied_index() >= read_index`.
    ReadReady {
        read_id: u64,
        read_index: u64,
    },
}

/// Unified pure state machine for an Alakir node (voter or stateless worker).
#[derive(Debug, Clone)]
pub struct NodeEngine {
    pub id: NodeId,
    pub cfg: EngineConfig,
    pub raft: RaftNode<Command, ClusterState>,
    pub state: ClusterState,
    pub liveness: LivenessTracker,
    applied_index: u64,
    /// Highest applied log index that mutated durable (non-lease) cluster state.
    durable_applied_index: u64,
    /// Ephemeral per-log-index linearizable outcomes for conditional commands (CAS / Lease).
    applied_results: BTreeMap<u64, CommandOutcome>,
    /// Prevents proposing duplicate reconcile/liveness batches while a prior batch is in flight.
    leader_inflight_until: u64,
}

impl NodeEngine {
    pub fn new(id: NodeId, cfg: EngineConfig, initial_config: MembershipConfig, seed: u64) -> Self {
        Self {
            id,
            cfg,
            raft: RaftNode::new(id, cfg.raft, initial_config, seed),
            state: ClusterState::new(),
            liveness: LivenessTracker::new(),
            applied_index: 0,
            durable_applied_index: 0,
            applied_results: BTreeMap::new(),
            leader_inflight_until: 0,
        }
    }

    pub fn from_persisted(
        id: NodeId,
        cfg: EngineConfig,
        initial_config: MembershipConfig,
        hard_state: HardState,
        snapshot: Option<Snapshot<ClusterState>>,
        entries: Vec<LogEntry<Command>>,
        seed: u64,
    ) -> Self {
        let (state, applied_index) = match &snapshot {
            Some(s) => (s.data.clone(), s.last_included_index),
            None => (ClusterState::new(), 0),
        };
        Self {
            id,
            cfg,
            raft: RaftNode::from_persisted(
                id,
                cfg.raft,
                initial_config,
                hard_state,
                snapshot,
                entries,
                seed,
            ),
            state,
            liveness: LivenessTracker::new(),
            applied_index,
            durable_applied_index: applied_index,
            applied_results: BTreeMap::new(),
            leader_inflight_until: 0,
        }
    }

    pub fn applied_index(&self) -> u64 {
        self.applied_index
    }

    /// Highest applied log index that mutated durable (non-lease) cluster state.
    pub fn durable_applied_index(&self) -> u64 {
        self.durable_applied_index
    }

    /// Return the exact linearizable `CommandOutcome` for a recently applied Raft log index.
    pub fn applied_result(&self, index: u64) -> Option<&CommandOutcome> {
        self.applied_results.get(&index)
    }

    pub fn is_leader(&self) -> bool {
        self.raft.role() == RaftRole::Leader
    }

    pub fn leader_id(&self) -> Option<NodeId> {
        self.raft.leader_id()
    }

    pub fn step(&mut self, event: NodeEvent) -> Vec<NodeEffect> {
        let mut out = Vec::new();
        match event {
            NodeEvent::Tick { now_ms } => {
                self.drive_raft(RaftEvent::Tick, now_ms, &mut out);
                if self.is_leader() && self.applied_index >= self.leader_inflight_until {
                    let mut cmds =
                        self.liveness
                            .check_liveness(&self.state, now_ms, self.cfg.node_timeout_ms);
                    if cmds.is_empty() {
                        cmds = reconcile(&self.state, now_ms, &self.cfg.reconcile);
                    }
                    self.propose_leader_batch(cmds, now_ms, &mut out);
                }
            }
            NodeEvent::RaftMessage { from, msg, now_ms } => {
                self.drive_raft(RaftEvent::Message { from, msg }, now_ms, &mut out);
            }
            NodeEvent::Heartbeat { report, now_ms } => {
                if self.is_leader() {
                    self.liveness.record_heartbeat(report.node_id, now_ms);
                    if self.applied_index >= self.leader_inflight_until {
                        let cmds = diff_node_report(&self.state, &report);
                        self.propose_leader_batch(cmds, now_ms, &mut out);
                    }
                }
            }
            NodeEvent::Propose(cmd) => {
                if self.is_leader() {
                    self.drive_raft(RaftEvent::Propose(cmd), 0, &mut out);
                }
            }
            NodeEvent::ProposeConfig(change) => {
                if self.is_leader() {
                    self.drive_raft(RaftEvent::ProposeConfig(change), 0, &mut out);
                }
            }
            NodeEvent::ReadIndex(read_id) => {
                self.drive_raft(RaftEvent::ReadIndex(read_id), 0, &mut out);
            }
        }
        out
    }

    fn propose_leader_batch(&mut self, cmds: Vec<Command>, now_ms: u64, out: &mut Vec<NodeEffect>) {
        if cmds.is_empty() {
            return;
        }
        for cmd in cmds {
            self.drive_raft(RaftEvent::Propose(cmd), now_ms, out);
        }
        self.leader_inflight_until = self.raft.last_log_index();
    }

    fn drive_raft(
        &mut self,
        event: RaftEvent<Command, ClusterState>,
        now_ms: u64,
        out: &mut Vec<NodeEffect>,
    ) {
        let effects = self.raft.step(event);
        let mut state_changed = false;

        for eff in effects {
            match eff {
                RaftEffect::Persist(p) => out.push(NodeEffect::Persist(p)),
                RaftEffect::Send { to, msg } => out.push(NodeEffect::SendRaft { to, msg }),
                RaftEffect::BecameLeader { .. } => {
                    // Seed liveness grace period; also wait for our election Noop (already appended
                    // at last_log_index) to commit before running reconciler.
                    self.liveness.reset_for_leader(&self.state, now_ms);
                    self.leader_inflight_until = self.raft.last_log_index();
                }
                RaftEffect::ApplyEntries(entries) => {
                    for entry in entries {
                        if entry.index <= self.applied_index {
                            continue;
                        }
                        match entry.payload {
                            LogPayload::Command(cmd) => {
                                let is_durable = !cmd.is_ephemeral_lease_op();
                                let ok = self.state.apply_mut(&cmd);
                                self.applied_results.insert(entry.index, ok);
                                if self.applied_results.len() > 1024
                                    && let Some(&oldest) = self.applied_results.keys().next()
                                {
                                    self.applied_results.remove(&oldest);
                                }
                                if is_durable {
                                    self.durable_applied_index = entry.index;
                                }
                                state_changed = true;
                            }
                            LogPayload::Config(_) => {
                                self.durable_applied_index = entry.index;
                            }
                            LogPayload::Noop => {}
                        }
                        self.applied_index = entry.index;
                    }
                }
                RaftEffect::ApplySnapshot(snap) => {
                    if snap.last_included_index > self.applied_index {
                        self.state = snap.data;
                        self.applied_index = snap.last_included_index;
                        self.durable_applied_index = snap.last_included_index;
                        state_changed = true;
                    }
                }
                RaftEffect::ReadReady {
                    read_id,
                    read_index,
                } => {
                    out.push(NodeEffect::ReadReady {
                        read_id,
                        read_index,
                    });
                }
            }
        }

        if state_changed {
            out.push(NodeEffect::StateUpdated);
        }

        // Trigger log compaction when applied_index advances past snapshot_interval.
        if self.cfg.snapshot_interval > 0
            && self.applied_index > self.raft.snapshot_index()
            && self.applied_index - self.raft.snapshot_index() >= self.cfg.snapshot_interval
        {
            let snap = Snapshot {
                last_included_index: self.applied_index,
                last_included_term: 0,
                config: self.raft.config().clone(),
                data: self.state.clone(),
            };
            for eff in self.raft.step(RaftEvent::CompactLog(snap)) {
                if let RaftEffect::Persist(p) = eff {
                    out.push(NodeEffect::Persist(p));
                }
            }
        }
    }
}
