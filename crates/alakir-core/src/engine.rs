use crate::raft::{
    ConfigChange, HardState, LogEntry, LogPayload, MembershipConfig, RaftConfig, RaftEffect,
    RaftEvent, RaftMsg, RaftNode, RaftRole, Snapshot,
};
use crate::schedule::{LivenessTracker, ReconcileConfig, diff_node_report, reconcile};
use crate::state::{ClusterState, Command};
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
}

/// Ordered side-effects emitted by `NodeEngine::step`.
///
/// Persist effects are always emitted before `SendRaft`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NodeEffect {
    PersistHardState(HardState),
    TruncateEntriesFrom(u64),
    PersistEntries(Vec<LogEntry<Command>>),
    PersistSnapshot(Snapshot<ClusterState>),
    SendRaft {
        to: NodeId,
        msg: RaftMsg<Command, ClusterState>,
    },
    /// Local `ClusterState` changed; node shell should re-run `diff_units`, `diff_wg`,
    /// and publish a fresh `derive_routes` snapshot.
    StateUpdated,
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
    /// Prevents proposing duplicate reconcile/liveness batches while a prior batch is in flight.
    leader_inflight_until: u64,
}

impl NodeEngine {
    pub fn new(
        id: NodeId,
        cfg: EngineConfig,
        initial_config: MembershipConfig,
        seed: u64,
    ) -> Self {
        Self {
            id,
            cfg,
            raft: RaftNode::new(id, cfg.raft, initial_config, seed),
            state: ClusterState::new(),
            liveness: LivenessTracker::new(),
            applied_index: 0,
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
            leader_inflight_until: 0,
        }
    }

    pub fn applied_index(&self) -> u64 {
        self.applied_index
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
                RaftEffect::PersistHardState(hs) => out.push(NodeEffect::PersistHardState(hs)),
                RaftEffect::TruncateEntriesFrom(idx) => {
                    out.push(NodeEffect::TruncateEntriesFrom(idx))
                }
                RaftEffect::PersistEntries(e) => out.push(NodeEffect::PersistEntries(e)),
                RaftEffect::PersistSnapshot(s) => out.push(NodeEffect::PersistSnapshot(s)),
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
                        if let LogPayload::Command(cmd) = entry.payload {
                            self.state = self.state.apply(&cmd);
                            state_changed = true;
                        }
                        self.applied_index = entry.index;
                    }
                }
                RaftEffect::ApplySnapshot(snap) => {
                    if snap.last_included_index > self.applied_index {
                        self.state = snap.data;
                        self.applied_index = snap.last_included_index;
                        state_changed = true;
                    }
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
            let snap_effects = self.raft.step(RaftEvent::CompactLog(snap));
            for eff in snap_effects {
                if let RaftEffect::PersistSnapshot(s) = eff {
                    out.push(NodeEffect::PersistSnapshot(s));
                }
            }
        }
    }
}
