use std::collections::{BTreeMap, BTreeSet};

use crate::types::NodeId;

/// Raft cluster membership configuration.
///
/// Voters participate in elections and count toward commit quorum.
/// Learners receive log replication and snapshots (for stateless workers)
/// without voting or counting toward quorum.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct MembershipConfig {
    pub voters: BTreeSet<NodeId>,
    pub learners: BTreeSet<NodeId>,
}

impl MembershipConfig {
    pub fn new(voters: impl IntoIterator<Item = NodeId>) -> Self {
        Self {
            voters: voters.into_iter().collect(),
            learners: BTreeSet::new(),
        }
    }

    pub fn with_learners(
        voters: impl IntoIterator<Item = NodeId>,
        learners: impl IntoIterator<Item = NodeId>,
    ) -> Self {
        let voters: BTreeSet<NodeId> = voters.into_iter().collect();
        let learners: BTreeSet<NodeId> = learners
            .into_iter()
            .filter(|id| !voters.contains(id))
            .collect();
        Self { voters, learners }
    }

    pub fn is_voter(&self, id: NodeId) -> bool {
        self.voters.contains(&id)
    }

    pub fn quorum(&self) -> usize {
        (self.voters.len() / 2) + 1
    }

    pub fn all_peers(&self, self_id: NodeId) -> impl Iterator<Item = NodeId> + '_ {
        self.voters
            .iter()
            .chain(self.learners.iter())
            .copied()
            .filter(move |&id| id != self_id)
    }

    pub fn apply_change(&mut self, change: &ConfigChange) {
        match change {
            ConfigChange::AddVoter(id) => {
                self.learners.remove(id);
                self.voters.insert(*id);
            }
            ConfigChange::AddLearner(id) => {
                if !self.voters.contains(id) {
                    self.learners.insert(*id);
                }
            }
            ConfigChange::RemoveMember(id) => {
                self.voters.remove(id);
                self.learners.remove(id);
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum ConfigChange {
    AddVoter(NodeId),
    AddLearner(NodeId),
    RemoveMember(NodeId),
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum LogPayload<C> {
    Noop,
    Command(C),
    Config(ConfigChange),
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct LogEntry<C> {
    pub index: u64,
    pub term: u64,
    pub payload: LogPayload<C>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct HardState {
    pub current_term: u64,
    pub voted_for: Option<NodeId>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Snapshot<S> {
    pub last_included_index: u64,
    pub last_included_term: u64,
    pub config: MembershipConfig,
    pub data: S,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RaftRole {
    Follower,
    PreCandidate,
    Candidate,
    Leader,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RaftConfig {
    /// Heartbeat interval in logical ticks.
    pub heartbeat_interval: u64,
    /// Minimum election timeout in logical ticks.
    pub election_timeout_min: u64,
    /// Maximum election timeout in logical ticks.
    pub election_timeout_max: u64,
    /// Max entries per AppendEntries RPC.
    pub max_entries_per_append: usize,
}

impl Default for RaftConfig {
    fn default() -> Self {
        Self {
            heartbeat_interval: 2,
            election_timeout_min: 8,
            election_timeout_max: 16,
            max_entries_per_append: 64,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum RaftMsg<C, S> {
    PreVoteReq {
        next_term: u64,
        candidate_id: NodeId,
        last_log_index: u64,
        last_log_term: u64,
    },
    PreVoteResp {
        term: u64,
        granted: bool,
    },
    VoteReq {
        term: u64,
        candidate_id: NodeId,
        last_log_index: u64,
        last_log_term: u64,
    },
    VoteResp {
        term: u64,
        granted: bool,
    },
    AppendReq {
        term: u64,
        leader_id: NodeId,
        prev_log_index: u64,
        prev_log_term: u64,
        entries: Vec<LogEntry<C>>,
        leader_commit: u64,
    },
    AppendResp {
        term: u64,
        success: bool,
        match_index: u64,
        /// Hint for fast log backtracking on rejection.
        conflict_index: u64,
        conflict_term: u64,
    },
    SnapshotReq {
        term: u64,
        leader_id: NodeId,
        snapshot: Snapshot<S>,
    },
    SnapshotResp {
        term: u64,
        last_included_index: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RaftEvent<C, S> {
    /// Advance logical clock by 1 tick.
    Tick,
    /// Inbound RPC message from peer `from`.
    Message { from: NodeId, msg: RaftMsg<C, S> },
    /// Propose a new application command (only accepted on Leader).
    Propose(C),
    /// Propose a single-server membership change (only accepted on Leader when no
    /// prior config change is uncommitted).
    ProposeConfig(ConfigChange),
    /// Compact the log up to `snapshot.last_included_index` (must be <= commit_index).
    CompactLog(Snapshot<S>),
}

/// Ordered side-effects produced by `RaftNode::step`.
///
/// The runtime MUST execute effects in order: persistence effects are always
/// emitted before any `Send` that depends on them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RaftEffect<C, S> {
    PersistHardState(HardState),
    TruncateEntriesFrom(u64),
    PersistEntries(Vec<LogEntry<C>>),
    PersistSnapshot(Snapshot<S>),
    Send { to: NodeId, msg: RaftMsg<C, S> },
    ApplyEntries(Vec<LogEntry<C>>),
    ApplySnapshot(Snapshot<S>),
    BecameLeader { term: u64 },
}

#[derive(Debug, Clone)]
struct PeerProgress {
    next_index: u64,
    match_index: u64,
    snapshot_inflight: bool,
}

/// Pure, sans-IO Raft node.
#[derive(Debug, Clone)]
pub struct RaftNode<C, S> {
    pub id: NodeId,
    pub cfg: RaftConfig,

    // Persistent state
    current_term: u64,
    voted_for: Option<NodeId>,
    snapshot_index: u64,
    snapshot_term: u64,
    snapshot_config: MembershipConfig,
    snapshot_data: Option<S>,
    entries: Vec<LogEntry<C>>,

    // Effective membership (derived from snapshot_config + config entries in log)
    config: MembershipConfig,

    // Volatile state
    role: RaftRole,
    leader_id: Option<NodeId>,
    commit_index: u64,
    last_applied: u64,

    // Election / heartbeat timers (logical ticks)
    election_elapsed: u64,
    election_timeout: u64,
    heartbeat_elapsed: u64,
    ticks_since_leader: u64,
    rng_state: u64,

    // Candidate / PreCandidate votes
    votes_granted: BTreeSet<NodeId>,

    // Leader replication state
    peers: BTreeMap<NodeId, PeerProgress>,
}

impl<C: Clone, S: Clone> RaftNode<C, S> {
    pub fn new(id: NodeId, cfg: RaftConfig, initial_config: MembershipConfig, seed: u64) -> Self {
        let mut node = Self {
            id,
            cfg,
            current_term: 0,
            voted_for: None,
            snapshot_index: 0,
            snapshot_term: 0,
            snapshot_config: initial_config.clone(),
            snapshot_data: None,
            entries: Vec::new(),
            config: initial_config,
            role: RaftRole::Follower,
            leader_id: None,
            commit_index: 0,
            last_applied: 0,
            election_elapsed: 0,
            election_timeout: cfg.election_timeout_min,
            heartbeat_elapsed: 0,
            ticks_since_leader: cfg.election_timeout_min,
            rng_state: seed ^ (id.0.wrapping_mul(0x9e37_79b9_7f4a_7c15)) ^ 1,
            votes_granted: BTreeSet::new(),
            peers: BTreeMap::new(),
        };
        node.reset_election_timeout();
        node
    }

    /// Reconstruct a node after crash/restart strictly from durable state.
    pub fn from_persisted(
        id: NodeId,
        cfg: RaftConfig,
        initial_config: MembershipConfig,
        hard_state: HardState,
        snapshot: Option<Snapshot<S>>,
        entries: Vec<LogEntry<C>>,
        seed: u64,
    ) -> Self {
        let (snapshot_index, snapshot_term, snapshot_config, snapshot_data) = match snapshot {
            Some(s) => (s.last_included_index, s.last_included_term, s.config, Some(s.data)),
            None => (0, 0, initial_config, None),
        };
        let mut node = Self {
            id,
            cfg,
            current_term: hard_state.current_term,
            voted_for: hard_state.voted_for,
            snapshot_index,
            snapshot_term,
            snapshot_config,
            snapshot_data,
            entries,
            config: MembershipConfig::new([]),
            role: RaftRole::Follower,
            leader_id: None,
            commit_index: snapshot_index,
            last_applied: snapshot_index,
            election_elapsed: 0,
            election_timeout: cfg.election_timeout_min,
            heartbeat_elapsed: 0,
            ticks_since_leader: cfg.election_timeout_min,
            rng_state: seed ^ (id.0.wrapping_mul(0x9e37_79b9_7f4a_7c15)) ^ 1,
            votes_granted: BTreeSet::new(),
            peers: BTreeMap::new(),
        };
        node.recompute_config();
        node.reset_election_timeout();
        node
    }

    pub fn role(&self) -> RaftRole {
        self.role
    }

    pub fn current_term(&self) -> u64 {
        self.current_term
    }

    pub fn voted_for(&self) -> Option<NodeId> {
        self.voted_for
    }

    pub fn leader_id(&self) -> Option<NodeId> {
        self.leader_id
    }

    pub fn commit_index(&self) -> u64 {
        self.commit_index
    }

    pub fn last_applied(&self) -> u64 {
        self.last_applied
    }

    pub fn config(&self) -> &MembershipConfig {
        &self.config
    }

    pub fn snapshot_index(&self) -> u64 {
        self.snapshot_index
    }

    pub fn snapshot_term(&self) -> u64 {
        self.snapshot_term
    }

    pub fn entries(&self) -> &[LogEntry<C>] {
        &self.entries
    }

    pub fn last_log_index(&self) -> u64 {
        self.entries
            .last()
            .map_or(self.snapshot_index, |e| e.index)
    }

    pub fn last_log_term(&self) -> u64 {
        self.entries
            .last()
            .map_or(self.snapshot_term, |e| e.term)
    }

    pub fn term_at(&self, index: u64) -> Option<u64> {
        if index == 0 {
            return Some(0);
        }
        if index == self.snapshot_index {
            return Some(self.snapshot_term);
        }
        if index < self.snapshot_index {
            return None;
        }
        let offset = (index - self.snapshot_index - 1) as usize;
        self.entries.get(offset).map(|e| e.term)
    }

    pub fn entry_at(&self, index: u64) -> Option<&LogEntry<C>> {
        if index <= self.snapshot_index {
            return None;
        }
        let offset = (index - self.snapshot_index - 1) as usize;
        self.entries.get(offset)
    }

    /// Whether there is an uncommitted membership change in the log.
    pub fn has_pending_config_change(&self) -> bool {
        self.entries
            .iter()
            .any(|e| e.index > self.commit_index && matches!(e.payload, LogPayload::Config(_)))
    }

    /// Process a single event and return ordered side-effects.
    pub fn step(&mut self, event: RaftEvent<C, S>) -> Vec<RaftEffect<C, S>> {
        let mut effects = Vec::new();
        match event {
            RaftEvent::Tick => self.on_tick(&mut effects),
            RaftEvent::Message { from, msg } => self.on_message(from, msg, &mut effects),
            RaftEvent::Propose(cmd) => self.on_propose(LogPayload::Command(cmd), &mut effects),
            RaftEvent::ProposeConfig(change) => {
                if self.role == RaftRole::Leader && !self.has_pending_config_change() {
                    self.on_propose(LogPayload::Config(change), &mut effects);
                }
            }
            RaftEvent::CompactLog(snapshot) => self.on_compact_log(snapshot, &mut effects),
        }
        effects
    }

    fn on_tick(&mut self, effects: &mut Vec<RaftEffect<C, S>>) {
        match self.role {
            RaftRole::Leader => {
                self.ticks_since_leader = 0;
                self.heartbeat_elapsed += 1;
                if self.heartbeat_elapsed >= self.cfg.heartbeat_interval {
                    self.heartbeat_elapsed = 0;
                    self.broadcast_append(effects);
                }
            }
            RaftRole::Follower | RaftRole::PreCandidate | RaftRole::Candidate => {
                self.ticks_since_leader = self.ticks_since_leader.saturating_add(1);
                // Learners never start elections.
                if !self.config.is_voter(self.id) {
                    return;
                }
                self.election_elapsed += 1;
                if self.election_elapsed >= self.election_timeout {
                    self.start_pre_vote(effects);
                }
            }
        }
    }

    fn on_propose(&mut self, payload: LogPayload<C>, effects: &mut Vec<RaftEffect<C, S>>) {
        if self.role != RaftRole::Leader {
            return;
        }
        let is_config = matches!(payload, LogPayload::Config(_));
        let entry = LogEntry {
            index: self.last_log_index() + 1,
            term: self.current_term,
            payload,
        };
        self.entries.push(entry.clone());
        if is_config {
            self.recompute_config();
            self.sync_leader_peers();
        }
        effects.push(RaftEffect::PersistEntries(vec![entry]));

        // Single-node cluster can commit immediately.
        self.advance_leader_commit(effects);
        self.broadcast_append(effects);
    }

    fn on_compact_log(&mut self, snapshot: Snapshot<S>, effects: &mut Vec<RaftEffect<C, S>>) {
        if snapshot.last_included_index <= self.snapshot_index
            || snapshot.last_included_index > self.commit_index
        {
            return;
        }
        let Some(term) = self.term_at(snapshot.last_included_index) else {
            return;
        };
        let mut snap = snapshot;
        snap.last_included_term = term;
        snap.config = self.config_at(snap.last_included_index);

        let drop_count = (snap.last_included_index - self.snapshot_index) as usize;
        if drop_count <= self.entries.len() {
            self.entries.drain(0..drop_count);
        } else {
            self.entries.clear();
        }
        self.snapshot_index = snap.last_included_index;
        self.snapshot_term = snap.last_included_term;
        self.snapshot_config = snap.config.clone();
        self.snapshot_data = Some(snap.data.clone());
        self.recompute_config();

        effects.push(RaftEffect::PersistSnapshot(snap));
    }

    fn on_message(
        &mut self,
        from: NodeId,
        msg: RaftMsg<C, S>,
        effects: &mut Vec<RaftEffect<C, S>>,
    ) {
        match msg {
            RaftMsg::PreVoteReq {
                next_term,
                candidate_id,
                last_log_index,
                last_log_term,
            } => self.on_pre_vote_req(
                from,
                next_term,
                candidate_id,
                last_log_index,
                last_log_term,
                effects,
            ),
            RaftMsg::PreVoteResp { term, granted } => {
                self.on_pre_vote_resp(from, term, granted, effects)
            }
            RaftMsg::VoteReq {
                term,
                candidate_id,
                last_log_index,
                last_log_term,
            } => self.on_vote_req(from, term, candidate_id, last_log_index, last_log_term, effects),
            RaftMsg::VoteResp { term, granted } => self.on_vote_resp(from, term, granted, effects),
            RaftMsg::AppendReq {
                term,
                leader_id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
            } => self.on_append_req(
                from,
                term,
                leader_id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
                effects,
            ),
            RaftMsg::AppendResp {
                term,
                success,
                match_index,
                conflict_index,
                conflict_term,
            } => self.on_append_resp(
                from,
                term,
                success,
                match_index,
                conflict_index,
                conflict_term,
                effects,
            ),
            RaftMsg::SnapshotReq {
                term,
                leader_id,
                snapshot,
            } => self.on_snapshot_req(from, term, leader_id, snapshot, effects),
            RaftMsg::SnapshotResp {
                term,
                last_included_index,
            } => self.on_snapshot_resp(from, term, last_included_index, effects),
        }
    }

    fn start_pre_vote(&mut self, effects: &mut Vec<RaftEffect<C, S>>) {
        self.role = RaftRole::PreCandidate;
        self.leader_id = None;
        self.votes_granted.clear();
        self.votes_granted.insert(self.id);
        self.reset_election_timeout();

        if self.votes_granted.len() >= self.config.quorum() {
            self.start_election(effects);
            return;
        }

        let next_term = self.current_term + 1;
        let last_log_index = self.last_log_index();
        let last_log_term = self.last_log_term();
        let voters: Vec<NodeId> = self
            .config
            .voters
            .iter()
            .copied()
            .filter(|&id| id != self.id)
            .collect();
        for peer in voters {
            effects.push(RaftEffect::Send {
                to: peer,
                msg: RaftMsg::PreVoteReq {
                    next_term,
                    candidate_id: self.id,
                    last_log_index,
                    last_log_term,
                },
            });
        }
    }

    fn start_election(&mut self, effects: &mut Vec<RaftEffect<C, S>>) {
        self.current_term += 1;
        self.voted_for = Some(self.id);
        self.role = RaftRole::Candidate;
        self.leader_id = None;
        self.votes_granted.clear();
        self.votes_granted.insert(self.id);
        self.reset_election_timeout();

        // Persist hard state BEFORE sending VoteReq!
        effects.push(RaftEffect::PersistHardState(HardState {
            current_term: self.current_term,
            voted_for: self.voted_for,
        }));

        if self.votes_granted.len() >= self.config.quorum() {
            self.become_leader(effects);
            return;
        }

        let last_log_index = self.last_log_index();
        let last_log_term = self.last_log_term();
        let voters: Vec<NodeId> = self
            .config
            .voters
            .iter()
            .copied()
            .filter(|&id| id != self.id)
            .collect();
        for peer in voters {
            effects.push(RaftEffect::Send {
                to: peer,
                msg: RaftMsg::VoteReq {
                    term: self.current_term,
                    candidate_id: self.id,
                    last_log_index,
                    last_log_term,
                },
            });
        }
    }

    fn become_leader(&mut self, effects: &mut Vec<RaftEffect<C, S>>) {
        self.role = RaftRole::Leader;
        self.leader_id = Some(self.id);
        self.heartbeat_elapsed = 0;
        self.ticks_since_leader = 0;
        self.peers.clear();
        self.sync_leader_peers();

        effects.push(RaftEffect::BecameLeader {
            term: self.current_term,
        });

        // Append a no-op entry in the new term to commit prior-term entries promptly.
        self.on_propose(LogPayload::Noop, effects);
    }

    fn step_down(&mut self, new_term: u64, effects: &mut Vec<RaftEffect<C, S>>) {
        if new_term > self.current_term {
            self.current_term = new_term;
            self.voted_for = None;
            self.leader_id = None;
            effects.push(RaftEffect::PersistHardState(HardState {
                current_term: self.current_term,
                voted_for: self.voted_for,
            }));
        }
        self.role = RaftRole::Follower;
        self.votes_granted.clear();
        self.peers.clear();
    }

    fn on_pre_vote_req(
        &mut self,
        from: NodeId,
        next_term: u64,
        _candidate_id: NodeId,
        last_log_index: u64,
        last_log_term: u64,
        effects: &mut Vec<RaftEffect<C, S>>,
    ) {
        // Reject if we currently have an active leader (prevents partitioned nodes from disrupting).
        let active_leader = self.role == RaftRole::Leader
            || (self.role == RaftRole::Follower
                && self.leader_id.is_some()
                && self.ticks_since_leader < self.cfg.election_timeout_min);

        let granted = !active_leader
            && self.config.is_voter(self.id)
            && next_term > self.current_term
            && self.is_log_up_to_date(last_log_term, last_log_index);

        effects.push(RaftEffect::Send {
            to: from,
            msg: RaftMsg::PreVoteResp {
                term: self.current_term,
                granted,
            },
        });
    }

    fn on_pre_vote_resp(
        &mut self,
        from: NodeId,
        term: u64,
        granted: bool,
        effects: &mut Vec<RaftEffect<C, S>>,
    ) {
        if term > self.current_term {
            self.step_down(term, effects);
            return;
        }
        if self.role != RaftRole::PreCandidate || !granted || !self.config.is_voter(from) {
            return;
        }
        self.votes_granted.insert(from);
        if self.votes_granted.len() >= self.config.quorum() {
            self.start_election(effects);
        }
    }

    fn on_vote_req(
        &mut self,
        from: NodeId,
        term: u64,
        candidate_id: NodeId,
        last_log_index: u64,
        last_log_term: u64,
        effects: &mut Vec<RaftEffect<C, S>>,
    ) {
        // Ignore disruptive VoteReq while we have an active leader (guards against
        // nodes without PreVote or stale messages) — except if our term is already behind
        // and we haven't heard from our leader.
        let active_leader = self.role == RaftRole::Leader
            || (self.role == RaftRole::Follower
                && self.leader_id.is_some()
                && self.ticks_since_leader < self.cfg.election_timeout_min);

        if active_leader && term <= self.current_term {
            effects.push(RaftEffect::Send {
                to: from,
                msg: RaftMsg::VoteResp {
                    term: self.current_term,
                    granted: false,
                },
            });
            return;
        }

        if term > self.current_term {
            self.step_down(term, effects);
        }

        let can_vote = term == self.current_term
            && self.config.is_voter(self.id)
            && (self.voted_for.is_none() || self.voted_for == Some(candidate_id))
            && self.is_log_up_to_date(last_log_term, last_log_index);

        if can_vote {
            self.voted_for = Some(candidate_id);
            self.election_elapsed = 0;
            // Persist BEFORE sending VoteResp!
            effects.push(RaftEffect::PersistHardState(HardState {
                current_term: self.current_term,
                voted_for: self.voted_for,
            }));
        }

        effects.push(RaftEffect::Send {
            to: from,
            msg: RaftMsg::VoteResp {
                term: self.current_term,
                granted: can_vote,
            },
        });
    }

    fn on_vote_resp(
        &mut self,
        from: NodeId,
        term: u64,
        granted: bool,
        effects: &mut Vec<RaftEffect<C, S>>,
    ) {
        if term > self.current_term {
            self.step_down(term, effects);
            return;
        }
        if self.role != RaftRole::Candidate
            || term != self.current_term
            || !granted
            || !self.config.is_voter(from)
        {
            return;
        }
        self.votes_granted.insert(from);
        if self.votes_granted.len() >= self.config.quorum() {
            self.become_leader(effects);
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn on_append_req(
        &mut self,
        from: NodeId,
        term: u64,
        leader_id: NodeId,
        prev_log_index: u64,
        prev_log_term: u64,
        entries: Vec<LogEntry<C>>,
        leader_commit: u64,
        effects: &mut Vec<RaftEffect<C, S>>,
    ) {
        if term < self.current_term {
            effects.push(RaftEffect::Send {
                to: from,
                msg: RaftMsg::AppendResp {
                    term: self.current_term,
                    success: false,
                    match_index: 0,
                    conflict_index: 0,
                    conflict_term: 0,
                },
            });
            return;
        }

        if term > self.current_term || self.role != RaftRole::Follower {
            self.step_down(term, effects);
        }
        self.leader_id = Some(leader_id);
        self.election_elapsed = 0;
        self.ticks_since_leader = 0;

        let last_new_index = prev_log_index + entries.len() as u64;

        // Handle entries that overlap our snapshot due to delayed/duplicate RPCs.
        let (effective_prev_idx, effective_prev_term, tail_entries): (u64, u64, Vec<LogEntry<C>>) =
            if prev_log_index < self.snapshot_index {
                if last_new_index <= self.snapshot_index {
                    // Entire message is already covered by our committed snapshot.
                    let new_commit = leader_commit.min(last_new_index).max(self.commit_index);
                    self.advance_follower_commit(new_commit, effects);
                    effects.push(RaftEffect::Send {
                        to: from,
                        msg: RaftMsg::AppendResp {
                            term: self.current_term,
                            success: true,
                            match_index: self.snapshot_index,
                            conflict_index: 0,
                            conflict_term: 0,
                        },
                    });
                    return;
                }
                let skip = (self.snapshot_index - prev_log_index) as usize;
                // Entry at snapshot_index is committed, so its term must match snapshot_term.
                let snap_entry_term = entries[skip - 1].term;
                (
                    self.snapshot_index,
                    snap_entry_term,
                    entries.into_iter().skip(skip).collect(),
                )
            } else {
                (prev_log_index, prev_log_term, entries)
            };

        // Check log consistency at effective_prev_idx.
        match self.term_at(effective_prev_idx) {
            Some(local_term) if local_term == effective_prev_term => {}
            Some(conflict_term) => {
                // Find first index in our log with conflict_term for fast backtracking.
                let mut conflict_index = effective_prev_idx;
                while conflict_index > self.snapshot_index + 1
                    && self.term_at(conflict_index - 1) == Some(conflict_term)
                {
                    conflict_index -= 1;
                }
                effects.push(RaftEffect::Send {
                    to: from,
                    msg: RaftMsg::AppendResp {
                        term: self.current_term,
                        success: false,
                        match_index: 0,
                        conflict_index,
                        conflict_term,
                    },
                });
                return;
            }
            None => {
                // We don't even have effective_prev_idx yet.
                effects.push(RaftEffect::Send {
                    to: from,
                    msg: RaftMsg::AppendResp {
                        term: self.current_term,
                        success: false,
                        match_index: 0,
                        conflict_index: self.last_log_index() + 1,
                        conflict_term: 0,
                    },
                });
                return;
            }
        }

        // Merge incoming entries without truncating matching suffixes on duplicate RPCs!
        let mut truncate_from: Option<u64> = None;
        let mut to_append: Vec<LogEntry<C>> = Vec::new();
        let mut config_changed = false;

        for entry in tail_entries {
            if let Some(existing) = self.entry_at(entry.index) {
                if existing.term == entry.term {
                    continue;
                }
                // Conflict: truncate from this index onward.
                let offset = (entry.index - self.snapshot_index - 1) as usize;
                self.entries.truncate(offset);
                truncate_from = Some(truncate_from.map_or(entry.index, |t| t.min(entry.index)));
                config_changed = true;
            }
            if matches!(entry.payload, LogPayload::Config(_)) {
                config_changed = true;
            }
            self.entries.push(entry.clone());
            to_append.push(entry);
        }

        if config_changed {
            self.recompute_config();
        }
        if let Some(idx) = truncate_from {
            effects.push(RaftEffect::TruncateEntriesFrom(idx));
        }
        if !to_append.is_empty() {
            effects.push(RaftEffect::PersistEntries(to_append));
        }

        // Advance commit_index ONLY up to last_new_index (verified to match leader).
        if leader_commit > self.commit_index {
            let new_commit = leader_commit.min(last_new_index);
            self.advance_follower_commit(new_commit, effects);
        }

        effects.push(RaftEffect::Send {
            to: from,
            msg: RaftMsg::AppendResp {
                term: self.current_term,
                success: true,
                match_index: last_new_index,
                conflict_index: 0,
                conflict_term: 0,
            },
        });
    }

    #[allow(clippy::too_many_arguments)]
    fn on_append_resp(
        &mut self,
        from: NodeId,
        term: u64,
        success: bool,
        match_index: u64,
        conflict_index: u64,
        conflict_term: u64,
        effects: &mut Vec<RaftEffect<C, S>>,
    ) {
        if term > self.current_term {
            self.step_down(term, effects);
            return;
        }
        if self.role != RaftRole::Leader || term != self.current_term {
            return;
        }
        let last_idx = self.last_log_index();
        let Some(peer) = self.peers.get_mut(&from) else {
            return;
        };

        if success {
            if match_index > peer.match_index {
                peer.match_index = match_index;
            }
            peer.next_index = peer.next_index.max(peer.match_index + 1);
            let need_more = peer.next_index <= last_idx;
            self.advance_leader_commit(effects);
            if need_more && self.role == RaftRole::Leader {
                self.send_append_or_snapshot(from, effects);
            }
        } else {
            // Fast backtrack using conflict hint.
            let next = if conflict_term > 0 {
                // Find last index in our log with conflict_term.
                self.entries
                    .iter()
                    .rev()
                    .find(|e| e.term == conflict_term)
                    .map(|e| e.index + 1)
                    .unwrap_or(conflict_index)
            } else if conflict_index > 0 {
                conflict_index
            } else {
                peer.next_index.saturating_sub(1)
            };
            peer.next_index = next.max(1).min(last_idx + 1);
            self.send_append_or_snapshot(from, effects);
        }
    }

    fn on_snapshot_req(
        &mut self,
        from: NodeId,
        term: u64,
        leader_id: NodeId,
        snapshot: Snapshot<S>,
        effects: &mut Vec<RaftEffect<C, S>>,
    ) {
        if term < self.current_term {
            effects.push(RaftEffect::Send {
                to: from,
                msg: RaftMsg::SnapshotResp {
                    term: self.current_term,
                    last_included_index: self.snapshot_index,
                },
            });
            return;
        }

        if term > self.current_term || self.role != RaftRole::Follower {
            self.step_down(term, effects);
        }
        self.leader_id = Some(leader_id);
        self.election_elapsed = 0;
        self.ticks_since_leader = 0;

        // Never regress commit_index on a stale duplicate snapshot!
        if snapshot.last_included_index <= self.commit_index {
            effects.push(RaftEffect::Send {
                to: from,
                msg: RaftMsg::SnapshotResp {
                    term: self.current_term,
                    last_included_index: self.commit_index,
                },
            });
            return;
        }

        // Retain suffix only if we already have an entry at last_included_index with matching term.
        let retain_suffix = self.term_at(snapshot.last_included_index)
            == Some(snapshot.last_included_term);
        if retain_suffix {
            let drop_count = (snapshot.last_included_index - self.snapshot_index) as usize;
            if drop_count <= self.entries.len() {
                self.entries.drain(0..drop_count);
            } else {
                self.entries.clear();
            }
        } else {
            self.entries.clear();
        }

        self.snapshot_index = snapshot.last_included_index;
        self.snapshot_term = snapshot.last_included_term;
        self.snapshot_config = snapshot.config.clone();
        self.snapshot_data = Some(snapshot.data.clone());
        self.commit_index = self.commit_index.max(snapshot.last_included_index);
        self.last_applied = self.last_applied.max(snapshot.last_included_index);
        self.recompute_config();

        // Persist snapshot BEFORE sending response!
        effects.push(RaftEffect::PersistSnapshot(snapshot.clone()));
        effects.push(RaftEffect::ApplySnapshot(snapshot));
        effects.push(RaftEffect::Send {
            to: from,
            msg: RaftMsg::SnapshotResp {
                term: self.current_term,
                last_included_index: self.snapshot_index,
            },
        });
    }

    fn on_snapshot_resp(
        &mut self,
        from: NodeId,
        term: u64,
        last_included_index: u64,
        effects: &mut Vec<RaftEffect<C, S>>,
    ) {
        if term > self.current_term {
            self.step_down(term, effects);
            return;
        }
        if self.role != RaftRole::Leader || term != self.current_term {
            return;
        }
        let last_idx = self.last_log_index();
        let need_more = if let Some(peer) = self.peers.get_mut(&from) {
            peer.snapshot_inflight = false;
            if last_included_index > peer.match_index {
                peer.match_index = last_included_index;
            }
            peer.next_index = peer.next_index.max(last_included_index + 1);
            peer.next_index <= last_idx
        } else {
            return;
        };
        self.advance_leader_commit(effects);
        if self.role == RaftRole::Leader && need_more {
            self.send_append_or_snapshot(from, effects);
        }
    }

    fn advance_leader_commit(&mut self, effects: &mut Vec<RaftEffect<C, S>>) {
        if self.role != RaftRole::Leader {
            return;
        }
        // Only voters count toward commit quorum!
        let mut voter_matches: Vec<u64> = self
            .config
            .voters
            .iter()
            .map(|&id| {
                if id == self.id {
                    self.last_log_index()
                } else {
                    self.peers.get(&id).map_or(0, |p| p.match_index)
                }
            })
            .collect();

        if voter_matches.is_empty() {
            return;
        }
        voter_matches.sort_unstable();
        // Quorum-th highest match index.
        let quorum = self.config.quorum();
        let quorum_match = voter_matches[voter_matches.len() - quorum];

        // Figure 2 safety rule: ONLY commit entries from the current term!
        if quorum_match > self.commit_index && self.term_at(quorum_match) == Some(self.current_term)
        {
            self.commit_index = quorum_match;
            self.emit_committed(effects);

            // If we removed ourselves from voters and that config change just committed, step down!
            if !self.config.is_voter(self.id) && !self.has_pending_config_change() {
                self.role = RaftRole::Follower;
                self.leader_id = None;
                self.peers.clear();
            }
        }
    }

    fn advance_follower_commit(&mut self, new_commit: u64, effects: &mut Vec<RaftEffect<C, S>>) {
        if new_commit > self.commit_index {
            self.commit_index = new_commit;
            self.emit_committed(effects);
        }
    }

    fn emit_committed(&mut self, effects: &mut Vec<RaftEffect<C, S>>) {
        if self.commit_index <= self.last_applied {
            return;
        }
        let mut to_apply = Vec::new();
        for idx in (self.last_applied + 1)..=self.commit_index {
            if let Some(entry) = self.entry_at(idx) {
                to_apply.push(entry.clone());
            }
        }
        self.last_applied = self.commit_index;
        if !to_apply.is_empty() {
            effects.push(RaftEffect::ApplyEntries(to_apply));
        }
    }

    fn broadcast_append(&mut self, effects: &mut Vec<RaftEffect<C, S>>) {
        let peer_ids: Vec<NodeId> = self.config.all_peers(self.id).collect();
        for peer_id in peer_ids {
            self.send_append_or_snapshot(peer_id, effects);
        }
    }

    fn send_append_or_snapshot(&mut self, peer_id: NodeId, effects: &mut Vec<RaftEffect<C, S>>) {
        let default_next = self.last_log_index() + 1;
        let next_idx = self
            .peers
            .entry(peer_id)
            .or_insert(PeerProgress {
                next_index: default_next,
                match_index: 0,
                snapshot_inflight: false,
            })
            .next_index;

        if next_idx <= self.snapshot_index {
            if let Some(data) = self.snapshot_data.clone() {
                if let Some(p) = self.peers.get_mut(&peer_id) {
                    p.snapshot_inflight = true;
                }
                effects.push(RaftEffect::Send {
                    to: peer_id,
                    msg: RaftMsg::SnapshotReq {
                        term: self.current_term,
                        leader_id: self.id,
                        snapshot: Snapshot {
                            last_included_index: self.snapshot_index,
                            last_included_term: self.snapshot_term,
                            config: self.snapshot_config.clone(),
                            data,
                        },
                    },
                });
            }
            return;
        }

        let prev_log_index = next_idx - 1;
        let prev_log_term = self.term_at(prev_log_index).unwrap_or(0);
        let start_offset = (next_idx - self.snapshot_index - 1) as usize;
        let entries: Vec<LogEntry<C>> = self
            .entries
            .iter()
            .skip(start_offset)
            .take(self.cfg.max_entries_per_append)
            .cloned()
            .collect();

        effects.push(RaftEffect::Send {
            to: peer_id,
            msg: RaftMsg::AppendReq {
                term: self.current_term,
                leader_id: self.id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit: self.commit_index,
            },
        });
    }

    fn sync_leader_peers(&mut self) {
        let active: BTreeSet<NodeId> = self.config.all_peers(self.id).collect();
        self.peers.retain(|id, _| active.contains(id));
        let next_idx = self.last_log_index() + 1;
        for id in active {
            self.peers.entry(id).or_insert(PeerProgress {
                next_index: next_idx,
                match_index: 0,
                snapshot_inflight: false,
            });
        }
    }

    fn is_log_up_to_date(&self, last_log_term: u64, last_log_index: u64) -> bool {
        (last_log_term, last_log_index) >= (self.last_log_term(), self.last_log_index())
    }

    fn recompute_config(&mut self) {
        let mut cfg = self.snapshot_config.clone();
        for entry in &self.entries {
            if let LogPayload::Config(change) = &entry.payload {
                cfg.apply_change(change);
            }
        }
        self.config = cfg;
    }

    fn config_at(&self, up_to_index: u64) -> MembershipConfig {
        let mut cfg = self.snapshot_config.clone();
        for entry in &self.entries {
            if entry.index > up_to_index {
                break;
            }
            if let LogPayload::Config(change) = &entry.payload {
                cfg.apply_change(change);
            }
        }
        cfg
    }

    fn reset_election_timeout(&mut self) {
        self.election_elapsed = 0;
        let span = self
            .cfg
            .election_timeout_max
            .saturating_sub(self.cfg.election_timeout_min)
            .max(1);
        self.rng_state = self
            .rng_state
            .wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.rng_state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^= z >> 31;
        self.election_timeout = self.cfg.election_timeout_min + (z % span);
    }
}
