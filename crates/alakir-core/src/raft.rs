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

#[derive(Debug, Clone, Default, PartialEq, Eq)]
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
pub struct VoteReq {
    pub pre: bool,
    pub term: u64,
    pub candidate_id: NodeId,
    pub last_log_index: u64,
    pub last_log_term: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct VoteResp {
    pub pre: bool,
    pub term: u64,
    pub granted: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct AppendReq<C> {
    pub term: u64,
    pub leader_id: NodeId,
    pub prev_log_index: u64,
    pub prev_log_term: u64,
    pub entries: Vec<LogEntry<C>>,
    pub leader_commit: u64,
    #[cfg_attr(feature = "serde", serde(default))]
    pub read_round: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct AppendResp {
    pub term: u64,
    pub success: bool,
    pub match_index: u64,
    /// Hint for fast log backtracking on rejection.
    pub conflict_index: u64,
    pub conflict_term: u64,
    #[cfg_attr(feature = "serde", serde(default))]
    pub read_round: u64,
}

impl AppendResp {
    fn ok(term: u64, match_index: u64, read_round: u64) -> Self {
        Self {
            term,
            success: true,
            match_index,
            conflict_index: 0,
            conflict_term: 0,
            read_round,
        }
    }

    fn reject(term: u64, conflict_index: u64, conflict_term: u64, read_round: u64) -> Self {
        Self {
            term,
            success: false,
            match_index: 0,
            conflict_index,
            conflict_term,
            read_round,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct SnapshotReq<S> {
    pub term: u64,
    pub leader_id: NodeId,
    pub snapshot: Snapshot<S>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct SnapshotResp {
    pub term: u64,
    pub last_included_index: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum RaftMsg<C, S> {
    VoteReq(VoteReq),
    VoteResp(VoteResp),
    AppendReq(AppendReq<C>),
    AppendResp(AppendResp),
    SnapshotReq(SnapshotReq<S>),
    SnapshotResp(SnapshotResp),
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
    /// Request a linearizable ReadIndex barrier (Ongaro §8) identified by `read_id`.
    ReadIndex(u64),
}

/// Durable storage mutations emitted by Raft before any dependent network sends.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PersistEffect<C, S> {
    HardState(HardState),
    TruncateEntriesFrom(u64),
    Entries(Vec<LogEntry<C>>),
    Snapshot(Snapshot<S>),
}

/// Ordered side-effects produced by `RaftNode::step`.
///
/// The runtime MUST execute effects in order: persistence effects are always
/// emitted before any `Send` that depends on them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RaftEffect<C, S> {
    Persist(PersistEffect<C, S>),
    Send {
        to: NodeId,
        msg: RaftMsg<C, S>,
    },
    ApplyEntries(Vec<LogEntry<C>>),
    ApplySnapshot(Snapshot<S>),
    BecameLeader {
        term: u64,
    },
    /// Quorum heartbeat confirmed leadership; safe to serve linearizable read once `applied >= read_index`.
    ReadReady {
        read_id: u64,
        read_index: u64,
    },
}

#[derive(Debug, Clone)]
struct PendingRead {
    read_id: u64,
    round: u64,
    read_index: u64,
    acked: BTreeSet<NodeId>,
}

#[derive(Debug, Clone)]
struct PeerProgress {
    next_index: u64,
    match_index: u64,
    /// Ticks remaining before re-sending an unacked non-empty `AppendReq` payload.
    /// While > 0, heartbeat ticks send lightweight empty heartbeats so followers reset their
    /// election timer without the leader re-serializing multi-MiB WAL batches every 100ms.
    inflight_cooldown: u8,
    /// Last log index sent in the in-flight non-empty `AppendReq`.
    inflight_last_index: u64,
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
    read_round: u64,
    pending_reads: Vec<PendingRead>,
}

impl<C: Clone, S: Clone> RaftNode<C, S> {
    pub fn new(id: NodeId, cfg: RaftConfig, initial_config: MembershipConfig, seed: u64) -> Self {
        Self::from_persisted(
            id,
            cfg,
            initial_config,
            HardState::default(),
            None,
            Vec::new(),
            seed,
        )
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
            Some(s) => (
                s.last_included_index,
                s.last_included_term,
                s.config,
                Some(s.data),
            ),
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
            read_round: 0,
            pending_reads: Vec::new(),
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

    pub fn leader_id(&self) -> Option<NodeId> {
        self.leader_id
    }

    pub fn config(&self) -> &MembershipConfig {
        &self.config
    }

    pub fn snapshot_index(&self) -> u64 {
        self.snapshot_index
    }

    pub fn commit_index(&self) -> u64 {
        self.commit_index
    }

    /// True if this node is Leader and has committed at least one entry in `current_term`
    /// (Ongaro §8 prerequisite for serving linearizable ReadIndex queries).
    pub fn can_serve_linearizable_read(&self) -> bool {
        self.role == RaftRole::Leader
            && self.commit_index > 0
            && self.term_at(self.commit_index) == Some(self.current_term)
    }

    pub fn last_log_index(&self) -> u64 {
        self.entries.last().map_or(self.snapshot_index, |e| e.index)
    }

    pub fn last_log_term(&self) -> u64 {
        self.entries.last().map_or(self.snapshot_term, |e| e.term)
    }

    pub fn term_at(&self, index: u64) -> Option<u64> {
        if index == 0 {
            return Some(0);
        }
        if index == self.snapshot_index {
            return Some(self.snapshot_term);
        }
        self.entry_at(index).map(|e| e.term)
    }

    pub fn entry_at(&self, index: u64) -> Option<&LogEntry<C>> {
        if index <= self.snapshot_index {
            return None;
        }
        self.entries.get((index - self.snapshot_index - 1) as usize)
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
            RaftEvent::ReadIndex(read_id) => self.on_read_index(read_id, &mut effects),
        }
        effects
    }

    fn on_tick(&mut self, effects: &mut Vec<RaftEffect<C, S>>) {
        if self.role == RaftRole::Leader {
            self.ticks_since_leader = 0;
            for peer in self.peers.values_mut() {
                peer.inflight_cooldown = peer.inflight_cooldown.saturating_sub(1);
            }
            self.heartbeat_elapsed += 1;
            if self.heartbeat_elapsed >= self.cfg.heartbeat_interval {
                self.heartbeat_elapsed = 0;
                self.broadcast_heartbeat(effects);
            }
            return;
        }
        self.ticks_since_leader = self.ticks_since_leader.saturating_add(1);
        // Learners never start elections.
        if !self.config.is_voter(self.id) {
            return;
        }
        self.election_elapsed += 1;
        if self.election_elapsed >= self.election_timeout {
            self.start_campaign(true, effects);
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
        effects.push(RaftEffect::Persist(PersistEffect::Entries(vec![entry])));

        // Single-node cluster can commit immediately.
        self.advance_leader_commit(effects);
        self.broadcast_append(effects);
    }

    fn on_compact_log(&mut self, mut snap: Snapshot<S>, effects: &mut Vec<RaftEffect<C, S>>) {
        if snap.last_included_index <= self.snapshot_index
            || snap.last_included_index > self.commit_index
        {
            return;
        }
        let Some(term) = self.term_at(snap.last_included_index) else {
            return;
        };
        snap.last_included_term = term;
        snap.config = self.config_at(snap.last_included_index);
        self.install_snapshot(&snap);
        effects.push(RaftEffect::Persist(PersistEffect::Snapshot(snap)));
    }

    fn on_message(
        &mut self,
        from: NodeId,
        msg: RaftMsg<C, S>,
        effects: &mut Vec<RaftEffect<C, S>>,
    ) {
        match msg {
            RaftMsg::VoteReq(req) => self.on_vote_req(from, req, effects),
            RaftMsg::VoteResp(resp) => self.on_vote_resp(from, resp, effects),
            RaftMsg::AppendReq(req) => self.on_append_req(from, req, effects),
            RaftMsg::AppendResp(resp) => self.on_append_resp(from, resp, effects),
            RaftMsg::SnapshotReq(req) => self.on_snapshot_req(from, req, effects),
            RaftMsg::SnapshotResp(resp) => self.on_snapshot_resp(from, resp, effects),
        }
    }

    fn send(effects: &mut Vec<RaftEffect<C, S>>, to: NodeId, msg: RaftMsg<C, S>) {
        effects.push(RaftEffect::Send { to, msg });
    }

    fn has_active_leader(&self) -> bool {
        self.role == RaftRole::Leader
            || (self.role == RaftRole::Follower
                && self.leader_id.is_some()
                && self.ticks_since_leader < self.cfg.election_timeout_min)
    }

    fn persist_hard_state(&self, effects: &mut Vec<RaftEffect<C, S>>) {
        effects.push(RaftEffect::Persist(PersistEffect::HardState(HardState {
            current_term: self.current_term,
            voted_for: self.voted_for,
        })));
    }

    fn accept_leader(&mut self, term: u64, leader_id: NodeId, effects: &mut Vec<RaftEffect<C, S>>) {
        if term > self.current_term || self.role != RaftRole::Follower {
            self.step_down(term, effects);
        }
        self.leader_id = Some(leader_id);
        self.election_elapsed = 0;
        self.ticks_since_leader = 0;
    }

    fn install_snapshot(&mut self, snap: &Snapshot<S>) {
        if self.term_at(snap.last_included_index) == Some(snap.last_included_term) {
            let drop_count = (snap.last_included_index - self.snapshot_index) as usize;
            if drop_count <= self.entries.len() {
                self.entries.drain(0..drop_count);
            } else {
                self.entries.clear();
            }
        } else {
            self.entries.clear();
        }
        self.snapshot_index = snap.last_included_index;
        self.snapshot_term = snap.last_included_term;
        self.snapshot_config = snap.config.clone();
        self.snapshot_data = Some(snap.data.clone());
        self.recompute_config();
    }

    fn start_campaign(&mut self, pre: bool, effects: &mut Vec<RaftEffect<C, S>>) {
        if !pre {
            self.current_term += 1;
            self.voted_for = Some(self.id);
        }
        self.role = if pre {
            RaftRole::PreCandidate
        } else {
            RaftRole::Candidate
        };
        self.leader_id = None;
        self.votes_granted.clear();
        self.votes_granted.insert(self.id);
        self.reset_election_timeout();

        // Persist hard state BEFORE sending VoteReq!
        if !pre {
            self.persist_hard_state(effects);
        }

        if self.votes_granted.len() >= self.config.quorum() {
            if pre {
                self.start_campaign(false, effects);
            } else {
                self.become_leader(effects);
            }
            return;
        }

        let req = VoteReq {
            pre,
            term: self.current_term + u64::from(pre),
            candidate_id: self.id,
            last_log_index: self.last_log_index(),
            last_log_term: self.last_log_term(),
        };
        let voters: Vec<NodeId> = self
            .config
            .voters
            .iter()
            .copied()
            .filter(|&id| id != self.id)
            .collect();
        for peer in voters {
            Self::send(effects, peer, RaftMsg::VoteReq(req.clone()));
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
            self.persist_hard_state(effects);
        }
        self.role = RaftRole::Follower;
        self.votes_granted.clear();
        self.peers.clear();
        self.pending_reads.clear();
    }

    fn on_read_index(&mut self, read_id: u64, effects: &mut Vec<RaftEffect<C, S>>) {
        if !self.can_serve_linearizable_read() {
            return;
        }
        let read_index = self.commit_index;
        if self.config.quorum() <= 1 {
            effects.push(RaftEffect::ReadReady {
                read_id,
                read_index,
            });
            return;
        }
        self.read_round = self.read_round.saturating_add(1);
        let mut acked = BTreeSet::new();
        if self.config.is_voter(self.id) {
            acked.insert(self.id);
        }
        self.pending_reads.push(PendingRead {
            read_id,
            round: self.read_round,
            read_index,
            acked,
        });
        self.heartbeat_elapsed = 0;
        self.broadcast_append(effects);
    }

    fn ack_pending_reads(&mut self, from: NodeId, round: u64, effects: &mut Vec<RaftEffect<C, S>>) {
        if self.pending_reads.is_empty() || !self.config.is_voter(from) {
            return;
        }
        let quorum = self.config.quorum();
        let mut remaining = Vec::with_capacity(self.pending_reads.len());
        for mut pr in self.pending_reads.drain(..) {
            if round >= pr.round {
                pr.acked.insert(from);
            }
            if pr.acked.len() >= quorum {
                effects.push(RaftEffect::ReadReady {
                    read_id: pr.read_id,
                    read_index: pr.read_index,
                });
            } else {
                remaining.push(pr);
            }
        }
        self.pending_reads = remaining;
    }

    fn on_vote_req(&mut self, from: NodeId, req: VoteReq, effects: &mut Vec<RaftEffect<C, S>>) {
        let granted = if req.pre {
            // Reject PreVote while we have an active leader (prevents partitioned nodes disrupting).
            !self.has_active_leader()
                && self.config.is_voter(self.id)
                && req.term > self.current_term
                && self.is_log_up_to_date(req.last_log_term, req.last_log_index)
        } else if self.has_active_leader() && req.term <= self.current_term {
            false
        } else {
            if req.term > self.current_term {
                self.step_down(req.term, effects);
            }
            let ok = req.term == self.current_term
                && self.config.is_voter(self.id)
                && (self.voted_for.is_none() || self.voted_for == Some(req.candidate_id))
                && self.is_log_up_to_date(req.last_log_term, req.last_log_index);
            if ok {
                self.voted_for = Some(req.candidate_id);
                self.election_elapsed = 0;
                // Persist BEFORE sending VoteResp!
                self.persist_hard_state(effects);
            }
            ok
        };

        Self::send(
            effects,
            from,
            RaftMsg::VoteResp(VoteResp {
                pre: req.pre,
                term: self.current_term,
                granted,
            }),
        );
    }

    fn on_vote_resp(&mut self, from: NodeId, resp: VoteResp, effects: &mut Vec<RaftEffect<C, S>>) {
        if resp.term > self.current_term {
            self.step_down(resp.term, effects);
            return;
        }
        let expected_role = if resp.pre {
            RaftRole::PreCandidate
        } else {
            RaftRole::Candidate
        };
        if self.role != expected_role
            || (!resp.pre && resp.term != self.current_term)
            || !resp.granted
            || !self.config.is_voter(from)
        {
            return;
        }
        self.votes_granted.insert(from);
        if self.votes_granted.len() >= self.config.quorum() {
            if resp.pre {
                self.start_campaign(false, effects);
            } else {
                self.become_leader(effects);
            }
        }
    }

    fn on_append_req(
        &mut self,
        from: NodeId,
        req: AppendReq<C>,
        effects: &mut Vec<RaftEffect<C, S>>,
    ) {
        if req.term < self.current_term {
            Self::send(
                effects,
                from,
                RaftMsg::AppendResp(AppendResp::reject(self.current_term, 0, 0, req.read_round)),
            );
            return;
        }

        self.accept_leader(req.term, req.leader_id, effects);
        let last_new_index = req.prev_log_index + req.entries.len() as u64;

        // Handle entries that overlap our snapshot due to delayed/duplicate RPCs.
        let (effective_prev_idx, effective_prev_term, tail_entries) =
            if req.prev_log_index < self.snapshot_index {
                if last_new_index <= self.snapshot_index {
                    let new_commit = req.leader_commit.min(last_new_index).max(self.commit_index);
                    self.advance_follower_commit(new_commit, effects);
                    Self::send(
                        effects,
                        from,
                        RaftMsg::AppendResp(AppendResp::ok(
                            self.current_term,
                            self.snapshot_index,
                            req.read_round,
                        )),
                    );
                    return;
                }
                let skip = (self.snapshot_index - req.prev_log_index) as usize;
                let snap_entry_term = req.entries[skip - 1].term;
                (
                    self.snapshot_index,
                    snap_entry_term,
                    req.entries.into_iter().skip(skip).collect(),
                )
            } else {
                (req.prev_log_index, req.prev_log_term, req.entries)
            };

        // Check log consistency at effective_prev_idx.
        match self.term_at(effective_prev_idx) {
            Some(local_term) if local_term == effective_prev_term => {}
            Some(conflict_term) => {
                let mut conflict_index = effective_prev_idx;
                while conflict_index > self.snapshot_index + 1
                    && self.term_at(conflict_index - 1) == Some(conflict_term)
                {
                    conflict_index -= 1;
                }
                Self::send(
                    effects,
                    from,
                    RaftMsg::AppendResp(AppendResp::reject(
                        self.current_term,
                        conflict_index,
                        conflict_term,
                        req.read_round,
                    )),
                );
                return;
            }
            None => {
                Self::send(
                    effects,
                    from,
                    RaftMsg::AppendResp(AppendResp::reject(
                        self.current_term,
                        self.last_log_index() + 1,
                        0,
                        req.read_round,
                    )),
                );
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
            effects.push(RaftEffect::Persist(PersistEffect::TruncateEntriesFrom(idx)));
        }
        if !to_append.is_empty() {
            effects.push(RaftEffect::Persist(PersistEffect::Entries(to_append)));
        }

        // Advance commit_index ONLY up to last_new_index (verified to match leader).
        if req.leader_commit > self.commit_index {
            self.advance_follower_commit(req.leader_commit.min(last_new_index), effects);
        }

        Self::send(
            effects,
            from,
            RaftMsg::AppendResp(AppendResp::ok(
                self.current_term,
                last_new_index,
                req.read_round,
            )),
        );
    }

    fn on_append_resp(
        &mut self,
        from: NodeId,
        resp: AppendResp,
        effects: &mut Vec<RaftEffect<C, S>>,
    ) {
        if resp.term > self.current_term {
            self.step_down(resp.term, effects);
            return;
        }
        if self.role != RaftRole::Leader || resp.term != self.current_term {
            return;
        }
        // Any reply in `current_term` with `resp.read_round` proves peer `from` still recognizes us
        // as leader in this term (even if its log needs backtracking).
        self.ack_pending_reads(from, resp.read_round, effects);
        if resp.success {
            self.record_peer_match(from, resp.match_index, effects);
            return;
        }

        // Fast backtrack using conflict hint.
        let last_idx = self.last_log_index();
        let next = if resp.conflict_term > 0 {
            self.entries
                .iter()
                .rev()
                .find(|e| e.term == resp.conflict_term)
                .map(|e| e.index + 1)
                .unwrap_or(resp.conflict_index)
        } else if resp.conflict_index > 0 {
            resp.conflict_index
        } else if let Some(peer) = self.peers.get(&from) {
            peer.next_index.saturating_sub(1)
        } else {
            return;
        };
        if let Some(peer) = self.peers.get_mut(&from) {
            peer.next_index = next.max(1).min(last_idx + 1);
            peer.inflight_cooldown = 0;
            peer.inflight_last_index = 0;
            self.send_append_or_snapshot(from, effects);
        }
    }

    fn on_snapshot_req(
        &mut self,
        from: NodeId,
        req: SnapshotReq<S>,
        effects: &mut Vec<RaftEffect<C, S>>,
    ) {
        let reply = |effects: &mut Vec<RaftEffect<C, S>>, term, last_included_index| {
            Self::send(
                effects,
                from,
                RaftMsg::SnapshotResp(SnapshotResp {
                    term,
                    last_included_index,
                }),
            );
        };
        if req.term < self.current_term {
            reply(effects, self.current_term, self.snapshot_index);
            return;
        }

        self.accept_leader(req.term, req.leader_id, effects);

        // Never regress commit_index on a stale duplicate snapshot!
        if req.snapshot.last_included_index <= self.commit_index {
            reply(effects, self.current_term, self.commit_index);
            return;
        }

        self.install_snapshot(&req.snapshot);
        self.commit_index = self.commit_index.max(req.snapshot.last_included_index);
        self.last_applied = self.last_applied.max(req.snapshot.last_included_index);

        // Persist snapshot BEFORE sending response!
        effects.push(RaftEffect::Persist(PersistEffect::Snapshot(
            req.snapshot.clone(),
        )));
        effects.push(RaftEffect::ApplySnapshot(req.snapshot));
        reply(effects, self.current_term, self.snapshot_index);
    }

    fn on_snapshot_resp(
        &mut self,
        from: NodeId,
        resp: SnapshotResp,
        effects: &mut Vec<RaftEffect<C, S>>,
    ) {
        if resp.term > self.current_term {
            self.step_down(resp.term, effects);
            return;
        }
        if self.role != RaftRole::Leader || resp.term != self.current_term {
            return;
        }
        self.record_peer_match(from, resp.last_included_index, effects);
    }

    fn record_peer_match(
        &mut self,
        from: NodeId,
        match_index: u64,
        effects: &mut Vec<RaftEffect<C, S>>,
    ) {
        let last_idx = self.last_log_index();
        let Some(peer) = self.peers.get_mut(&from) else {
            return;
        };
        peer.match_index = peer.match_index.max(match_index);
        peer.next_index = peer.next_index.max(peer.match_index + 1);
        if peer.match_index >= peer.inflight_last_index {
            peer.inflight_cooldown = 0;
        }
        let need_more = peer.next_index <= last_idx && peer.inflight_cooldown == 0;
        self.advance_leader_commit(effects);
        if need_more && self.role == RaftRole::Leader {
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
        let to_apply: Vec<LogEntry<C>> = ((self.last_applied + 1)..=self.commit_index)
            .filter_map(|idx| self.entry_at(idx).cloned())
            .collect();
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

    fn broadcast_heartbeat(&mut self, effects: &mut Vec<RaftEffect<C, S>>) {
        let peer_ids: Vec<NodeId> = self.config.all_peers(self.id).collect();
        for peer_id in peer_ids {
            let in_flight = self
                .peers
                .get(&peer_id)
                .is_some_and(|p| p.inflight_cooldown > 0 && p.next_index > self.snapshot_index);
            if in_flight {
                let next_idx = self.peers[&peer_id].next_index;
                let prev_log_index = next_idx - 1;
                let prev_log_term = self.term_at(prev_log_index).unwrap_or(0);
                effects.push(RaftEffect::Send {
                    to: peer_id,
                    msg: RaftMsg::AppendReq(AppendReq {
                        term: self.current_term,
                        leader_id: self.id,
                        prev_log_index,
                        prev_log_term,
                        entries: Vec::new(),
                        leader_commit: self.commit_index,
                        read_round: self.read_round,
                    }),
                });
            } else {
                self.send_append_or_snapshot(peer_id, effects);
            }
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
                inflight_cooldown: 0,
                inflight_last_index: 0,
            })
            .next_index;

        if next_idx <= self.snapshot_index {
            if let Some(data) = self.snapshot_data.clone() {
                effects.push(RaftEffect::Send {
                    to: peer_id,
                    msg: RaftMsg::SnapshotReq(SnapshotReq {
                        term: self.current_term,
                        leader_id: self.id,
                        snapshot: Snapshot {
                            last_included_index: self.snapshot_index,
                            last_included_term: self.snapshot_term,
                            config: self.snapshot_config.clone(),
                            data,
                        },
                    }),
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

        if let Some(last) = entries.last()
            && let Some(peer) = self.peers.get_mut(&peer_id)
        {
            peer.inflight_cooldown = 4;
            peer.inflight_last_index = last.index;
        }

        effects.push(RaftEffect::Send {
            to: peer_id,
            msg: RaftMsg::AppendReq(AppendReq {
                term: self.current_term,
                leader_id: self.id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit: self.commit_index,
                read_round: self.read_round,
            }),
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
                inflight_cooldown: 0,
                inflight_last_index: 0,
            });
        }
    }

    fn is_log_up_to_date(&self, last_log_term: u64, last_log_index: u64) -> bool {
        (last_log_term, last_log_index) >= (self.last_log_term(), self.last_log_index())
    }

    fn recompute_config(&mut self) {
        self.config = self.config_at(u64::MAX);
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
        self.rng_state = self.rng_state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.rng_state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^= z >> 31;
        self.election_timeout = self.cfg.election_timeout_min + (z % span);
    }
}
