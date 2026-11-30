mod common;

use std::collections::{BTreeMap, BTreeSet};

use alakir_core::raft::{
    ConfigChange, HardState, LogEntry, LogPayload, MembershipConfig, RaftConfig, RaftEffect,
    RaftEvent, RaftMsg, RaftNode, RaftRole, Snapshot,
};
use alakir_core::types::NodeId;
use common::Rng;

/// Simple deterministic state machine: ordered list of applied (index, cmd_value).
type AppState = Vec<(u64, u64)>;

#[derive(Clone)]
struct DiskStore {
    hard_state: HardState,
    snapshot: Option<Snapshot<AppState>>,
    entries: Vec<LogEntry<u64>>,
}

impl DiskStore {
    fn new() -> Self {
        Self {
            hard_state: HardState {
                current_term: 0,
                voted_for: None,
            },
            snapshot: None,
            entries: Vec::new(),
        }
    }

    fn apply_persist(&mut self, effect: &RaftEffect<u64, AppState>) {
        match effect {
            RaftEffect::PersistHardState(hs) => self.hard_state = hs.clone(),
            RaftEffect::TruncateEntriesFrom(idx) => {
                self.entries.retain(|e| e.index < *idx);
            }
            RaftEffect::PersistEntries(new_entries) => {
                for e in new_entries {
                    if let Some(pos) = self.entries.iter().position(|x| x.index == e.index) {
                        self.entries[pos] = e.clone();
                    } else {
                        self.entries.push(e.clone());
                    }
                }
                self.entries.sort_by_key(|e| e.index);
            }
            RaftEffect::PersistSnapshot(snap) => {
                self.entries.retain(|e| e.index > snap.last_included_index);
                self.snapshot = Some(snap.clone());
            }
            _ => {}
        }
    }
}

struct SimNode {
    raft: RaftNode<u64, AppState>,
    disk: DiskStore,
    applied: AppState,
    applied_index: u64,
    alive: bool,
    initial_config: MembershipConfig,
}

struct InFlight {
    deliver_at: u64,
    from: NodeId,
    to: NodeId,
    msg: RaftMsg<u64, AppState>,
}

struct RaftSim {
    nodes: BTreeMap<NodeId, SimNode>,
    in_flight: Vec<InFlight>,
    /// Blocked directional links `(from, to)`.
    blocked_links: BTreeSet<(NodeId, NodeId)>,
    drop_pct: u64,
    dup_pct: u64,
    max_delay: u64,
    tick: u64,
    cfg: RaftConfig,
    rng: Rng,

    // Global safety oracle: index -> (committed_in_term, entry)
    leaders_by_term: BTreeMap<u64, NodeId>,
    committed_entries: BTreeMap<u64, (u64, LogEntry<u64>)>,
    next_cmd: u64,
    compact_every: Option<u64>,
}

impl RaftSim {
    #[allow(clippy::too_many_arguments)]
    fn new_with_cfg(
        voters: &[u64],
        learners: &[u64],
        seed: u64,
        cfg: RaftConfig,
        drop_pct: u64,
        dup_pct: u64,
        max_delay: u64,
        compact_every: Option<u64>,
    ) -> Self {
        let initial_config = MembershipConfig::with_learners(
            voters.iter().copied().map(NodeId),
            learners.iter().copied().map(NodeId),
        );
        let mut nodes = BTreeMap::new();
        for &id in voters.iter().chain(learners.iter()) {
            let nid = NodeId(id);
            nodes.insert(
                nid,
                SimNode {
                    raft: RaftNode::new(nid, cfg, initial_config.clone(), seed ^ (id * 31)),
                    disk: DiskStore::new(),
                    applied: Vec::new(),
                    applied_index: 0,
                    alive: true,
                    initial_config: initial_config.clone(),
                },
            );
        }

        Self {
            nodes,
            in_flight: Vec::new(),
            blocked_links: BTreeSet::new(),
            drop_pct,
            dup_pct,
            max_delay,
            tick: 0,
            cfg,
            rng: Rng::new(seed),
            leaders_by_term: BTreeMap::new(),
            committed_entries: BTreeMap::new(),
            next_cmd: 1,
            compact_every,
        }
    }

    fn new(
        voters: &[u64],
        learners: &[u64],
        seed: u64,
        drop_pct: u64,
        dup_pct: u64,
        max_delay: u64,
        compact_every: Option<u64>,
    ) -> Self {
        let cfg = RaftConfig {
            heartbeat_interval: 2,
            election_timeout_min: 7,
            election_timeout_max: 15,
            max_entries_per_append: 8,
        };
        Self::new_with_cfg(
            voters,
            learners,
            seed,
            cfg,
            drop_pct,
            dup_pct,
            max_delay,
            compact_every,
        )
    }

    fn add_fresh_node(&mut self, id: u64, initial_config: MembershipConfig) {
        let nid = NodeId(id);
        let seed = self.rng.next_u64();
        self.nodes.insert(
            nid,
            SimNode {
                raft: RaftNode::new(nid, self.cfg, initial_config.clone(), seed),
                disk: DiskStore::new(),
                applied: Vec::new(),
                applied_index: 0,
                alive: true,
                initial_config,
            },
        );
    }

    fn crash(&mut self, id: NodeId) {
        if let Some(n) = self.nodes.get_mut(&id) {
            n.alive = false;
        }
    }

    fn restart(&mut self, id: NodeId, wipe_disk: bool) {
        let seed = self.rng.next_u64();
        let cfg = self.cfg;
        let Some(n) = self.nodes.get_mut(&id) else {
            return;
        };
        if wipe_disk {
            n.disk = DiskStore::new();
            n.applied.clear();
            n.applied_index = 0;
            n.raft = RaftNode::new(id, cfg, n.initial_config.clone(), seed);
        } else {
            n.applied = n
                .disk
                .snapshot
                .as_ref()
                .map(|s| s.data.clone())
                .unwrap_or_default();
            n.applied_index = n
                .disk
                .snapshot
                .as_ref()
                .map_or(0, |s| s.last_included_index);
            n.raft = RaftNode::from_persisted(
                id,
                cfg,
                n.initial_config.clone(),
                n.disk.hard_state.clone(),
                n.disk.snapshot.clone(),
                n.disk.entries.clone(),
                seed,
            );
        }
        n.alive = true;
    }

    fn partition(&mut self, group_a: &[u64], group_b: &[u64]) {
        for &a in group_a {
            for &b in group_b {
                self.blocked_links.insert((NodeId(a), NodeId(b)));
                self.blocked_links.insert((NodeId(b), NodeId(a)));
            }
        }
    }

    fn heal_all(&mut self) {
        self.blocked_links.clear();
        self.drop_pct = 0;
        self.dup_pct = 0;
        self.max_delay = 1;
    }

    fn leader(&self) -> Option<NodeId> {
        self.nodes
            .values()
            .filter(|n| n.alive && n.raft.role() == RaftRole::Leader)
            .max_by_key(|n| n.raft.current_term())
            .map(|n| n.raft.id)
    }

    fn propose_to_leader(&mut self) -> Option<u64> {
        let leader = self.leader()?;
        let val = self.next_cmd;
        self.next_cmd += 1;
        self.deliver_event(leader, RaftEvent::Propose(val));
        Some(val)
    }

    fn propose_config_to_leader(&mut self, change: ConfigChange) -> bool {
        let Some(leader) = self.leader() else {
            return false;
        };
        if self.nodes[&leader].raft.has_pending_config_change() {
            return false;
        }
        self.deliver_event(leader, RaftEvent::ProposeConfig(change));
        true
    }

    fn step_tick(&mut self, ctx: &str) {
        self.tick += 1;

        // 1. Deliver due messages in randomized order.
        let mut due = Vec::new();
        let mut remaining = Vec::new();
        for m in self.in_flight.drain(..) {
            if m.deliver_at <= self.tick {
                due.push(m);
            } else {
                remaining.push(m);
            }
        }
        self.in_flight = remaining;

        // Shuffle due messages deterministically.
        for i in (1..due.len()).rev() {
            let j = self.rng.range(0, (i + 1) as u64) as usize;
            due.swap(i, j);
        }

        for msg in due {
            if self.blocked_links.contains(&(msg.from, msg.to)) {
                continue;
            }
            if !self.nodes.get(&msg.to).is_some_and(|n| n.alive) {
                continue;
            }
            self.deliver_event(
                msg.to,
                RaftEvent::Message {
                    from: msg.from,
                    msg: msg.msg,
                },
            );
            self.check_invariants(ctx);
        }

        // 2. Tick all alive nodes.
        let ids: Vec<NodeId> = self.nodes.keys().copied().collect();
        for id in ids {
            if self.nodes[&id].alive {
                self.deliver_event(id, RaftEvent::Tick);
            }
        }

        // 3. Optional periodic log compaction on alive nodes.
        if let Some(every) = self.compact_every {
            let ids: Vec<NodeId> = self.nodes.keys().copied().collect();
            for id in ids {
                let compact_snap = {
                    let n = &self.nodes[&id];
                    if n.alive
                        && n.applied_index > n.raft.snapshot_index()
                        && n.applied_index - n.raft.snapshot_index() >= every
                    {
                        Some(Snapshot {
                            last_included_index: n.applied_index,
                            last_included_term: 0, // filled by RaftNode::on_compact_log
                            config: n.raft.config().clone(),
                            data: n.applied.clone(),
                        })
                    } else {
                        None
                    }
                };
                if let Some(snap) = compact_snap {
                    self.deliver_event(id, RaftEvent::CompactLog(snap));
                }
            }
        }

        self.check_invariants(ctx);
    }

    fn deliver_event(&mut self, id: NodeId, event: RaftEvent<u64, AppState>) {
        let effects = {
            let Some(node) = self.nodes.get_mut(&id) else {
                return;
            };
            if !node.alive {
                return;
            }
            node.raft.step(event)
        };

        // Verify persist-before-send ordering invariant inside every step() output!
        let mut seen_send = false;
        for eff in &effects {
            match eff {
                RaftEffect::Send { .. } => seen_send = true,
                RaftEffect::PersistHardState(_)
                | RaftEffect::PersistEntries(_)
                | RaftEffect::TruncateEntriesFrom(_)
                | RaftEffect::PersistSnapshot(_) => {
                    assert!(
                        !seen_send,
                        "node {:?} emitted Persist after Send in same step: {:?}",
                        id, eff
                    );
                }
                _ => {}
            }
        }

        for eff in effects {
            match eff {
                RaftEffect::PersistHardState(_)
                | RaftEffect::TruncateEntriesFrom(_)
                | RaftEffect::PersistEntries(_)
                | RaftEffect::PersistSnapshot(_) => {
                    self.nodes.get_mut(&id).unwrap().disk.apply_persist(&eff);
                }
                RaftEffect::Send { to, msg } => {
                    if self.blocked_links.contains(&(id, to)) {
                        continue;
                    }
                    if self.drop_pct > 0 && self.rng.chance(self.drop_pct, 100) {
                        continue;
                    }
                    let delay = if self.max_delay == 0 {
                        1
                    } else {
                        self.rng.range(1, self.max_delay + 1)
                    };
                    self.in_flight.push(InFlight {
                        deliver_at: self.tick + delay,
                        from: id,
                        to,
                        msg: msg.clone(),
                    });
                    if self.dup_pct > 0 && self.rng.chance(self.dup_pct, 100) {
                        let delay2 = self.rng.range(1, self.max_delay.max(2) + 3);
                        self.in_flight.push(InFlight {
                            deliver_at: self.tick + delay2,
                            from: id,
                            to,
                            msg,
                        });
                    }
                }
                RaftEffect::ApplyEntries(entries) => {
                    let node = self.nodes.get_mut(&id).unwrap();
                    let cur_term = node.raft.current_term();
                    for entry in entries {
                        // State Machine Safety oracle!
                        if let Some((prev_commit_term, prev)) =
                            self.committed_entries.get_mut(&entry.index)
                        {
                            assert_eq!(
                                prev, &entry,
                                "STATE MACHINE SAFETY VIOLATION at index {}: {:?} vs {:?}",
                                entry.index, prev, entry
                            );
                            *prev_commit_term = (*prev_commit_term).min(cur_term);
                        } else {
                            self.committed_entries
                                .insert(entry.index, (cur_term, entry.clone()));
                        }
                        if entry.index > node.applied_index {
                            if let LogPayload::Command(v) = entry.payload {
                                node.applied.push((entry.index, v));
                            }
                            node.applied_index = entry.index;
                        }
                    }
                }
                RaftEffect::ApplySnapshot(snap) => {
                    let node = self.nodes.get_mut(&id).unwrap();
                    if snap.last_included_index > node.applied_index {
                        node.applied = snap.data;
                        node.applied_index = snap.last_included_index;
                    }
                }
                RaftEffect::BecameLeader { term } => {
                    if let Some(&prev_leader) = self.leaders_by_term.get(&term) {
                        assert_eq!(
                            prev_leader, id,
                            "ELECTION SAFETY VIOLATION: term {term} had leaders {:?} and {:?}",
                            prev_leader, id
                        );
                    } else {
                        self.leaders_by_term.insert(term, id);
                    }
                }
            }
        }
    }

    fn check_invariants(&mut self, ctx: &str) {
        // 1. Election safety & Learner never votes/leads.
        for (&id, n) in &self.nodes {
            if !n.alive {
                continue;
            }
            if n.raft.role() == RaftRole::Leader {
                let term = n.raft.current_term();
                if let Some(&prev) = self.leaders_by_term.get(&term) {
                    assert_eq!(
                        prev, id,
                        "[{ctx}] ELECTION SAFETY: term {term} leaders {:?} & {:?}",
                        prev, id
                    );
                } else {
                    self.leaders_by_term.insert(term, id);
                }

                // 2. Leader Completeness (Ongaro Fig. 3): every entry committed in a term
                //    `commit_term <= leader.term` MUST be present in this leader's log (or snapshot).
                for (&idx, (commit_term, committed)) in &self.committed_entries {
                    if *commit_term <= term && idx > n.raft.snapshot_index() {
                        assert_eq!(
                            n.raft.entry_at(idx),
                            Some(committed),
                            "[{ctx}] LEADER COMPLETENESS VIOLATION: leader {:?} term {} missing idx {} committed in term {} ({:?}); got {:?}",
                            id,
                            term,
                            idx,
                            commit_term,
                            committed,
                            n.raft.entry_at(idx)
                        );
                    }
                }
            }

            // Learners must never become PreCandidate / Candidate / Leader.
            if !n.raft.config().is_voter(id) && n.raft.role() != RaftRole::Follower {
                // Only exception: a leader that just proposed removing itself hasn't committed yet.
                assert!(
                    n.raft.role() == RaftRole::Leader && n.raft.has_pending_config_change(),
                    "[{ctx}] LEARNER {:?} entered role {:?}",
                    id,
                    n.raft.role()
                );
            }
        }

        // 3. Log Matching across all pairs of alive nodes.
        let ids: Vec<NodeId> = self.nodes.keys().copied().collect();
        for i in 0..ids.len() {
            for j in (i + 1)..ids.len() {
                let a = &self.nodes[&ids[i]];
                let b = &self.nodes[&ids[j]];
                if !a.alive || !b.alive {
                    continue;
                }
                let lo = a.raft.snapshot_index().max(b.raft.snapshot_index()) + 1;
                let hi = a.raft.last_log_index().min(b.raft.last_log_index());
                if lo > hi {
                    continue;
                }
                // Walk backwards from hi; once two entries share the same term, ALL prior entries
                // down to lo MUST be identical!
                let mut matched = false;
                for idx in (lo..=hi).rev() {
                    let ea = a.raft.entry_at(idx).unwrap();
                    let eb = b.raft.entry_at(idx).unwrap();
                    if matched {
                        assert_eq!(
                            ea, eb,
                            "[{ctx}] LOG MATCHING VIOLATION between {:?} and {:?} at idx {}",
                            ids[i], ids[j], idx
                        );
                    } else if ea.term == eb.term {
                        assert_eq!(
                            ea, eb,
                            "[{ctx}] LOG MATCHING VIOLATION (same term, diff payload) at idx {}",
                            idx
                        );
                        matched = true;
                    }
                }
            }
        }
    }
}

#[test]
fn test_raft_single_node_bootstrap_and_restart() {
    let mut sim = RaftSim::new(&[1], &[], 1, 0, 0, 1, Some(3));
    for _ in 0..20 {
        sim.step_tick("single-node init");
    }
    assert_eq!(sim.leader(), Some(NodeId(1)));

    for _ in 0..10 {
        assert!(sim.propose_to_leader().is_some());
        sim.step_tick("single-node propose");
    }
    assert_eq!(sim.nodes[&NodeId(1)].applied.len(), 10);
    assert!(sim.nodes[&NodeId(1)].raft.snapshot_index() >= 6);

    // Crash and restart from disk!
    sim.crash(NodeId(1));
    sim.restart(NodeId(1), false);
    for _ in 0..25 {
        sim.step_tick("single-node restart");
    }
    assert_eq!(sim.leader(), Some(NodeId(1)));
    assert!(sim.propose_to_leader().is_some());
    sim.step_tick("single-node post-restart");
    assert_eq!(sim.nodes[&NodeId(1)].applied.len(), 11);
}

#[test]
fn pbt_raft_3_and_5_node_chaos() {
    for seed in 0..500u64 {
        let is_five = seed % 2 == 1;
        let voters: &[u64] = if is_five { &[1, 2, 3, 4, 5] } else { &[1, 2, 3] };
        let learners: &[u64] = if is_five { &[6] } else { &[4] };
        let compact_every = if seed % 3 == 0 { Some(6) } else { None };

        let mut sim = RaftSim::new(voters, learners, seed, 12, 10, 4, compact_every);
        let ctx = format!("chaos seed={seed} voters={}", voters.len());

        // Phase 1: 180 ticks of heavy faults: partitions, crashes, restarts, proposals.
        for t in 0..180u64 {
            if t % 5 == 0 {
                sim.propose_to_leader();
            }
            if t % 35 == 10 {
                // Partition: isolate 1 or 2 nodes (leaving a majority).
                sim.blocked_links.clear();
                if is_five {
                    let isolated_a = sim.rng.range(1, 6);
                    let isolated_b = ((isolated_a) % 5) + 1;
                    let mut rest = Vec::new();
                    for &v in voters.iter().chain(learners.iter()) {
                        if v != isolated_a && v != isolated_b {
                            rest.push(v);
                        }
                    }
                    sim.partition(&[isolated_a, isolated_b], &rest);
                } else {
                    let isolated = sim.rng.range(1, 4);
                    let rest: Vec<u64> = voters
                        .iter()
                        .chain(learners.iter())
                        .copied()
                        .filter(|&v| v != isolated)
                        .collect();
                    sim.partition(&[isolated], &rest);
                }
            }
            if t % 35 == 25 {
                sim.blocked_links.clear();
            }
            if t % 40 == 15 {
                // Crash and immediately restart a random voter from disk.
                let victim = NodeId(sim.rng.range(1, (voters.len() + 1) as u64));
                sim.crash(victim);
                sim.restart(victim, false);
            }
            sim.step_tick(&ctx);
        }

        // Phase 2: Heal network & revive all nodes -> verify liveness & full convergence!
        sim.heal_all();
        for &id in voters.iter().chain(learners.iter()) {
            if !sim.nodes[&NodeId(id)].alive {
                sim.restart(NodeId(id), false);
            }
        }
        for _ in 0..60 {
            sim.step_tick(&ctx);
        }

        let leader = sim
            .leader()
            .unwrap_or_else(|| panic!("[{ctx}] failed to elect leader after heal"));
        let final_cmd = sim.propose_to_leader().unwrap();
        for _ in 0..40 {
            sim.step_tick(&ctx);
        }

        // Every single node (voters AND learners) must have identical applied state including final_cmd!
        let expected = sim.nodes[&leader].applied.clone();
        assert!(
            expected.iter().any(|&(_, v)| v == final_cmd),
            "[{ctx}] final command {final_cmd} not committed after heal"
        );
        for (&id, n) in &sim.nodes {
            assert_eq!(
                n.applied, expected,
                "[{ctx}] node {:?} diverged from leader {:?} after heal",
                id, leader
            );
        }
    }
}

#[test]
fn pbt_raft_prevote_no_term_inflation() {
    for seed in 0..50u64 {
        let mut sim = RaftSim::new(&[1, 2, 3], &[], seed ^ 0x1234, 0, 0, 1, None);
        for _ in 0..40 {
            sim.step_tick("prevote init");
        }
        let initial_leader = sim.leader().expect("leader elected");
        let initial_term = sim.nodes[&initial_leader].raft.current_term();

        // Pick a follower and partition it away from the rest.
        let follower = [1u64, 2, 3]
            .into_iter()
            .find(|&id| NodeId(id) != initial_leader)
            .unwrap();
        let majority: Vec<u64> = [1u64, 2, 3]
            .into_iter()
            .filter(|&id| id != follower)
            .collect();
        sim.partition(&[follower], &majority);

        // Run for 120 ticks while majority keeps committing commands.
        for t in 0..120 {
            if t % 10 == 0 {
                sim.propose_to_leader();
            }
            sim.step_tick("prevote partitioned");
        }

        // Partitioned follower MUST NOT have inflated its current_term!
        assert_eq!(
            sim.nodes[&NodeId(follower)].raft.current_term(),
            initial_term,
            "seed={seed}: PreVote failed — partitioned follower inflated term!"
        );

        // Heal partition -> leader MUST NOT be deposed and term MUST stay initial_term!
        sim.heal_all();
        for _ in 0..40 {
            sim.step_tick("prevote healed");
        }
        assert_eq!(
            sim.leader(),
            Some(initial_leader),
            "seed={seed}: rejoining follower disrupted healthy leader!"
        );
        assert_eq!(
            sim.nodes[&initial_leader].raft.current_term(),
            initial_term,
            "seed={seed}: term bumped unnecessarily on heal!"
        );
    }
}

#[test]
fn pbt_raft_snapshots_and_stateless_learner_catchup() {
    for seed in 0..40u64 {
        let mut sim = RaftSim::new(&[1, 2, 3], &[4], seed ^ 0xABCD, 5, 5, 2, Some(4));
        for _ in 0..40 {
            sim.step_tick("snap init");
        }
        for _ in 0..30 {
            sim.propose_to_leader();
            for _ in 0..3 {
                sim.step_tick("snap propose");
            }
        }

        // Wipe learner 4 completely (simulating stateless worker rebooting from zero disk!).
        sim.crash(NodeId(4));
        sim.restart(NodeId(4), true);

        sim.heal_all();
        for _ in 0..60 {
            sim.step_tick("snap catchup");
        }

        let leader = sim.leader().expect("leader present");
        assert!(
            sim.nodes[&leader].raft.snapshot_index() >= 10,
            "seed={seed}: expected snapshots to compact log"
        );
        assert_eq!(
            sim.nodes[&NodeId(4)].applied,
            sim.nodes[&leader].applied,
            "seed={seed}: stateless learner failed to catch up via snapshot!"
        );
    }
}

#[test]
fn pbt_raft_dynamic_membership_changes() {
    for seed in 0..50u64 {
        // Start as a 1-node homelab cluster, grow to 3 voters + 1 learner, promote learner,
        // then remove node 1 (the original leader!).
        let mut sim = RaftSim::new(&[1], &[], seed ^ 0x7777, 5, 5, 2, Some(8));
        for _ in 0..25 {
            sim.step_tick("mem init");
        }
        assert_eq!(sim.leader(), Some(NodeId(1)));
        sim.propose_to_leader();

        let steps = [
            (2u64, ConfigChange::AddVoter(NodeId(2))),
            (3u64, ConfigChange::AddVoter(NodeId(3))),
            (4u64, ConfigChange::AddLearner(NodeId(4))),
            (4u64, ConfigChange::AddVoter(NodeId(4))),
            (1u64, ConfigChange::RemoveMember(NodeId(1))),
        ];

        for (new_node_id, change) in steps {
            if !sim.nodes.contains_key(&NodeId(new_node_id)) {
                let leader = sim.leader().unwrap();
                let cfg = sim.nodes[&leader].raft.config().clone();
                sim.add_fresh_node(new_node_id, cfg);
            }
            let mut proposed = false;
            for _ in 0..50 {
                if !proposed {
                    proposed = sim.propose_config_to_leader(change);
                }
                sim.step_tick("mem change");
            }
            assert!(proposed, "seed={seed}: failed to propose {:?}", change);
            sim.propose_to_leader();
            for _ in 0..30 {
                sim.step_tick("mem post-change");
            }
        }

        // Heal and verify {2, 3, 4} elect a leader, commit new writes, and agree!
        sim.heal_all();
        for _ in 0..60 {
            sim.step_tick("mem final");
        }

        let leader = sim.leader().expect("new cluster {2,3,4} must elect leader");
        assert_ne!(leader, NodeId(1), "removed node 1 must not be leader");
        let v = sim.propose_to_leader().unwrap();
        for _ in 0..40 {
            sim.step_tick("mem final commit");
        }

        let expected = sim.nodes[&leader].applied.clone();
        assert!(expected.iter().any(|&(_, x)| x == v));
        for id in [2u64, 3, 4] {
            assert_eq!(
                sim.nodes[&NodeId(id)].applied,
                expected,
                "seed={seed}: member {id} diverged after membership changes"
            );
        }
    }
}

#[test]
fn pbt_raft_asymmetric_partitions_and_leader_kills() {
    for seed in 0..300u64 {
        let voters: &[u64] = &[1, 2, 3, 4, 5];
        let learners: &[u64] = &[6];
        let mut sim = RaftSim::new(voters, learners, seed ^ 0xFACE_B00C, 15, 15, 6, Some(4));
        let ctx = format!("asym seed={seed}");

        for t in 0..200u64 {
            if t % 4 == 0 {
                sim.propose_to_leader();
            }
            // Repeatedly target and crash the active leader!
            if t % 30 == 12
                && let Some(leader) = sim.leader()
            {
                sim.crash(leader);
                // Keep it dead for a bit, revive previously dead nodes.
                let revive_ids: Vec<NodeId> = sim
                    .nodes
                    .iter()
                    .filter(|&(&id, n)| id != leader && !n.alive)
                    .map(|(&id, _)| id)
                    .collect();
                for rid in revive_ids {
                    sim.restart(rid, false);
                }
            }
            // Inject asymmetric (one-way) link drops.
            if t % 25 == 7 {
                sim.blocked_links.clear();
                for _ in 0..3 {
                    let a = NodeId(sim.rng.range(1, 7));
                    let b = NodeId(sim.rng.range(1, 7));
                    if a != b {
                        sim.blocked_links.insert((a, b));
                    }
                }
            }
            if t % 25 == 20 {
                sim.blocked_links.clear();
            }
            sim.step_tick(&ctx);
        }

        // Heal everything, revive all nodes, verify liveness + full convergence.
        sim.heal_all();
        for &id in voters.iter().chain(learners.iter()) {
            if !sim.nodes[&NodeId(id)].alive {
                sim.restart(NodeId(id), false);
            }
        }
        for _ in 0..80 {
            sim.step_tick(&ctx);
        }

        let leader = sim
            .leader()
            .unwrap_or_else(|| panic!("[{ctx}] failed to elect leader after heal"));
        let final_cmd = sim.propose_to_leader().unwrap();
        for _ in 0..60 {
            sim.step_tick(&ctx);
        }

        let expected = sim.nodes[&leader].applied.clone();
        assert!(
            expected.iter().any(|&(_, v)| v == final_cmd),
            "[{ctx}] final command not committed"
        );
        for (&id, n) in &sim.nodes {
            assert_eq!(
                n.applied, expected,
                "[{ctx}] node {:?} diverged from leader {:?}",
                id, leader
            );
        }
    }
}

#[derive(Debug)]
struct RaftSwarmProfile {
    num_voters: u64,
    num_learners: u64,
    raft_cfg: RaftConfig,
    drop_pct: u64,
    dup_pct: u64,
    max_delay: u64,
    compact_every: Option<u64>,
    w_propose: u64,
    w_sym_partition: u64,
    w_asym_link: u64,
    w_heal_links: u64,
    w_leader_kill: u64,
    w_random_crash: u64,
    w_learner_wipe: u64,
    w_config_change: u64,
}

impl RaftSwarmProfile {
    fn sample(rng: &mut Rng) -> Self {
        let num_voters = *rng.pick(&[1, 3, 5]);
        let num_learners = rng.range(0, 3);
        let hb = rng.range(1, 5);
        let et_min = hb * 2 + rng.range(1, 6);
        let et_max = et_min + rng.range(2, 12);
        let raft_cfg = RaftConfig {
            heartbeat_interval: hb,
            election_timeout_min: et_min,
            election_timeout_max: et_max,
            max_entries_per_append: *rng.pick(&[1, 2, 4, 16, 64]),
        };
        let drop_pct = if rng.coin() { 0 } else { rng.range(1, 40) };
        let dup_pct = if rng.coin() { 0 } else { rng.range(1, 40) };
        let max_delay = *rng.pick(&[1, 2, 5, 12, 18]);
        let compact_every = if rng.coin() {
            None
        } else {
            Some(*rng.pick(&[1, 2, 3, 5, 10]))
        };
        Self {
            num_voters,
            num_learners,
            raft_cfg,
            drop_pct,
            dup_pct,
            max_delay,
            compact_every,
            w_propose: rng.range(3, 12),
            w_sym_partition: if num_voters > 1 { rng.swarm_weight(4) } else { 0 },
            w_asym_link: if num_voters > 1 { rng.swarm_weight(5) } else { 0 },
            w_heal_links: rng.range(2, 6),
            w_leader_kill: if num_voters > 1 { rng.swarm_weight(4) } else { 0 },
            w_random_crash: rng.swarm_weight(5),
            w_learner_wipe: if num_learners > 0 { rng.swarm_weight(4) } else { 0 },
            w_config_change: if num_voters >= 3 { rng.swarm_weight(3) } else { 0 },
        }
    }
}

#[test]
fn pbt_swarm_raft_torture() {
    #[derive(Clone, Copy)]
    enum Fault {
        Propose,
        SymPartition,
        AsymLink,
        HealLinks,
        LeaderKill,
        RandomCrash,
        LearnerWipe,
        ConfigChange,
    }

    for seed in 0..400u64 {
        let mut rng = Rng::new(seed ^ 0x5A17_A4F7);
        let profile = RaftSwarmProfile::sample(&mut rng);
        let voters: Vec<u64> = (1..=profile.num_voters).collect();
        let learners: Vec<u64> =
            ((profile.num_voters + 1)..=(profile.num_voters + profile.num_learners)).collect();
        let mut sim = RaftSim::new_with_cfg(
            &voters,
            &learners,
            seed ^ 0x5A17_A4F7,
            profile.raft_cfg,
            profile.drop_pct,
            profile.dup_pct,
            profile.max_delay,
            profile.compact_every,
        );
        let ctx = format!("raft-swarm seed={seed} profile={profile:?}");
        let mut next_dynamic_id = profile.num_voters + profile.num_learners + 1;

        let faults = [
            (Fault::Propose, profile.w_propose),
            (Fault::SymPartition, profile.w_sym_partition),
            (Fault::AsymLink, profile.w_asym_link),
            (Fault::HealLinks, profile.w_heal_links),
            (Fault::LeaderKill, profile.w_leader_kill),
            (Fault::RandomCrash, profile.w_random_crash),
            (Fault::LearnerWipe, profile.w_learner_wipe),
            (Fault::ConfigChange, profile.w_config_change),
        ];

        for t in 0..180u64 {
            if t % 4 == 0
                && let Some(fault) = rng.weighted_pick(&faults)
            {
                let all_ids: Vec<NodeId> = sim.nodes.keys().copied().collect();
                match fault {
                    Fault::Propose => {
                        sim.propose_to_leader();
                    }
                    Fault::SymPartition => {
                        sim.blocked_links.clear();
                        let pivot = *rng.pick(&all_ids);
                        let rest: Vec<u64> = all_ids
                            .iter()
                            .copied()
                            .filter(|&x| x != pivot)
                            .map(|x| x.0)
                            .collect();
                        sim.partition(&[pivot.0], &rest);
                    }
                    Fault::AsymLink => {
                        let a = *rng.pick(&all_ids);
                        let b = *rng.pick(&all_ids);
                        if a != b {
                            sim.blocked_links.insert((a, b));
                        }
                    }
                    Fault::HealLinks => {
                        sim.blocked_links.clear();
                        // Also revive any crashed nodes so quorum can keep progressing.
                        for &id in &all_ids {
                            if !sim.nodes[&id].alive {
                                sim.restart(id, false);
                            }
                        }
                    }
                    Fault::LeaderKill => {
                        if let Some(leader) = sim.leader() {
                            sim.crash(leader);
                            for &id in &all_ids {
                                if id != leader && !sim.nodes[&id].alive {
                                    sim.restart(id, false);
                                }
                            }
                        }
                    }
                    Fault::RandomCrash => {
                        let victim = *rng.pick(&all_ids);
                        sim.crash(victim);
                        sim.restart(victim, false);
                    }
                    Fault::LearnerWipe => {
                        if let Some(leader) = sim.leader() {
                            let cur_learners: Vec<NodeId> = sim.nodes[&leader]
                                .raft
                                .config()
                                .learners
                                .iter()
                                .copied()
                                .collect();
                            if !cur_learners.is_empty() {
                                let l = *rng.pick(&cur_learners);
                                sim.crash(l);
                                sim.restart(l, true);
                            }
                        }
                    }
                    Fault::ConfigChange => {
                        if let Some(leader) = sim.leader() {
                            let cfg = sim.nodes[&leader].raft.config().clone();
                            if cfg.learners.is_empty() && next_dynamic_id <= 10 {
                                let new_id = next_dynamic_id;
                                next_dynamic_id += 1;
                                sim.add_fresh_node(new_id, cfg);
                                sim.propose_config_to_leader(ConfigChange::AddLearner(NodeId(
                                    new_id,
                                )));
                            } else if let Some(&l) = cfg.learners.iter().next() {
                                let ch = if rng.coin() {
                                    ConfigChange::AddVoter(l)
                                } else {
                                    ConfigChange::RemoveMember(l)
                                };
                                sim.propose_config_to_leader(ch);
                            }
                        }
                    }
                }
            }
            sim.step_tick(&ctx);
        }

        // Heal everything, revive all nodes, verify liveness & full convergence for active members!
        sim.heal_all();
        let all_ids: Vec<NodeId> = sim.nodes.keys().copied().collect();
        for id in all_ids {
            if !sim.nodes[&id].alive {
                sim.restart(id, false);
            }
        }
        for _ in 0..120 {
            sim.step_tick(&ctx);
        }

        let leader = sim
            .leader()
            .unwrap_or_else(|| panic!("[{ctx}] failed to elect leader after heal"));
        let final_cmd = sim.propose_to_leader().unwrap();
        for _ in 0..100 {
            sim.step_tick(&ctx);
        }

        let expected = sim.nodes[&leader].applied.clone();
        assert!(
            expected.iter().any(|&(_, v)| v == final_cmd),
            "[{ctx}] final command {final_cmd} not committed after heal"
        );
        let active_members: BTreeSet<NodeId> = sim.nodes[&leader]
            .raft
            .config()
            .voters
            .union(&sim.nodes[&leader].raft.config().learners)
            .copied()
            .collect();
        for id in active_members {
            assert_eq!(
                sim.nodes[&id].applied, expected,
                "[{ctx}] active member {:?} diverged from leader {:?}",
                id, leader
            );
        }
    }
}
