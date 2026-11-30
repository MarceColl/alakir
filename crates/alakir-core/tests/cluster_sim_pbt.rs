mod common;

use std::collections::{BTreeMap, BTreeSet};

use alakir_core::diff::{UnitAction, WgAction, WgPeer, derive_routes, diff_units, diff_wg};
use alakir_core::engine::{EngineConfig, NodeEffect, NodeEngine, NodeEvent};
use alakir_core::raft::{
    HardState, LogEntry, MembershipConfig, RaftConfig, RaftMsg, Snapshot,
};
use alakir_core::schedule::ReconcileConfig;
use alakir_core::state::{ClusterState, Command};
use alakir_core::types::{
    AllocDesired, AllocId, AllocObserved, Domain, HealthCheck, NodeId, NodeReport, NodeRole,
    NodeStatus, Resources, Route, ServiceName, ServiceSpec, StorePath, UpdateStrategy,
};
use common::Rng;

#[derive(Clone)]
struct Disk {
    hard_state: HardState,
    snapshot: Option<Snapshot<ClusterState>>,
    entries: Vec<LogEntry<Command>>,
}

impl Disk {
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

    fn apply(&mut self, eff: &NodeEffect) {
        match eff {
            NodeEffect::PersistHardState(hs) => self.hard_state = hs.clone(),
            NodeEffect::TruncateEntriesFrom(idx) => self.entries.retain(|e| e.index < *idx),
            NodeEffect::PersistEntries(new_entries) => {
                for e in new_entries {
                    if let Some(pos) = self.entries.iter().position(|x| x.index == e.index) {
                        self.entries[pos] = e.clone();
                    } else {
                        self.entries.push(e.clone());
                    }
                }
                self.entries.sort_by_key(|e| e.index);
            }
            NodeEffect::PersistSnapshot(snap) => {
                self.entries.retain(|e| e.index > snap.last_included_index);
                self.snapshot = Some(snap.clone());
            }
            _ => {}
        }
    }
}

struct SimUnit {
    store_path: StorePath,
    stage: u8,
}

struct SimHost {
    role: NodeRole,
    engine: NodeEngine,
    disk: Disk,
    /// Simulated local systemd units (survive alakir daemon restart, wiped on full host reboot!).
    units: BTreeMap<AllocId, SimUnit>,
    wg_peers: BTreeMap<String, WgPeer>,
    alive: bool,
    initial_membership: MembershipConfig,
}

#[allow(clippy::large_enum_variant)]
enum NetMsg {
    Raft(RaftMsg<Command, ClusterState>),
    Heartbeat(NodeReport),
}

struct Packet {
    deliver_at_tick: u64,
    from: NodeId,
    to: NodeId,
    payload: NetMsg,
}

struct ClusterSim {
    hosts: BTreeMap<NodeId, SimHost>,
    packets: Vec<Packet>,
    blocked: BTreeSet<(NodeId, NodeId)>,
    drop_pct: u64,
    dup_pct: u64,
    max_delay: u64,
    tick: u64,
    tick_ms: u64,
    cfg: EngineConfig,
    rng: Rng,
}

impl ClusterSim {
    fn new_with_cfg(
        voters: &[u64],
        workers: &[u64],
        seed: u64,
        cfg: EngineConfig,
        drop_pct: u64,
        dup_pct: u64,
        max_delay: u64,
    ) -> Self {
        let membership = MembershipConfig::with_learners(
            voters.iter().copied().map(NodeId),
            workers.iter().copied().map(NodeId),
        );

        let mut hosts = BTreeMap::new();
        for &id in voters {
            let nid = NodeId(id);
            hosts.insert(
                nid,
                SimHost {
                    role: NodeRole::Voter,
                    engine: NodeEngine::new(nid, cfg, membership.clone(), seed ^ (id * 97)),
                    disk: Disk::new(),
                    units: BTreeMap::new(),
                    wg_peers: BTreeMap::new(),
                    alive: true,
                    initial_membership: membership.clone(),
                },
            );
        }
        for &id in workers {
            let nid = NodeId(id);
            hosts.insert(
                nid,
                SimHost {
                    role: NodeRole::Worker,
                    engine: NodeEngine::new(nid, cfg, membership.clone(), seed ^ (id * 97)),
                    disk: Disk::new(),
                    units: BTreeMap::new(),
                    wg_peers: BTreeMap::new(),
                    alive: true,
                    initial_membership: membership.clone(),
                },
            );
        }

        Self {
            hosts,
            packets: Vec::new(),
            blocked: BTreeSet::new(),
            drop_pct,
            dup_pct,
            max_delay,
            tick: 0,
            tick_ms: 250,
            cfg,
            rng: Rng::new(seed),
        }
    }

    fn new(voters: &[u64], workers: &[u64], seed: u64, drop_pct: u64, dup_pct: u64) -> Self {
        let cfg = EngineConfig {
            raft: RaftConfig {
                heartbeat_interval: 2,
                election_timeout_min: 7,
                election_timeout_max: 14,
                max_entries_per_append: 16,
            },
            reconcile: ReconcileConfig {
                drain_grace_ms: 1_500,
                max_unhealthy_retries: 2,
                ..Default::default()
            },
            node_timeout_ms: 4_000,
            snapshot_interval: 16,
        };
        Self::new_with_cfg(voters, workers, seed, cfg, drop_pct, dup_pct, 2)
    }

    fn now_ms(&self) -> u64 {
        self.tick * self.tick_ms
    }

    fn leader(&self) -> Option<NodeId> {
        self.hosts
            .values()
            .filter(|h| h.alive && h.engine.is_leader())
            .max_by_key(|h| h.engine.raft.current_term())
            .map(|h| h.engine.id)
    }

    fn propose(&mut self, cmd: Command) -> bool {
        let Some(leader) = self.leader() else {
            return false;
        };
        self.deliver_event(leader, NodeEvent::Propose(cmd));
        true
    }

    fn register_all_nodes(&mut self) {
        // Wait for initial election, then register all nodes in ClusterState.
        for _ in 0..80 {
            self.step_tick("bootstrap election");
            if self.leader().is_some() {
                break;
            }
        }
        assert!(
            self.leader().is_some(),
            "failed to elect initial leader with cfg={:?}",
            self.cfg.raft
        );
        let ids: Vec<(NodeId, NodeRole)> = self
            .hosts
            .iter()
            .map(|(&id, h)| (id, h.role))
            .collect();
        for (id, role) in ids {
            let cmd = Command::AddNode {
                id,
                role,
                wg_pubkey: format!("wg-pub-{}", id.0),
                control_addr: format!("198.51.100.{}:7400", id.0),
                labels: BTreeMap::new(),
                capacity: Resources::new(4096, 4000),
            };
            assert!(self.propose(cmd));
        }
        for _ in 0..30 {
            self.step_tick("register nodes");
        }
    }

    fn crash_host(&mut self, id: NodeId) {
        if let Some(h) = self.hosts.get_mut(&id) {
            h.alive = false;
        }
    }

    fn restart_host(&mut self, id: NodeId, wipe_worker_state: bool) {
        let seed = self.rng.next_u64();
        let cfg = self.cfg;
        let Some(h) = self.hosts.get_mut(&id) else {
            return;
        };
        if wipe_worker_state && h.role == NodeRole::Worker {
            // Stateless worker reboot: empty Raft disk + empty systemd units!
            h.disk = Disk::new();
            h.units.clear();
            h.wg_peers.clear();
            h.engine = NodeEngine::new(id, cfg, h.initial_membership.clone(), seed);
        } else {
            h.engine = NodeEngine::from_persisted(
                id,
                cfg,
                h.initial_membership.clone(),
                h.disk.hard_state.clone(),
                h.disk.snapshot.clone(),
                h.disk.entries.clone(),
                seed,
            );
        }
        h.alive = true;
    }

    fn partition_node(&mut self, isolated: NodeId) {
        let others: Vec<NodeId> = self.hosts.keys().copied().filter(|&x| x != isolated).collect();
        for other in others {
            self.blocked.insert((isolated, other));
            self.blocked.insert((other, isolated));
        }
    }

    fn heal_all(&mut self) {
        self.blocked.clear();
        self.drop_pct = 0;
        self.dup_pct = 0;
        self.max_delay = 1;
        let dead: Vec<NodeId> = self
            .hosts
            .iter()
            .filter(|(_, h)| !h.alive)
            .map(|(&id, _)| id)
            .collect();
        for id in dead {
            self.restart_host(id, false);
        }
    }

    fn step_tick(&mut self, ctx: &str) {
        self.tick += 1;
        let now_ms = self.now_ms();

        // 1. Deliver due network packets in randomized order.
        let mut due = Vec::new();
        let mut later = Vec::new();
        for p in self.packets.drain(..) {
            if p.deliver_at_tick <= self.tick {
                due.push(p);
            } else {
                later.push(p);
            }
        }
        self.packets = later;
        for i in (1..due.len()).rev() {
            let j = self.rng.range(0, (i + 1) as u64) as usize;
            due.swap(i, j);
        }

        for pkt in due {
            if self.blocked.contains(&(pkt.from, pkt.to)) {
                continue;
            }
            if !self.hosts.get(&pkt.to).is_some_and(|h| h.alive) {
                continue;
            }
            match pkt.payload {
                NetMsg::Raft(msg) => {
                    self.deliver_event(
                        pkt.to,
                        NodeEvent::RaftMessage {
                            from: pkt.from,
                            msg,
                            now_ms,
                        },
                    );
                }
                NetMsg::Heartbeat(report) => {
                    self.deliver_event(pkt.to, NodeEvent::Heartbeat { report, now_ms });
                }
            }
        }

        // 2. Tick all alive hosts & advance their local systemd units.
        let ids: Vec<NodeId> = self.hosts.keys().copied().collect();
        for id in ids {
            if !self.hosts[&id].alive {
                continue;
            }
            self.deliver_event(id, NodeEvent::Tick { now_ms });

            // Advance simulated local systemd units and periodically send NodeReport to leader.
            let (leader_opt, report) = {
                let h = self.hosts.get_mut(&id).unwrap();
                let mut allocs = BTreeMap::new();
                for (&aid, unit) in &mut h.units {
                    if unit.stage < 2 && self.rng.chance(2, 3) {
                        unit.stage += 1;
                    }
                    let obs = match unit.stage {
                        0 => AllocObserved::Pulling,
                        1 => AllocObserved::Starting,
                        _ => {
                            if unit.store_path.0.contains("broken") {
                                AllocObserved::Unhealthy("crash".into())
                            } else {
                                AllocObserved::Healthy
                            }
                        }
                    };
                    allocs.insert(aid, obs);
                }
                for a in h.engine.state.allocs.values().filter(|a| a.node_id == id) {
                    if !h.units.contains_key(&a.id) && a.desired == AllocDesired::Stop {
                        allocs.insert(a.id, AllocObserved::Stopped);
                    }
                }
                (h.engine.leader_id(), NodeReport { node_id: id, allocs })
            };

            if self.tick.is_multiple_of(2)
                && let Some(leader) = leader_opt
            {
                if leader == id {
                    self.deliver_event(id, NodeEvent::Heartbeat { report, now_ms });
                } else {
                    self.send_packet(id, leader, NetMsg::Heartbeat(report));
                }
            }
        }

        self.check_invariants(ctx);
    }

    fn deliver_event(&mut self, id: NodeId, event: NodeEvent) {
        let effects = {
            let Some(h) = self.hosts.get_mut(&id) else {
                return;
            };
            if !h.alive {
                return;
            }
            h.engine.step(event)
        };

        let mut state_updated = false;
        for eff in effects {
            match eff {
                NodeEffect::PersistHardState(_)
                | NodeEffect::TruncateEntriesFrom(_)
                | NodeEffect::PersistEntries(_)
                | NodeEffect::PersistSnapshot(_) => {
                    self.hosts.get_mut(&id).unwrap().disk.apply(&eff);
                }
                NodeEffect::SendRaft { to, msg } => {
                    self.send_packet(id, to, NetMsg::Raft(msg));
                }
                NodeEffect::StateUpdated => state_updated = true,
            }
        }

        if state_updated {
            // Execute stateless OS adapters (diff_units + diff_wg).
            let h = self.hosts.get_mut(&id).unwrap();
            let local_ids: BTreeSet<AllocId> = h.units.keys().copied().collect();
            for act in diff_units(&h.engine.state, id, &local_ids) {
                match act {
                    UnitAction::PullAndStart(alloc) => {
                        h.units.insert(
                            alloc.id,
                            SimUnit {
                                store_path: alloc.spec.store_path,
                                stage: 0,
                            },
                        );
                    }
                    UnitAction::StopAndClean(aid) => {
                        h.units.remove(&aid);
                    }
                }
            }
            for act in diff_wg(&h.engine.state, id, 51820, &h.wg_peers) {
                match act {
                    WgAction::UpsertPeer(p) => {
                        h.wg_peers.insert(p.pubkey.clone(), p);
                    }
                    WgAction::RemovePeer(k) => {
                        h.wg_peers.remove(&k);
                    }
                }
            }
        }
    }

    fn send_packet(&mut self, from: NodeId, to: NodeId, payload: NetMsg) {
        if self.blocked.contains(&(from, to)) {
            return;
        }
        if self.drop_pct > 0 && self.rng.chance(self.drop_pct, 100) {
            return;
        }
        let delay = self.rng.range(1, self.max_delay + 1);
        match payload {
            NetMsg::Raft(msg) => {
                if self.dup_pct > 0 && self.rng.chance(self.dup_pct, 100) {
                    let delay2 = self.rng.range(1, self.max_delay + 3);
                    self.packets.push(Packet {
                        deliver_at_tick: self.tick + delay2,
                        from,
                        to,
                        payload: NetMsg::Raft(msg.clone()),
                    });
                }
                self.packets.push(Packet {
                    deliver_at_tick: self.tick + delay,
                    from,
                    to,
                    payload: NetMsg::Raft(msg),
                });
            }
            NetMsg::Heartbeat(r) => {
                self.packets.push(Packet {
                    deliver_at_tick: self.tick + delay,
                    from,
                    to,
                    payload: NetMsg::Heartbeat(r),
                });
            }
        }
    }

    fn check_invariants(&self, ctx: &str) {
        // Every alive node's local ClusterState mirror must satisfy structural invariants!
        for (&nid, h) in &self.hosts {
            if !h.alive {
                continue;
            }
            let state = &h.engine.state;
            for (&node_id, node) in &state.nodes {
                let mut ports = BTreeSet::new();
                for a in state.allocs.values().filter(|a| a.node_id == node_id) {
                    assert!(
                        ports.insert(a.port),
                        "[{ctx}] host {:?} saw port collision on {:?}:{}",
                        nid,
                        node_id,
                        a.port
                    );
                }
                let used = state.used_resources(node_id);
                assert!(
                    node.capacity.fits(used),
                    "[{ctx}] host {:?} saw resource overcommit on {:?}",
                    nid,
                    node_id
                );
            }
        }
    }

    fn assert_full_convergence(&self, ctx: &str) {
        let leader = self
            .leader()
            .unwrap_or_else(|| panic!("[{ctx}] no leader after heal"));
        let expected_state = &self.hosts[&leader].engine.state;
        let expected_routes = derive_routes(expected_state);

        // All hosts (voters AND stateless workers) agree on ClusterState, RoutingTable, and WireGuard!
        for (&id, h) in &self.hosts {
            assert_eq!(
                &h.engine.state, expected_state,
                "[{ctx}] host {:?} ClusterState diverged from leader {:?}",
                id, leader
            );
            assert_eq!(
                derive_routes(&h.engine.state),
                expected_routes,
                "[{ctx}] host {:?} RoutingTable diverged",
                id
            );
            // Full mesh: every host knows all N - 1 other peers via WireGuard.
            assert_eq!(
                h.wg_peers.len(),
                self.hosts.len() - 1,
                "[{ctx}] host {:?} WireGuard peers incomplete: {:?}",
                id,
                h.wg_peers
            );
            // Zero zombie systemd units!
            let expected_units: BTreeSet<AllocId> = expected_state
                .allocs
                .values()
                .filter(|a| a.node_id == id)
                .map(|a| a.id)
                .collect();
            let actual_units: BTreeSet<AllocId> = h.units.keys().copied().collect();
            assert_eq!(
                actual_units, expected_units,
                "[{ctx}] host {:?} has zombie/missing systemd units",
                id
            );
        }

        // Every live service has exact replicas healthy at latest generation.
        for svc in expected_state.services.values() {
            let allocs: Vec<_> = expected_state
                .allocs
                .values()
                .filter(|a| a.service == svc.name)
                .collect();
            assert_eq!(
                allocs.len() as u32,
                svc.spec.replicas,
                "[{ctx}] service {:?} replica mismatch: {:#?}",
                svc.name,
                allocs
            );
            assert!(
                allocs.iter().all(|a| {
                    a.generation == svc.generation
                        && a.desired == AllocDesired::Run
                        && a.observed == AllocObserved::Healthy
                }),
                "[{ctx}] service {:?} not fully healthy at latest gen",
                svc.name
            );
        }
    }
}

fn spec(name: &str, store: &str, replicas: u32) -> ServiceSpec {
    ServiceSpec {
        name: ServiceName(name.into()),
        store_path: StorePath(format!("/nix/store/{store}")),
        exec: vec!["bin/app".into()],
        replicas,
        routes: vec![Route {
            host: Domain(format!("{name}.internal")),
            path_prefix: "/".into(),
        }],
        healthcheck: Some(HealthCheck::Tcp),
        resources: Resources::new(256, 250),
        env: BTreeMap::new(),
        secrets: Vec::new(),
        placement: BTreeMap::new(),
        strategy: UpdateStrategy::Rolling,
    }
}

#[test]
fn pbt_e2e_rolling_deploy_across_leader_elections() {
    for seed in 0..60u64 {
        let mut sim = ClusterSim::new(&[1, 2, 3], &[4, 5], seed, 5, 5);
        sim.register_all_nodes();

        assert!(sim.propose(Command::DeployService {
            spec: spec("api", "v1-good", 3),
        }));
        for _ in 0..80 {
            sim.step_tick(&format!("e2e-roll seed={seed} v1"));
        }

        // Start a rolling deploy to v2...
        assert!(sim.propose(Command::DeployService {
            spec: spec("api", "v2-good", 3),
        }));
        for _ in 0..6 {
            sim.step_tick(&format!("e2e-roll seed={seed} v2-start"));
        }

        // ...kill the active Raft leader AND wipe a stateless worker mid-rollout!
        let old_leader = sim.leader().unwrap();
        sim.crash_host(old_leader);
        sim.crash_host(NodeId(5));
        sim.restart_host(NodeId(5), true);

        for _ in 0..60 {
            sim.step_tick(&format!("e2e-roll seed={seed} mid-failover"));
        }

        // Revive old leader and converge everything.
        sim.heal_all();
        for _ in 0..120 {
            sim.step_tick(&format!("e2e-roll seed={seed} converge"));
        }

        sim.assert_full_convergence(&format!("e2e-roll seed={seed}"));
        let leader = sim.leader().unwrap();
        assert_eq!(
            sim.hosts[&leader].engine.state.services[&ServiceName("api".into())].generation,
            2
        );
    }
}

#[test]
fn pbt_e2e_partition_zombie_cleanup_and_failover() {
    for seed in 0..60u64 {
        let mut sim = ClusterSim::new(&[1, 2, 3], &[4, 5], seed ^ 0x9999, 5, 5);
        sim.register_all_nodes();

        assert!(sim.propose(Command::DeployService {
            spec: spec("web", "v1-good", 5),
        }));
        for _ in 0..100 {
            sim.step_tick(&format!("zombie seed={seed} init"));
        }
        // With 5 replicas across 5 nodes, worker 4 has an active local systemd unit.
        assert!(
            !sim.hosts[&NodeId(4)].units.is_empty(),
            "seed={seed}: expected worker 4 to run a unit"
        );
        let zombie_ids: BTreeSet<AllocId> =
            sim.hosts[&NodeId(4)].units.keys().copied().collect();

        // Partition worker 4 away from the cluster!
        sim.partition_node(NodeId(4));
        for _ in 0..100 {
            sim.step_tick(&format!("zombie seed={seed} partitioned"));
        }

        // Leader must have marked worker 4 Down and rescheduled its replica elsewhere!
        let leader = sim.leader().unwrap();
        assert_eq!(
            sim.hosts[&leader].engine.state.nodes[&NodeId(4)].status,
            NodeStatus::Down,
            "seed={seed}: worker 4 should be marked Down after timeout"
        );

        // Heal partition: worker 4 must catch up, become Ready, and kill its old zombie unit!
        sim.heal_all();
        for _ in 0..120 {
            sim.step_tick(&format!("zombie seed={seed} healed"));
        }

        sim.assert_full_convergence(&format!("zombie seed={seed}"));
        for zid in zombie_ids {
            assert!(
                !sim.hosts[&NodeId(4)].units.contains_key(&zid),
                "seed={seed}: zombie unit {:?} survived partition heal on worker 4!",
                zid
            );
        }
    }
}

#[test]
fn pbt_e2e_full_chaos_convergence() {
    for seed in 0..80u64 {
        let mut sim = ClusterSim::new(&[1, 2, 3], &[4, 5], seed ^ 0x5555, 8, 8);
        sim.register_all_nodes();
        let ctx = format!("e2e-chaos seed={seed}");

        let names = ["svc-a", "svc-b"];
        for step in 0..140u64 {
            if step % 14 == 0 {
                let name = names[sim.rng.range(0, 2) as usize];
                match sim.rng.range(0, 5) {
                    0 | 1 => {
                        let broken = sim.rng.chance(1, 4);
                        let store = if broken {
                            format!("s{step}-broken")
                        } else {
                            format!("s{step}-good")
                        };
                        let replicas = sim.rng.range(1, 4) as u32;
                        sim.propose(Command::DeployService {
                            spec: spec(name, &store, replicas),
                        });
                    }
                    2 => {
                        sim.propose(Command::RollbackService {
                            name: ServiceName(name.into()),
                            target_generation: None,
                        });
                    }
                    3 => {
                        sim.propose(Command::DeleteService {
                            name: ServiceName(name.into()),
                        });
                    }
                    _ => {
                        // Crash a random voter or wipe a worker.
                        let target = NodeId(sim.rng.range(1, 6));
                        sim.crash_host(target);
                        if target.0 >= 4 {
                            sim.restart_host(target, true);
                        }
                    }
                }
            }
            if step % 35 == 20 {
                // Revive any crashed voters so quorum stays healthy.
                for id in [1u64, 2, 3] {
                    if !sim.hosts[&NodeId(id)].alive {
                        sim.restart_host(NodeId(id), false);
                    }
                }
            }
            sim.step_tick(&ctx);
        }

        // Heal network + revive all hosts + deploy healthy specs for any broken services.
        sim.heal_all();
        for _ in 0..60 {
            sim.step_tick(&ctx);
        }
        let leader = sim.leader().expect("leader after heal");
        let broken_svcs: Vec<(String, u32)> = sim.hosts[&leader]
            .engine
            .state
            .services
            .values()
            .filter(|s| s.spec.store_path.0.contains("broken"))
            .map(|s| (s.name.0.clone(), s.spec.replicas))
            .collect();
        for (name, replicas) in broken_svcs {
            assert!(sim.propose(Command::DeployService {
                spec: spec(&name, "final-good", replicas),
            }));
        }

        for _ in 0..160 {
            sim.step_tick(&ctx);
        }

        sim.assert_full_convergence(&ctx);
    }
}

#[derive(Debug)]
struct E2ESwarmProfile {
    num_voters: u64,
    num_workers: u64,
    cfg: EngineConfig,
    drop_pct: u64,
    dup_pct: u64,
    max_delay: u64,
    w_deploy_good: u64,
    w_deploy_bad: u64,
    w_rollback: u64,
    w_delete: u64,
    w_drain_node: u64,
    w_leader_kill: u64,
    w_worker_wipe: u64,
    w_partition: u64,
    w_asym_drop: u64,
    w_recreate: u64,
}

impl E2ESwarmProfile {
    fn sample(rng: &mut Rng) -> Self {
        let num_voters = *rng.pick(&[1, 3, 5]);
        let num_workers = rng.range(0, 3);
        let hb = rng.range(1, 4);
        let et_min = hb * 2 + rng.range(2, 6);
        let et_max = et_min + rng.range(3, 10);
        let cfg = EngineConfig {
            raft: RaftConfig {
                heartbeat_interval: hb,
                election_timeout_min: et_min,
                election_timeout_max: et_max,
                max_entries_per_append: *rng.pick(&[1, 4, 16]),
            },
            reconcile: ReconcileConfig {
                drain_grace_ms: *rng.pick(&[0, 500, 1_500, 4_000]),
                max_unhealthy_retries: rng.range(1, 4) as u32,
                ..Default::default()
            },
            node_timeout_ms: *rng.pick(&[2_000, 4_000, 8_000]),
            snapshot_interval: *rng.pick(&[0, 4, 12, 32]),
        };
        Self {
            num_voters,
            num_workers,
            cfg,
            drop_pct: if rng.coin() { 0 } else { rng.range(1, 20) },
            dup_pct: if rng.coin() { 0 } else { rng.range(1, 25) },
            max_delay: *rng.pick(&[1, 2, 4, 8]),
            w_deploy_good: rng.range(3, 10),
            w_deploy_bad: rng.swarm_weight(5),
            w_rollback: rng.swarm_weight(4),
            w_delete: rng.swarm_weight(4),
            w_drain_node: if num_voters + num_workers > 1 {
                rng.swarm_weight(4)
            } else {
                0
            },
            w_leader_kill: if num_voters > 1 { rng.swarm_weight(4) } else { 0 },
            w_worker_wipe: if num_workers > 0 { rng.swarm_weight(4) } else { 0 },
            w_partition: if num_voters + num_workers > 1 {
                rng.swarm_weight(4)
            } else {
                0
            },
            w_asym_drop: if num_voters + num_workers > 1 {
                rng.swarm_weight(4)
            } else {
                0
            },
            w_recreate: rng.swarm_weight(5),
        }
    }
}

#[test]
fn pbt_swarm_e2e_cluster() {
    #[derive(Clone, Copy)]
    enum Action {
        DeployGood,
        DeployBad,
        Rollback,
        Delete,
        DrainNode,
        LeaderKill,
        WorkerWipe,
        Partition,
        AsymDrop,
    }

    for seed in 0..200u64 {
        let mut rng = Rng::new(seed ^ 0xE2E5_A417);
        let profile = E2ESwarmProfile::sample(&mut rng);
        let voters: Vec<u64> = (1..=profile.num_voters).collect();
        let workers: Vec<u64> =
            ((profile.num_voters + 1)..=(profile.num_voters + profile.num_workers)).collect();
        let mut sim = ClusterSim::new_with_cfg(
            &voters,
            &workers,
            seed ^ 0xE2E5_A417,
            profile.cfg,
            0,
            0,
            1,
        );
        let ctx = format!("e2e-swarm seed={seed} profile={profile:?}");
        sim.register_all_nodes();
        // Now enable the swarm's network fault regime for the chaos phase!
        sim.drop_pct = profile.drop_pct;
        sim.dup_pct = profile.dup_pct;
        sim.max_delay = profile.max_delay;

        let actions = [
            (Action::DeployGood, profile.w_deploy_good),
            (Action::DeployBad, profile.w_deploy_bad),
            (Action::Rollback, profile.w_rollback),
            (Action::Delete, profile.w_delete),
            (Action::DrainNode, profile.w_drain_node),
            (Action::LeaderKill, profile.w_leader_kill),
            (Action::WorkerWipe, profile.w_worker_wipe),
            (Action::Partition, profile.w_partition),
            (Action::AsymDrop, profile.w_asym_drop),
        ];
        let names = ["svc-a", "svc-b", "svc-c"];
        let total_nodes = profile.num_voters + profile.num_workers;

        for step in 0..140u64 {
            if step % 10 == 0
                && let Some(act) = rng.weighted_pick(&actions)
            {
                let name = *rng.pick(&names);
                match act {
                    Action::DeployGood | Action::DeployBad => {
                        let bad = matches!(act, Action::DeployBad);
                        let mut s = spec(
                            name,
                            &format!("s{step}-{}", if bad { "broken" } else { "good" }),
                            rng.range(1, 4) as u32,
                        );
                        if profile.w_recreate > 0 && rng.chance(profile.w_recreate, 10) {
                            s.strategy = UpdateStrategy::Recreate;
                        }
                        sim.propose(Command::DeployService { spec: s });
                    }
                    Action::Rollback => {
                        sim.propose(Command::RollbackService {
                            name: ServiceName(name.into()),
                            target_generation: None,
                        });
                    }
                    Action::Delete => {
                        sim.propose(Command::DeleteService {
                            name: ServiceName(name.into()),
                        });
                    }
                    Action::DrainNode => {
                        let nid = NodeId(rng.range(1, total_nodes + 1));
                        sim.propose(Command::SetNodeStatus {
                            id: nid,
                            status: NodeStatus::Draining,
                        });
                    }
                    Action::LeaderKill => {
                        if let Some(leader) = sim.leader() {
                            sim.crash_host(leader);
                            for &v in &voters {
                                if NodeId(v) != leader && !sim.hosts[&NodeId(v)].alive {
                                    sim.restart_host(NodeId(v), false);
                                }
                            }
                        }
                    }
                    Action::WorkerWipe => {
                        let w = NodeId(*rng.pick(&workers));
                        sim.crash_host(w);
                        sim.restart_host(w, true);
                    }
                    Action::Partition => {
                        sim.blocked.clear();
                        let nid = NodeId(rng.range(1, total_nodes + 1));
                        sim.partition_node(nid);
                    }
                    Action::AsymDrop => {
                        let a = NodeId(rng.range(1, total_nodes + 1));
                        let b = NodeId(rng.range(1, total_nodes + 1));
                        if a != b {
                            sim.blocked.insert((a, b));
                        }
                    }
                }
            }
            if step % 35 == 20 {
                sim.blocked.clear();
                for &v in &voters {
                    if !sim.hosts[&NodeId(v)].alive {
                        sim.restart_host(NodeId(v), false);
                    }
                }
            }
            sim.step_tick(&ctx);
        }

        // Heal network, revive hosts, undrain nodes, fix broken services.
        sim.heal_all();
        for _ in 0..80 {
            sim.step_tick(&ctx);
        }
        for id in 1..=total_nodes {
            sim.propose(Command::SetNodeStatus {
                id: NodeId(id),
                status: NodeStatus::Ready,
            });
        }
        let leader = sim
            .leader()
            .unwrap_or_else(|| panic!("[{ctx}] no leader after heal"));
        let broken: Vec<(String, u32, UpdateStrategy)> = sim.hosts[&leader]
            .engine
            .state
            .services
            .values()
            .filter(|s| s.spec.store_path.0.contains("broken"))
            .map(|s| (s.name.0.clone(), s.spec.replicas, s.spec.strategy))
            .collect();
        for (name, replicas, strategy) in broken {
            let mut s = spec(&name, "final-good", replicas);
            s.strategy = strategy;
            assert!(sim.propose(Command::DeployService { spec: s }));
        }

        // Allow extra ticks when swarm picked max_entries_per_append=1 with snapshots disabled.
        let converge_ticks = if profile.cfg.raft.max_entries_per_append == 1
            && profile.cfg.snapshot_interval == 0
        {
            500
        } else {
            240
        };
        for _ in 0..converge_ticks {
            sim.step_tick(&ctx);
        }
        sim.assert_full_convergence(&ctx);
    }
}
