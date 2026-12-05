mod common;

use std::collections::{BTreeMap, BTreeSet};

use alakir_core::diff::{UnitAction, WgAction, WgPeer, derive_routes, diff_units, diff_wg};
use alakir_core::schedule::{LivenessTracker, ReconcileConfig, diff_node_report, reconcile};
use alakir_core::state::{ClusterState, Command};
use alakir_core::types::{
    AllocId, AllocObserved, Domain, HealthCheck, NodeId, NodeReport, NodeRole, NodeStatus,
    Resources, Route, ServiceName, StorePath, UpdateStrategy,
};
use common::Rng;

/// Simulated node agent tracking local systemd units and WireGuard peers.
#[derive(Default)]
struct SimAgent {
    units: BTreeMap<AllocId, LocalUnit>,
    wg_peers: BTreeMap<String, WgPeer>,
}

struct LocalUnit {
    store_path: StorePath,
    stage: u8, // 0 = Pulling, 1 = Starting, 2 = Healthy/Unhealthy
}

impl SimAgent {
    fn apply_diff(&mut self, state: &ClusterState, node_id: NodeId) -> Vec<AllocId> {
        let local_ids: BTreeSet<AllocId> = self.units.keys().copied().collect();
        let actions = diff_units(state, node_id, &local_ids);
        let mut stopped = Vec::new();
        for action in actions {
            match action {
                UnitAction::PullAndStart(alloc) => {
                    self.units.insert(
                        alloc.id,
                        LocalUnit {
                            store_path: alloc.spec.store_path,
                            stage: 0,
                        },
                    );
                }
                UnitAction::StopAndClean(id) => {
                    self.units.remove(&id);
                    stopped.push(id);
                }
            }
        }

        // Idempotence check: applying diff_units immediately again MUST yield empty.
        let after_ids: BTreeSet<AllocId> = self.units.keys().copied().collect();
        let second = diff_units(state, node_id, &after_ids);
        assert!(
            second.is_empty(),
            "diff_units not idempotent on node {:?}: {:?}",
            node_id,
            second
        );

        // Also apply and check diff_wg idempotence.
        let wg_actions = diff_wg(state, node_id, 51820, &self.wg_peers);
        for act in wg_actions {
            match act {
                WgAction::UpsertPeer(p) => {
                    self.wg_peers.insert(p.pubkey.clone(), p);
                }
                WgAction::RemovePeer(k) => {
                    self.wg_peers.remove(&k);
                }
            }
        }
        let second_wg = diff_wg(state, node_id, 51820, &self.wg_peers);
        assert!(
            second_wg.is_empty(),
            "diff_wg not idempotent on node {:?}: {:?}",
            node_id,
            second_wg
        );

        stopped
    }

    fn advance_and_report(
        &mut self,
        state: &ClusterState,
        node_id: NodeId,
        stopped_now: &[AllocId],
        rng: &mut Rng,
    ) -> NodeReport {
        let mut allocs = BTreeMap::new();
        for (&id, unit) in &mut self.units {
            if unit.stage < 2 && rng.chance(2, 3) {
                unit.stage += 1;
            }
            let obs = match unit.stage {
                0 => AllocObserved::Pulling,
                1 => AllocObserved::Starting,
                _ => {
                    if unit.store_path.0.contains("broken") {
                        AllocObserved::Unhealthy("exit status 1".into())
                    } else {
                        AllocObserved::Healthy
                    }
                }
            };
            allocs.insert(id, obs);
        }
        for &id in stopped_now {
            allocs.insert(id, AllocObserved::Stopped);
        }
        // Also report Stopped for any Stop-desired alloc on this node that isn't running locally.
        for alloc in state.allocs.values().filter(|a| a.node_id == node_id) {
            if !self.units.contains_key(&alloc.id)
                && alloc.desired == alakir_core::types::AllocDesired::Stop
            {
                allocs.insert(alloc.id, AllocObserved::Stopped);
            }
        }
        NodeReport { node_id, allocs }
    }
}

fn make_spec(
    name: &str,
    store: &str,
    replicas: u32,
    mem: u64,
    cpu: u32,
    strategy: UpdateStrategy,
) -> alakir_core::types::ServiceSpec {
    alakir_core::types::ServiceSpec {
        name: ServiceName(name.into()),
        store_path: StorePath(format!("/nix/store/{store}")),
        exec: vec!["bin/server".into()],
        replicas,
        routes: vec![Route {
            host: Domain(format!("{name}.example.com")),
            path_prefix: "/".into(),
        }],
        healthcheck: Some(HealthCheck::HttpGet {
            path: "/healthz".into(),
        }),
        resources: Resources::new(mem, cpu),
        env: BTreeMap::new(),
        secrets: Vec::new(),
        secret_env: BTreeMap::new(),
        databases: Vec::new(),
        placement: BTreeMap::new(),
        strategy,
        internal_port: None,
        pre_deploy: None,
        capabilities: None,
        internal_ci: false,
    }
}

fn add_node(state: &ClusterState, id: u64, mem: u64, cpu: u32) -> ClusterState {
    state.apply(&Command::AddNode {
        id: NodeId(id),
        role: if id <= 3 {
            NodeRole::Voter
        } else {
            NodeRole::Worker
        },
        wg_pubkey: format!("pub-{id}"),
        control_addr: format!("192.0.2.{id}:7400"),
        labels: BTreeMap::new(),
        capacity: Resources::new(mem, cpu),
    })
}

fn check_structural_invariants(state: &ClusterState, ctx: &str) {
    // 1. No port collisions, no resource overcommit, free + used == capacity.
    for (&node_id, node) in &state.nodes {
        let mut ports = BTreeSet::new();
        for alloc in state.allocs.values().filter(|a| a.node_id == node_id) {
            assert!(
                ports.insert(alloc.port),
                "[{ctx}] port collision on node {:?} port {}",
                node_id,
                alloc.port
            );
        }
        let used = state.used_resources(node_id);
        let free = state.free_resources(node_id);
        assert!(
            node.capacity.fits(used),
            "[{ctx}] resource overcommit on node {:?}: used={:?} cap={:?}",
            node_id,
            used,
            node.capacity
        );
        assert_eq!(
            used.saturating_add(free),
            node.capacity,
            "[{ctx}] free + used != capacity on node {:?}",
            node_id
        );
    }

    // 2. Routing table only contains desired=Run, observed=Healthy, non-Down nodes.
    let routes = derive_routes(state);
    for backends in routes.routes.values() {
        for b in backends {
            let alloc = state.allocs.get(&b.alloc_id).unwrap_or_else(|| {
                panic!("[{ctx}] route references missing alloc {:?}", b.alloc_id)
            });
            assert_eq!(
                alloc.desired,
                alakir_core::types::AllocDesired::Run,
                "[{ctx}] routed non-Run alloc {:?}",
                alloc
            );
            assert_eq!(
                alloc.observed,
                AllocObserved::Healthy,
                "[{ctx}] routed non-Healthy alloc {:?}",
                alloc
            );
            let node = state.nodes.get(&alloc.node_id).unwrap();
            assert_ne!(
                node.status,
                NodeStatus::Down,
                "[{ctx}] routed alloc on Down node {:?}",
                node
            );
        }
    }
}

fn step_cluster(
    state: &mut ClusterState,
    agents: &mut BTreeMap<NodeId, SimAgent>,
    now_ms: u64,
    cfg: &ReconcileConfig,
    rng: &mut Rng,
) {
    // Reconcile on leader.
    for cmd in reconcile(state, now_ms, cfg) {
        *state = state.apply(&cmd);
    }
    // Step all non-Down agents.
    let node_ids: Vec<NodeId> = state.nodes.keys().copied().collect();
    for node_id in node_ids {
        if state.nodes[&node_id].status == NodeStatus::Down {
            continue;
        }
        let agent = agents.entry(node_id).or_default();
        let stopped = agent.apply_diff(state, node_id);
        let report = agent.advance_and_report(state, node_id, &stopped, rng);
        for cmd in diff_node_report(state, &report) {
            *state = state.apply(&cmd);
        }
    }
}

#[test]
fn pbt_rolling_deploy_zero_downtime() {
    let cfg = ReconcileConfig {
        drain_grace_ms: 2_000,
        ..Default::default()
    };

    for seed in 0..300u64 {
        let mut rng = Rng::new(seed);
        let mut state = ClusterState::new();
        let mut agents: BTreeMap<NodeId, SimAgent> = BTreeMap::new();

        let num_nodes = rng.range(2, 6);
        for id in 1..=num_nodes {
            // Ample capacity so rolling surge=1 always fits.
            state = add_node(&state, id, 4096, 4000);
        }

        let mut cur_replicas = rng.range(1, 5) as u32;
        state = state.apply(&Command::DeployService {
            spec: make_spec(
                "api",
                "v1-good",
                cur_replicas,
                256,
                250,
                UpdateStrategy::Rolling,
            ),
        });

        let mut now_ms = 0u64;
        // Converge initial deploy.
        for _ in 0..30 {
            now_ms += 500;
            step_cluster(&mut state, &mut agents, now_ms, &cfg, &mut rng);
            check_structural_invariants(&state, &format!("seed={seed} init"));
        }

        let route_key = (Domain("api.example.com".into()), "/".into());
        let initial_routable = derive_routes(&state)
            .routes
            .get(&route_key)
            .map_or(0, Vec::len) as u32;
        assert_eq!(
            initial_routable, cur_replicas,
            "seed={seed} failed to converge initially"
        );

        // Now perform 15 rolling deploys, scale changes, rollbacks, and node drains.
        for op in 0..15u32 {
            let prev_replicas = cur_replicas;
            let action = rng.range(0, 4);
            match action {
                0 => {
                    // New version, same replicas.
                    state = state.apply(&Command::DeployService {
                        spec: make_spec(
                            "api",
                            &format!("v{}-good", op + 2),
                            cur_replicas,
                            256,
                            250,
                            UpdateStrategy::Rolling,
                        ),
                    });
                }
                1 => {
                    // Scale up or down with new version.
                    cur_replicas = rng.range(1, 5) as u32;
                    state = state.apply(&Command::DeployService {
                        spec: make_spec(
                            "api",
                            &format!("v{}-scale-good", op + 2),
                            cur_replicas,
                            256,
                            250,
                            UpdateStrategy::Rolling,
                        ),
                    });
                }
                2 => {
                    // Rollback if history exists.
                    let svc = &state.services[&ServiceName("api".into())];
                    if let Some(prev) = svc.history.last() {
                        cur_replicas = prev.spec.replicas;
                        state = state.apply(&Command::RollbackService {
                            name: ServiceName("api".into()),
                            target_generation: None,
                        });
                    }
                }
                _ => {
                    // Drain one node (leaving at least 1 Ready node), then re-ready others.
                    let target = NodeId(rng.range(1, num_nodes + 1));
                    for id in 1..=num_nodes {
                        let status = if NodeId(id) == target {
                            NodeStatus::Draining
                        } else {
                            NodeStatus::Ready
                        };
                        state = state.apply(&Command::SetNodeStatus {
                            id: NodeId(id),
                            status,
                        });
                    }
                }
            }

            let min_expected = prev_replicas.min(cur_replicas);

            for tick in 0..40 {
                now_ms += 500;
                step_cluster(&mut state, &mut agents, now_ms, &cfg, &mut rng);
                check_structural_invariants(&state, &format!("seed={seed} op={op} tick={tick}"));

                let routable = derive_routes(&state)
                    .routes
                    .get(&route_key)
                    .map_or(0, Vec::len) as u32;
                assert!(
                    routable >= min_expected,
                    "seed={seed} op={op} tick={tick}: ZERO-DOWNTIME VIOLATION! routable={routable} < min_expected={min_expected}\nstate={:#?}",
                    state.allocs
                );
            }

            // Re-enable all nodes and converge before next op.
            for id in 1..=num_nodes {
                state = state.apply(&Command::SetNodeStatus {
                    id: NodeId(id),
                    status: NodeStatus::Ready,
                });
            }
            for _ in 0..30 {
                now_ms += 500;
                step_cluster(&mut state, &mut agents, now_ms, &cfg, &mut rng);
            }

            let svc = &state.services[&ServiceName("api".into())];
            assert_eq!(
                state.allocs.len() as u32,
                cur_replicas,
                "seed={seed} op={op}: stale allocs not cleaned up: {:#?}",
                state.allocs
            );
            assert!(
                state
                    .allocs
                    .values()
                    .all(|a| a.generation == svc.generation && a.observed == AllocObserved::Healthy),
                "seed={seed} op={op}: did not converge to latest generation"
            );
        }
    }
}

#[test]
fn pbt_bad_deploy_never_drains_healthy_generation() {
    let cfg = ReconcileConfig {
        drain_grace_ms: 2_000,
        max_unhealthy_retries: 2,
        ..Default::default()
    };

    for seed in 0..200u64 {
        let mut rng = Rng::new(seed ^ 0xDEAD_BEEF);
        let mut state = ClusterState::new();
        let mut agents: BTreeMap<NodeId, SimAgent> = BTreeMap::new();

        let num_nodes = rng.range(1, 5);
        for id in 1..=num_nodes {
            state = add_node(&state, id, 4096, 4000);
        }
        let replicas = rng.range(1, 4) as u32;
        state = state.apply(&Command::DeployService {
            spec: make_spec(
                "web",
                "v1-good",
                replicas,
                256,
                250,
                UpdateStrategy::Rolling,
            ),
        });

        let mut now_ms = 0u64;
        for _ in 0..30 {
            now_ms += 500;
            step_cluster(&mut state, &mut agents, now_ms, &cfg, &mut rng);
        }

        let gen1_ids: BTreeSet<AllocId> = state.allocs.keys().copied().collect();
        assert_eq!(gen1_ids.len() as u32, replicas);

        // Deploy a broken binary!
        state = state.apply(&Command::DeployService {
            spec: make_spec(
                "web",
                "v2-broken",
                replicas,
                256,
                250,
                UpdateStrategy::Rolling,
            ),
        });

        let before_next_id = state.next_alloc_id;
        for tick in 0..60 {
            now_ms += 500;
            step_cluster(&mut state, &mut agents, now_ms, &cfg, &mut rng);
            check_structural_invariants(&state, &format!("seed={seed} bad tick={tick}"));

            // Every single gen-1 alloc MUST remain Run + Healthy + Routable!
            let routes = derive_routes(&state);
            let routable_ids: BTreeSet<AllocId> = routes
                .routes
                .get(&(Domain("web.example.com".into()), "/".into()))
                .map(|v| v.iter().map(|b| b.alloc_id).collect())
                .unwrap_or_default();
            assert_eq!(
                routable_ids, gen1_ids,
                "seed={seed} tick={tick}: broken deploy disturbed healthy gen1!"
            );
        }

        // Retries must be strictly bounded (no infinite alloc-spawn loop!).
        let spawned = state.next_alloc_id - before_next_id;
        assert!(
            spawned <= cfg.max_unhealthy_retries as u64,
            "seed={seed}: unbounded retries! spawned={spawned}"
        );

        // Now deploy a fix (gen 3) -> must recover and converge with zero downtime!
        state = state.apply(&Command::DeployService {
            spec: make_spec(
                "web",
                "v3-good",
                replicas,
                256,
                250,
                UpdateStrategy::Rolling,
            ),
        });
        for _ in 0..50 {
            now_ms += 500;
            step_cluster(&mut state, &mut agents, now_ms, &cfg, &mut rng);
            let routable = derive_routes(&state)
                .routes
                .get(&(Domain("web.example.com".into()), "/".into()))
                .map_or(0, Vec::len) as u32;
            assert!(
                routable >= replicas,
                "seed={seed}: downtime during recovery"
            );
        }
        assert_eq!(state.allocs.len() as u32, replicas);
        assert!(state.allocs.values().all(|a| a.generation == 3));
    }
}

#[test]
fn pbt_cluster_chaos_convergence() {
    let cfg = ReconcileConfig {
        drain_grace_ms: 1_500,
        max_unhealthy_retries: 2,
        ..Default::default()
    };

    for seed in 0..250u64 {
        let mut rng = Rng::new(seed ^ 0xCAFE_BABE);
        let mut state = ClusterState::new();
        let mut agents: BTreeMap<NodeId, SimAgent> = BTreeMap::new();

        let num_nodes = rng.range(2, 6);
        for id in 1..=num_nodes {
            state = add_node(&state, id, 2048, 2000);
        }

        let svc_names = ["alpha", "beta", "gamma"];
        let mut now_ms = 0u64;

        // 100 steps of chaos: deploys, bad binaries, deletes, rollbacks, crashes, revivals, drains.
        for step in 0..100u32 {
            now_ms += 500;
            match rng.range(0, 8) {
                0 | 1 => {
                    let name = svc_names[rng.range(0, svc_names.len() as u64) as usize];
                    let broken = rng.chance(1, 4);
                    let store = if broken {
                        format!("s{step}-broken")
                    } else {
                        format!("s{step}-good")
                    };
                    let replicas = rng.range(1, 4) as u32;
                    let strategy = if rng.chance(1, 5) {
                        UpdateStrategy::Recreate
                    } else {
                        UpdateStrategy::Rolling
                    };
                    state = state.apply(&Command::DeployService {
                        spec: make_spec(name, &store, replicas, 256, 250, strategy),
                    });
                }
                2 => {
                    let name = svc_names[rng.range(0, svc_names.len() as u64) as usize];
                    state = state.apply(&Command::RollbackService {
                        name: ServiceName(name.into()),
                        target_generation: None,
                    });
                }
                3 => {
                    let name = svc_names[rng.range(0, svc_names.len() as u64) as usize];
                    state = state.apply(&Command::DeleteService {
                        name: ServiceName(name.into()),
                    });
                }
                4 => {
                    // Crash a node (leaving its simulated local units intact as zombies!).
                    let id = NodeId(rng.range(1, num_nodes + 1));
                    state = state.apply(&Command::SetNodeStatus {
                        id,
                        status: NodeStatus::Down,
                    });
                }
                5 => {
                    // Revive a node.
                    let id = NodeId(rng.range(1, num_nodes + 1));
                    state = state.apply(&Command::SetNodeStatus {
                        id,
                        status: NodeStatus::Ready,
                    });
                }
                6 => {
                    // Drain a node.
                    let id = NodeId(rng.range(1, num_nodes + 1));
                    state = state.apply(&Command::SetNodeStatus {
                        id,
                        status: NodeStatus::Draining,
                    });
                }
                _ => {}
            }

            step_cluster(&mut state, &mut agents, now_ms, &cfg, &mut rng);
            check_structural_invariants(&state, &format!("chaos seed={seed} step={step}"));
        }

        // Heal phase: bring all nodes Ready and deploy healthy specs for any broken services.
        for id in 1..=num_nodes {
            state = state.apply(&Command::SetNodeStatus {
                id: NodeId(id),
                status: NodeStatus::Ready,
            });
        }
        let broken_svcs: Vec<_> = state
            .services
            .values()
            .filter(|s| s.spec.store_path.0.contains("broken"))
            .map(|s| (s.name.0.clone(), s.spec.replicas, s.spec.strategy))
            .collect();
        for (name, replicas, strategy) in broken_svcs {
            state = state.apply(&Command::DeployService {
                spec: make_spec(&name, "final-good", replicas, 256, 250, strategy),
            });
        }

        // Run convergence loop.
        for _ in 0..80 {
            now_ms += 500;
            step_cluster(&mut state, &mut agents, now_ms, &cfg, &mut rng);
            check_structural_invariants(&state, &format!("chaos seed={seed} heal"));
        }

        // Verify full convergence:
        // 1. Every live service has exact replicas healthy at latest generation.
        for svc in state.services.values() {
            let matching: Vec<_> = state
                .allocs
                .values()
                .filter(|a| a.service == svc.name)
                .collect();
            assert_eq!(
                matching.len() as u32,
                svc.spec.replicas,
                "chaos seed={seed}: service {:?} did not converge: {:#?}",
                svc.name,
                matching
            );
            assert!(
                matching
                    .iter()
                    .all(|a| a.generation == svc.generation && a.observed == AllocObserved::Healthy),
                "chaos seed={seed}: service {:?} has non-healthy/old allocs: {:#?}",
                svc.name,
                matching
            );
        }

        // 2. Zero allocs for deleted services.
        for alloc in state.allocs.values() {
            assert!(
                state.services.contains_key(&alloc.service),
                "chaos seed={seed}: leaked alloc for deleted service {:?}",
                alloc
            );
        }

        // 3. Zero zombie units on ANY node!
        for id in 1..=num_nodes {
            let node_id = NodeId(id);
            let expected: BTreeSet<AllocId> = state
                .allocs
                .values()
                .filter(|a| a.node_id == node_id)
                .map(|a| a.id)
                .collect();
            let actual: BTreeSet<AllocId> = agents
                .entry(node_id)
                .or_default()
                .units
                .keys()
                .copied()
                .collect();
            assert_eq!(
                actual, expected,
                "chaos seed={seed}: zombie/missing units on node {:?}",
                node_id
            );
        }
    }
}

#[test]
fn test_recreate_on_full_single_node() {
    let cfg = ReconcileConfig {
        drain_grace_ms: 1_000,
        ..Default::default()
    };
    let mut rng = Rng::new(42);
    let mut state = ClusterState::new();
    let mut agents = BTreeMap::new();

    // 1 node with 1024 MB; service needs 700 MB (2 copies cannot coexist!).
    state = add_node(&state, 1, 1024, 1000);
    state = state.apply(&Command::DeployService {
        spec: make_spec("big", "v1-good", 1, 700, 500, UpdateStrategy::Recreate),
    });

    let mut now_ms = 0u64;
    for _ in 0..20 {
        now_ms += 500;
        step_cluster(&mut state, &mut agents, now_ms, &cfg, &mut rng);
        check_structural_invariants(&state, "recreate v1");
    }
    assert_eq!(state.allocs.len(), 1);

    // Deploy v2: Recreate must drain -> stop -> prune v1, then start v2 without overcommitting.
    state = state.apply(&Command::DeployService {
        spec: make_spec("big", "v2-good", 1, 700, 500, UpdateStrategy::Recreate),
    });
    for _ in 0..30 {
        now_ms += 500;
        step_cluster(&mut state, &mut agents, now_ms, &cfg, &mut rng);
        check_structural_invariants(&state, "recreate v2");
    }

    assert_eq!(state.allocs.len(), 1);
    let alloc = state.allocs.values().next().unwrap();
    assert_eq!(alloc.generation, 2);
    assert_eq!(alloc.observed, AllocObserved::Healthy);
}

#[test]
fn test_liveness_tracker_off_raft_transitions() {
    let mut state = ClusterState::new();
    state = add_node(&state, 1, 1024, 1000);
    state = add_node(&state, 2, 1024, 1000);

    let mut liveness = LivenessTracker::new();
    liveness.reset_for_leader(&state, 1_000);

    // Within grace period -> 0 Raft commands!
    assert!(liveness.check_liveness(&state, 5_000, 5_000).is_empty());

    // Node 1 sends heartbeat; node 2 goes silent past timeout.
    liveness.record_heartbeat(NodeId(1), 6_000);
    let cmds = liveness.check_liveness(&state, 7_000, 5_000);
    assert_eq!(
        cmds,
        vec![Command::SetNodeStatus {
            id: NodeId(2),
            status: NodeStatus::Down
        }]
    );
    for c in &cmds {
        state = state.apply(c);
    }

    // Steady state while node 2 stays Down -> 0 Raft commands!
    assert!(liveness.check_liveness(&state, 8_000, 5_000).is_empty());

    // Node 2 sends heartbeat -> flips back to Ready.
    liveness.record_heartbeat(NodeId(2), 9_000);
    let cmds = liveness.check_liveness(&state, 9_500, 5_000);
    assert_eq!(
        cmds,
        vec![Command::SetNodeStatus {
            id: NodeId(2),
            status: NodeStatus::Ready
        }]
    );
}

#[test]
fn test_spread_placement_across_nodes() {
    let cfg = ReconcileConfig::default();
    let mut state = ClusterState::new();
    state = add_node(&state, 1, 4096, 4000);
    state = add_node(&state, 2, 4096, 4000);
    state = add_node(&state, 3, 4096, 4000);
    state = state.apply(&Command::DeployService {
        spec: make_spec("api", "v1-good", 3, 256, 250, UpdateStrategy::Rolling),
    });

    for cmd in reconcile(&state, 0, &cfg) {
        state = state.apply(&cmd);
    }

    let nodes_used: BTreeSet<NodeId> = state.allocs.values().map(|a| a.node_id).collect();
    assert_eq!(
        nodes_used,
        BTreeSet::from([NodeId(1), NodeId(2), NodeId(3)])
    );
}

#[test]
fn test_shared_secret_rotation_rolls_all_referencing_services_zero_downtime() {
    use alakir_core::types::SecretName;

    let cfg = ReconcileConfig {
        drain_grace_ms: 1_000,
        ..Default::default()
    };
    let mut rng = Rng::new(77);
    let mut state = ClusterState::new();
    let mut agents = BTreeMap::new();
    state = add_node(&state, 1, 4096, 4000);
    state = add_node(&state, 2, 4096, 4000);

    let shared = SecretName("db_url".into());
    state = state.apply(&Command::SetSecret {
        name: shared.clone(),
        encrypted_blob: b"enc-v1".to_vec(),
    });

    // Two services share the same secret: `web` via secret_env, `worker` via file secrets.
    let mut web_spec = make_spec("web", "v1-good", 2, 256, 250, UpdateStrategy::Rolling);
    web_spec
        .secret_env
        .insert("DATABASE_URL".into(), shared.clone());
    let mut worker_spec = make_spec("worker", "v1-good", 1, 256, 250, UpdateStrategy::Rolling);
    worker_spec.secrets.push(shared.clone());

    state = state.apply(&Command::DeployService { spec: web_spec });
    state = state.apply(&Command::DeployService { spec: worker_spec });

    let mut now_ms = 0u64;
    for _ in 0..25 {
        now_ms += 500;
        step_cluster(&mut state, &mut agents, now_ms, &cfg, &mut rng);
    }
    let v1_allocs: BTreeSet<AllocId> = state.allocs.keys().copied().collect();
    assert_eq!(v1_allocs.len(), 3);
    assert!(
        state
            .allocs
            .values()
            .all(|a| a.secret_versions[&shared] == 1)
    );

    // Rotate shared secret -> BOTH services must roll to secret version 2 with zero downtime!
    state = state.apply(&Command::SetSecret {
        name: shared.clone(),
        encrypted_blob: b"enc-v2".to_vec(),
    });
    let web_route = (Domain("web.example.com".into()), "/".into());
    for _ in 0..40 {
        now_ms += 500;
        step_cluster(&mut state, &mut agents, now_ms, &cfg, &mut rng);
        check_structural_invariants(&state, "secret rotation");
        let routable = derive_routes(&state)
            .routes
            .get(&web_route)
            .map_or(0, Vec::len);
        assert!(
            routable >= 2,
            "zero-downtime violated during secret rotation"
        );
    }

    assert_eq!(state.allocs.len(), 3);
    assert!(state.allocs.keys().all(|id| !v1_allocs.contains(id)));
    assert!(
        state
            .allocs
            .values()
            .all(|a| a.secret_versions[&shared] == 2 && a.observed == AllocObserved::Healthy)
    );
}

#[derive(Debug)]
struct ClusterSwarmProfile {
    num_nodes: u64,
    tight_capacity: bool,
    drain_grace_ms: u64,
    max_unhealthy_retries: u32,
    use_labels: bool,
    allow_scale_zero: bool,
    w_deploy_good: u64,
    w_deploy_bad: u64,
    w_rollback: u64,
    w_delete: u64,
    w_crash: u64,
    w_revive: u64,
    w_drain: u64,
    w_recreate: u64,
}

impl ClusterSwarmProfile {
    fn sample(rng: &mut Rng) -> Self {
        Self {
            num_nodes: rng.range(1, 8),
            tight_capacity: rng.coin(),
            drain_grace_ms: *rng.pick(&[0, 250, 1_000, 3_000, 10_000]),
            max_unhealthy_retries: rng.range(1, 5) as u32,
            use_labels: rng.coin(),
            allow_scale_zero: rng.coin(),
            w_deploy_good: rng.range(2, 10),
            w_deploy_bad: rng.swarm_weight(6),
            w_rollback: rng.swarm_weight(5),
            w_delete: rng.swarm_weight(4),
            w_crash: rng.swarm_weight(6),
            w_revive: rng.range(2, 8),
            w_drain: rng.swarm_weight(6),
            w_recreate: rng.swarm_weight(6),
        }
    }
}

#[test]
fn pbt_swarm_cluster_chaos() {
    #[derive(Clone, Copy)]
    enum Op {
        DeployGood,
        DeployBad,
        Rollback,
        Delete,
        Crash,
        Revive,
        Drain,
    }

    for seed in 0..400u64 {
        let mut rng = Rng::new(seed ^ 0x5A17_C105);
        let profile = ClusterSwarmProfile::sample(&mut rng);
        let cfg = ReconcileConfig {
            drain_grace_ms: profile.drain_grace_ms,
            max_unhealthy_retries: profile.max_unhealthy_retries,
            ..Default::default()
        };
        let ctx = format!("cluster-swarm seed={seed} profile={profile:?}");

        let mut state = ClusterState::new();
        let mut agents: BTreeMap<NodeId, SimAgent> = BTreeMap::new();

        for id in 1..=profile.num_nodes {
            let (mem, cpu) = if profile.tight_capacity {
                (rng.range(512, 1025), rng.range(500, 1001) as u32)
            } else {
                (4096, 4000)
            };
            let mut labels = BTreeMap::new();
            if profile.use_labels {
                let zone = if id % 2 == 0 { "a" } else { "b" };
                labels.insert("zone".into(), zone.into());
            }
            state = state.apply(&Command::AddNode {
                id: NodeId(id),
                role: if id <= 3 {
                    NodeRole::Voter
                } else {
                    NodeRole::Worker
                },
                wg_pubkey: format!("pub-{id}"),
                control_addr: format!("192.0.2.{id}:7400"),
                labels,
                capacity: Resources::new(mem, cpu),
            });
        }

        let ops = [
            (Op::DeployGood, profile.w_deploy_good),
            (Op::DeployBad, profile.w_deploy_bad),
            (Op::Rollback, profile.w_rollback),
            (Op::Delete, profile.w_delete),
            (Op::Crash, profile.w_crash),
            (Op::Revive, profile.w_revive),
            (Op::Drain, profile.w_drain),
        ];
        let svc_names = ["s1", "s2", "s3", "s4"];
        let mut now_ms = 0u64;

        for step in 0..90u32 {
            now_ms += *rng.pick(&[100, 500, 1_500]);
            if let Some(op) = rng.weighted_pick(&ops) {
                let name = *rng.pick(&svc_names);
                match op {
                    Op::DeployGood | Op::DeployBad => {
                        let bad = matches!(op, Op::DeployBad);
                        let min_rep = if profile.allow_scale_zero { 0 } else { 1 };
                        let replicas = rng.range(min_rep, 5) as u32;
                        let strategy =
                            if profile.w_recreate > 0 && rng.chance(profile.w_recreate, 10) {
                                UpdateStrategy::Recreate
                            } else {
                                UpdateStrategy::Rolling
                            };
                        let mem = if profile.tight_capacity {
                            *rng.pick(&[256, 384, 512])
                        } else {
                            256
                        };
                        let mut spec = make_spec(
                            name,
                            &format!("s{step}-{}", if bad { "broken" } else { "good" }),
                            replicas,
                            mem,
                            250,
                            strategy,
                        );
                        if profile.use_labels && rng.coin() {
                            spec.placement
                                .insert("zone".into(), (*rng.pick(&["a", "b"])).into());
                        }
                        state = state.apply(&Command::DeployService { spec });
                    }
                    Op::Rollback => {
                        state = state.apply(&Command::RollbackService {
                            name: ServiceName(name.into()),
                            target_generation: None,
                        });
                    }
                    Op::Delete => {
                        state = state.apply(&Command::DeleteService {
                            name: ServiceName(name.into()),
                        });
                    }
                    Op::Crash => {
                        let id = NodeId(rng.range(1, profile.num_nodes + 1));
                        state = state.apply(&Command::SetNodeStatus {
                            id,
                            status: NodeStatus::Down,
                        });
                    }
                    Op::Revive => {
                        let id = NodeId(rng.range(1, profile.num_nodes + 1));
                        state = state.apply(&Command::SetNodeStatus {
                            id,
                            status: NodeStatus::Ready,
                        });
                    }
                    Op::Drain => {
                        let id = NodeId(rng.range(1, profile.num_nodes + 1));
                        state = state.apply(&Command::SetNodeStatus {
                            id,
                            status: NodeStatus::Draining,
                        });
                    }
                }
            }

            step_cluster(&mut state, &mut agents, now_ms, &cfg, &mut rng);
            check_structural_invariants(&state, &ctx);
        }

        // Heal all nodes & fix broken services.
        for id in 1..=profile.num_nodes {
            state = state.apply(&Command::SetNodeStatus {
                id: NodeId(id),
                status: NodeStatus::Ready,
            });
        }
        let broken: Vec<_> = state
            .services
            .values()
            .filter(|s| s.spec.store_path.0.contains("broken"))
            .map(|s| {
                let mut fixed = s.spec.clone();
                fixed.store_path = StorePath("/nix/store/final-good".into());
                fixed
            })
            .collect();
        for spec in broken {
            state = state.apply(&Command::DeployService { spec });
        }

        for _ in 0..80 {
            now_ms += 1_000;
            step_cluster(&mut state, &mut agents, now_ms, &cfg, &mut rng);
            check_structural_invariants(&state, &ctx);
        }

        // Universal post-heal invariants (hold even under tight capacity & label pinning!):
        // 1. Zero allocs for deleted services.
        for a in state.allocs.values() {
            assert!(
                state.services.contains_key(&a.service),
                "[{ctx}] leaked alloc for deleted service {:?}",
                a
            );
        }
        // 2. Zero zombie local units on ANY node.
        for id in 1..=profile.num_nodes {
            let nid = NodeId(id);
            let expected: BTreeSet<AllocId> = state
                .allocs
                .values()
                .filter(|a| a.node_id == nid)
                .map(|a| a.id)
                .collect();
            let actual: BTreeSet<AllocId> = agents
                .entry(nid)
                .or_default()
                .units
                .keys()
                .copied()
                .collect();
            assert_eq!(
                actual, expected,
                "[{ctx}] zombie/missing units on {:?}",
                nid
            );
        }
        // 3. When capacity is ample and no labels block placement, exact replica convergence holds.
        if !profile.tight_capacity && !profile.use_labels {
            for svc in state.services.values() {
                let matching: Vec<_> = state
                    .allocs
                    .values()
                    .filter(|a| a.service == svc.name)
                    .collect();
                assert_eq!(
                    matching.len() as u32,
                    svc.spec.replicas,
                    "[{ctx}] service {:?} replica mismatch",
                    svc.name
                );
                assert!(
                    matching
                        .iter()
                        .all(|a| a.generation == svc.generation
                            && a.observed == AllocObserved::Healthy),
                    "[{ctx}] service {:?} not converged to healthy latest gen",
                    svc.name
                );
            }
        }
    }
}
