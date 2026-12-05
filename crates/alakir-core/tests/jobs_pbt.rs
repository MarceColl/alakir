mod common;

use std::collections::{BTreeMap, BTreeSet};

use alakir_core::diff::{UnitAction, derive_routes, diff_units};
use alakir_core::engine::{EngineConfig, NodeEffect, NodeEngine, NodeEvent};
use alakir_core::raft::MembershipConfig;
use alakir_core::schedule::{ReconcileConfig, reconcile};
use alakir_core::state::{ClusterState, Command};
use alakir_core::types::{
    AllocDesired, AllocId, AllocKind, AllocObserved, ConcurrencyPolicy, CronJob, CronName, Domain,
    HealthCheck, JobSpec, JobStatus, JobTrigger, NodeId, NodeRole, NodeStatus, Resources, Route,
    ServiceName, ServiceSpec, StorePath, UpdateStrategy,
};

use common::Rng;

fn job_spec(name: &str, store: &str, max_retries: u32) -> JobSpec {
    JobSpec {
        name: name.into(),
        store_path: StorePath(format!("/nix/store/{store}")),
        exec: vec!["bin/run".into()],
        resources: Resources::new(128, 100),
        env: BTreeMap::new(),
        secrets: Vec::new(),
        secret_env: BTreeMap::new(),
        databases: Vec::new(),
        placement: BTreeMap::new(),
        max_retries,
        capabilities: None,
        internal_ci: false,
    }
}

fn svc_spec(name: &str, store: &str, replicas: u32, pre_deploy: Option<JobSpec>) -> ServiceSpec {
    ServiceSpec {
        name: ServiceName(name.into()),
        store_path: StorePath(format!("/nix/store/{store}")),
        exec: vec!["bin/web".into()],
        replicas,
        routes: vec![Route {
            host: Domain(format!("{name}.example.com")),
            path_prefix: "/".into(),
        }],
        healthcheck: Some(HealthCheck::Tcp),
        resources: Resources::new(256, 200),
        env: BTreeMap::new(),
        secrets: Vec::new(),
        secret_env: BTreeMap::new(),
        databases: Vec::new(),
        placement: BTreeMap::new(),
        strategy: UpdateStrategy::Rolling,
        internal_port: None,
        pre_deploy,
        capabilities: None,
        internal_ci: false,
    }
}

fn add_nodes(mut s: ClusterState, count: u64) -> ClusterState {
    for id in 1..=count {
        s = s.apply(&Command::AddNode {
            id: NodeId(id),
            role: NodeRole::Voter,
            wg_pubkey: format!("pk-{id}"),
            control_addr: format!("10.0.0.{id}:7401"),
            labels: BTreeMap::new(),
            capacity: Resources::new(2048, 2000),
        });
    }
    s
}

fn apply_all(mut s: ClusterState, cmds: Vec<Command>) -> ClusterState {
    for c in cmds {
        s = s.apply(&c);
    }
    s
}

#[test]
fn test_pre_deploy_migration_gate_and_failed_migration_safety() {
    let cfg = ReconcileConfig::default();
    let mut s = add_nodes(ClusterState::new(), 2);

    // Gen 1 deployed without pre_deploy -> 2 healthy serving allocs.
    s = s.apply(&Command::DeployService {
        spec: svc_spec("web", "web-v1", 2, None),
    });
    s = apply_all(s.clone(), reconcile(&s, 1_000, &cfg));
    for id in s.allocs.keys().copied().collect::<Vec<_>>() {
        s = s.apply(&Command::ReportAlloc {
            id,
            observed: AllocObserved::Healthy,
        });
    }
    assert_eq!(derive_routes(&s).routes.values().next().unwrap().len(), 2);

    // Gen 2 deployed WITH pre_deploy migration -> NO gen-2 serving allocs may start yet!
    s = s.apply(&Command::DeployService {
        spec: svc_spec(
            "web",
            "web-v2",
            2,
            Some(job_spec("migrate-v2", "mig-v2", 2)),
        ),
    });
    s = apply_all(s.clone(), reconcile(&s, 2_000, &cfg));
    assert!(
        s.allocs
            .values()
            .filter(|a| a.kind == AllocKind::Service && a.generation == 2)
            .count()
            == 0,
        "gen-2 serving allocs must not start before pre_deploy succeeds"
    );
    let mig_alloc = s
        .allocs
        .values()
        .find(|a| matches!(a.kind, AllocKind::OneShot { .. }))
        .expect("pre_deploy oneshot alloc created")
        .id;
    // Gen 1 remains 100% healthy and routable while migration runs.
    assert_eq!(derive_routes(&s).routes.values().next().unwrap().len(), 2);

    // Migration succeeds -> reconcile cleans up oneshot AND starts gen-2 rolling deploy!
    s = s.apply(&Command::ReportAlloc {
        id: mig_alloc,
        observed: AllocObserved::Succeeded,
    });
    s = apply_all(s.clone(), reconcile(&s, 3_000, &cfg));
    assert_eq!(s.allocs[&mig_alloc].desired, AllocDesired::Stop);
    assert!(
        s.jobs.values().any(|j| j.status == JobStatus::Succeeded),
        "migration job should be Succeeded"
    );
    // Now reconcile starts gen-2 serving allocs!
    s = apply_all(s.clone(), reconcile(&s, 3_500, &cfg));
    assert!(
        s.allocs
            .values()
            .any(|a| a.kind == AllocKind::Service && a.generation == 2),
        "gen-2 serving allocs must start once pre_deploy succeeded"
    );
    // Complete gen-2 rollout.
    for _ in 0..4 {
        for id in s
            .allocs
            .values()
            .filter(|a| a.kind == AllocKind::Service && a.desired == AllocDesired::Run)
            .map(|a| a.id)
            .collect::<Vec<_>>()
        {
            s = s.apply(&Command::ReportAlloc {
                id,
                observed: AllocObserved::Healthy,
            });
        }
        s = apply_all(s.clone(), reconcile(&s, 20_000, &cfg));
    }

    // Gen 3 deployed with a permanently FAILING pre_deploy migration -> gen-2 stays untouched!
    s = s.apply(&Command::DeployService {
        spec: svc_spec(
            "web",
            "web-v3",
            2,
            Some(job_spec("migrate-v3-bad", "mig-bad", 2)),
        ),
    });
    for attempt in 0..4u64 {
        s = apply_all(s.clone(), reconcile(&s, 30_000 + attempt * 1_000, &cfg));
        let oneshots: Vec<AllocId> = s
            .allocs
            .values()
            .filter(|a| {
                matches!(a.kind, AllocKind::OneShot { .. }) && a.desired == AllocDesired::Run
            })
            .map(|a| a.id)
            .collect();
        for id in oneshots {
            s = s.apply(&Command::ReportAlloc {
                id,
                observed: AllocObserved::Unhealthy("exit code 1".into()),
            });
        }
    }
    let mig3 = s
        .jobs
        .values()
        .find(|j| matches!(&j.trigger, JobTrigger::PreDeploy { generation: 3, .. }))
        .unwrap();
    assert!(matches!(mig3.status, JobStatus::Failed(_)));
    assert_eq!(mig3.attempts, 2);
    assert_eq!(
        s.allocs
            .values()
            .filter(|a| a.kind == AllocKind::Service && a.generation == 3)
            .count(),
        0,
        "failed migration must block gen-3 serving allocs"
    );
    assert_eq!(
        derive_routes(&s).routes.values().next().unwrap().len(),
        2,
        "gen-2 must remain 100% routable after failed gen-3 migration"
    );
}

#[test]
fn test_oneshot_node_loss_failover_and_zombie_cleanup() {
    let cfg = ReconcileConfig::default();
    let mut s = add_nodes(ClusterState::new(), 2);

    s = s.apply(&Command::RunJob {
        spec: job_spec("backup", "backup-bin", 3),
        trigger: JobTrigger::Manual,
        now_ms: 1_000,
    });
    s = apply_all(s.clone(), reconcile(&s, 1_000, &cfg));

    let first_alloc = s.allocs.values().next().unwrap().clone();
    let lost_node = first_alloc.node_id;
    assert_eq!(first_alloc.port, 0);

    // Node running the one-shot dies mid-execution!
    s = s.apply(&Command::SetNodeStatus {
        id: lost_node,
        status: NodeStatus::Down,
    });
    s = apply_all(s.clone(), reconcile(&s, 2_000, &cfg));

    // Old alloc is pruned, replacement attempt #2 lands on the surviving Ready node!
    assert!(!s.allocs.contains_key(&first_alloc.id));
    let second_alloc = s
        .allocs
        .values()
        .next()
        .expect("replacement alloc scheduled");
    assert_ne!(second_alloc.node_id, lost_node);
    let job = s.jobs.values().next().unwrap();
    assert_eq!(job.attempts, 2);
    assert_eq!(
        job.status,
        JobStatus::Running {
            alloc_id: second_alloc.id
        }
    );

    // Partitioned old node reconnects still running its stale zombie unit -> diff_units kills it!
    let mut stale_local = BTreeSet::new();
    stale_local.insert(first_alloc.id);
    assert_eq!(
        diff_units(&s, lost_node, &stale_local),
        vec![UnitAction::StopAndClean(first_alloc.id)]
    );

    // Surviving node reports Succeeded -> job terminates cleanly and stops unit.
    let second_id = second_alloc.id;
    s = s.apply(&Command::ReportAlloc {
        id: second_id,
        observed: AllocObserved::Succeeded,
    });
    s = apply_all(s.clone(), reconcile(&s, 3_000, &cfg));
    assert_eq!(s.jobs.values().next().unwrap().status, JobStatus::Succeeded);
    assert_eq!(s.allocs[&second_id].desired, AllocDesired::Stop);
}

#[test]
fn test_cron_forbid_and_replace_policies() {
    let cfg = ReconcileConfig::default();
    let mut s = add_nodes(ClusterState::new(), 2);

    // 1. Forbid policy: every minute cron.
    s = s.apply(&Command::UpsertCron {
        cron: CronJob {
            name: CronName("sync".into()),
            schedule: "* * * * *".into(),
            job: job_spec("sync", "sync-bin", 2),
            concurrency: ConcurrencyPolicy::Forbid,
            paused: false,
            created_at_ms: 60_000,
            last_scheduled_slot_ms: None,
        },
    });
    // Slot 1 at 00:01:00 -> scheduled and running.
    s = apply_all(s.clone(), reconcile(&s, 60_000, &cfg));
    assert_eq!(s.jobs.len(), 1);
    let first_job_id = *s.jobs.keys().next().unwrap();

    // Slot 2 at 00:02:00 arrives while slot 1 is still Running -> Forbid blocks 2nd run!
    s = apply_all(s.clone(), reconcile(&s, 120_000, &cfg));
    assert_eq!(
        s.jobs.len(),
        1,
        "Forbid must not start overlapping cron run"
    );

    // 2. Replace policy: every minute cron.
    s = s.apply(&Command::UpsertCron {
        cron: CronJob {
            name: CronName("refresh".into()),
            schedule: "* * * * *".into(),
            job: job_spec("refresh", "refresh-bin", 2),
            concurrency: ConcurrencyPolicy::Replace,
            paused: false,
            created_at_ms: 60_000,
            last_scheduled_slot_ms: None,
        },
    });
    s = apply_all(s.clone(), reconcile(&s, 60_000, &cfg));
    let r1 = s
        .jobs
        .values()
        .find(|j| matches!(&j.trigger, JobTrigger::Cron { name, .. } if name.0 == "refresh"))
        .unwrap()
        .clone();
    let JobStatus::Running { alloc_id: r1_alloc } = r1.status else {
        panic!("expected running cron job");
    };

    // Slot 2 at 00:02:00 arrives -> Replace stops old alloc and launches new run!
    s = apply_all(s.clone(), reconcile(&s, 120_000, &cfg));
    assert_eq!(s.allocs[&r1_alloc].desired, AllocDesired::Stop);
    assert!(matches!(s.jobs[&r1.id].status, JobStatus::Failed(_)));
    let active_refresh: Vec<_> = s
        .jobs
        .values()
        .filter(|j| {
            !j.status.is_terminal()
                && matches!(&j.trigger, JobTrigger::Cron { name, .. } if name.0 == "refresh")
        })
        .collect();
    assert_eq!(active_refresh.len(), 1);
    assert_ne!(active_refresh[0].id, first_job_id);
}

#[test]
fn pbt_cron_and_oneshot_chaos_across_leader_failovers() {
    // Multi-node Raft + NodeEngine chaos PBT proving:
    // - No duplicate cron firing for any (cron, slot) across leader crashes & partitions
    // - No missed cron firing after cluster heals
    // - One-shot node-loss failover converges cleanly to Succeeded
    // - Pure node resource capacity invariant never violated
    for seed in 0..40u64 {
        let mut rng = Rng::new(seed ^ 0xC001_D00D);
        let voters = vec![NodeId(1), NodeId(2), NodeId(3)];
        let membership = MembershipConfig::new(voters.clone());
        let mut cfg = EngineConfig::default();
        cfg.raft.election_timeout_min = 4;
        cfg.raft.election_timeout_max = 8;
        cfg.raft.heartbeat_interval = 2;
        cfg.node_timeout_ms = 20;

        let mut nodes: BTreeMap<NodeId, NodeEngine> = voters
            .iter()
            .map(|&id| {
                (
                    id,
                    NodeEngine::new(id, cfg, membership.clone(), seed + id.0 * 31),
                )
            })
            .collect();
        let mut down: BTreeSet<NodeId> = BTreeSet::new();
        let mut in_flight: Vec<(
            NodeId,
            NodeId,
            alakir_core::raft::RaftMsg<Command, ClusterState>,
        )> = Vec::new();
        let mut now_ms: u64 = 60_000;

        let drive = |nodes: &mut BTreeMap<NodeId, NodeEngine>,
                     down: &BTreeSet<NodeId>,
                     in_flight: &mut Vec<(
            NodeId,
            NodeId,
            alakir_core::raft::RaftMsg<Command, ClusterState>,
        )>,
                     now_ms: u64| {
            let batch = std::mem::take(in_flight);
            for (from, to, msg) in batch {
                if down.contains(&to) {
                    continue;
                }
                if let Some(n) = nodes.get_mut(&to) {
                    for eff in n.step(NodeEvent::RaftMessage { from, msg, now_ms }) {
                        if let NodeEffect::SendRaft { to: dst, msg: m } = eff {
                            in_flight.push((to, dst, m));
                        }
                    }
                }
            }
            for (&id, n) in nodes.iter_mut() {
                if down.contains(&id) {
                    continue;
                }
                for eff in n.step(NodeEvent::Tick { now_ms }) {
                    if let NodeEffect::SendRaft { to: dst, msg: m } = eff {
                        in_flight.push((id, dst, m));
                    }
                }
            }
        };

        // Bootstrap leader + register all 3 nodes + install a Forbid cron every minute.
        for _ in 0..30 {
            drive(&mut nodes, &down, &mut in_flight, now_ms);
        }
        let leader = nodes
            .values()
            .find(|n| n.is_leader())
            .expect("initial leader")
            .id;
        for id in 1..=3u64 {
            for eff in nodes
                .get_mut(&leader)
                .unwrap()
                .step(NodeEvent::Propose(Command::AddNode {
                    id: NodeId(id),
                    role: NodeRole::Voter,
                    wg_pubkey: format!("k{id}"),
                    control_addr: format!("10.0.0.{id}:7401"),
                    labels: BTreeMap::new(),
                    capacity: Resources::new(1024, 1000),
                }))
            {
                if let NodeEffect::SendRaft { to, msg } = eff {
                    in_flight.push((leader, to, msg));
                }
            }
        }
        for eff in nodes
            .get_mut(&leader)
            .unwrap()
            .step(NodeEvent::Propose(Command::UpsertCron {
                cron: CronJob {
                    name: CronName("tick".into()),
                    schedule: "* * * * *".into(),
                    job: job_spec("tick", "tick-bin", 4),
                    concurrency: ConcurrencyPolicy::Forbid,
                    paused: false,
                    created_at_ms: 120_000,
                    last_scheduled_slot_ms: None,
                },
            }))
        {
            if let NodeEffect::SendRaft { to, msg } = eff {
                in_flight.push((leader, to, msg));
            }
        }

        // Simulate 4 cron minutes with random single-node crashes (including leader crashes!),
        // then heal and hold wall-clock inside minute 300_000 for final settle ticks.
        for step in 0..125u64 {
            now_ms = if step < 90 {
                120_000 + (step / 25) * 60_000 + (step % 25) * 5
            } else {
                300_000 + (step - 90) * 5
            };
            // Randomly crash/revive at most 1 voter (preserving Raft majority).
            if step % 15 == 5 && step < 90 {
                down.clear();
                let victim = NodeId(1 + (rng.next_u64() % 3));
                down.insert(victim);
            } else if step >= 90 {
                down.clear();
            }

            drive(&mut nodes, &down, &mut in_flight, now_ms);

            // Live nodes report heartbeats + finish running one-shots after a couple ticks.
            if let Some(lid) = nodes
                .values()
                .find(|n| !down.contains(&n.id) && n.is_leader())
                .map(|n| n.id)
            {
                let reports: Vec<alakir_core::types::NodeReport> = voters
                    .iter()
                    .filter(|id| !down.contains(id))
                    .map(|&nid| {
                        let st = &nodes[&nid].state;
                        let mut allocs = BTreeMap::new();
                        for a in st.allocs.values().filter(|a| a.node_id == nid) {
                            if a.desired == AllocDesired::Stop {
                                allocs.insert(a.id, AllocObserved::Stopped);
                            } else if matches!(a.kind, AllocKind::OneShot { .. }) && step % 3 == 0 {
                                allocs.insert(a.id, AllocObserved::Succeeded);
                            }
                        }
                        alakir_core::types::NodeReport {
                            node_id: nid,
                            allocs,
                        }
                    })
                    .collect();
                for report in reports {
                    for eff in nodes
                        .get_mut(&lid)
                        .unwrap()
                        .step(NodeEvent::Heartbeat { report, now_ms })
                    {
                        if let NodeEffect::SendRaft { to, msg } = eff {
                            in_flight.push((lid, to, msg));
                        }
                    }
                }
            }

            // Safety invariants checked on EVERY node EVERY tick!
            for n in nodes.values() {
                // 1. No duplicate (cron, slot_ms) ever committed.
                let mut seen_slots = BTreeSet::new();
                let mut active_forbid = 0usize;
                for j in n.state.jobs.values() {
                    if let JobTrigger::Cron { name, slot_ms } = &j.trigger {
                        assert!(
                            seen_slots.insert((name.clone(), *slot_ms)),
                            "seed={seed}: duplicate cron slot ({}, {})!",
                            name.0,
                            slot_ms
                        );
                        if !j.status.is_terminal() {
                            active_forbid += 1;
                        }
                    }
                }
                assert!(
                    active_forbid <= 1,
                    "seed={seed}: Forbid policy violated with {active_forbid} concurrent runs"
                );
                // 2. Pure capacity invariant.
                for (&nid, node) in &n.state.nodes {
                    let used = n.state.used_resources(nid);
                    assert!(
                        used.memory_mb <= node.capacity.memory_mb
                            && used.cpu_millicores <= node.capacity.cpu_millicores,
                        "seed={seed}: node {nid:?} overcommitted"
                    );
                }
            }
        }

        // After healing, latest due slot (300_000 ms) must have fired and converged to Succeeded!
        let leader_state = &nodes
            .values()
            .find(|n| n.is_leader())
            .expect("leader after heal")
            .state;
        assert!(
            leader_state.crons[&CronName("tick".into())]
                .last_scheduled_slot_ms
                .is_some_and(|s| s >= 300_000),
            "seed={seed}: latest cron slot missed after failover: {:?}",
            leader_state.crons[&CronName("tick".into())].last_scheduled_slot_ms
        );
        assert!(
            leader_state
                .jobs
                .values()
                .all(|j| j.status == JobStatus::Succeeded),
            "seed={seed}: all healed cron jobs should succeed: {:?}",
            leader_state.jobs
        );
    }
}
