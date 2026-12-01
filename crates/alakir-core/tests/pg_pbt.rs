use std::collections::{BTreeMap, BTreeSet};

use alakir_core::diff::derive_service_map;
use alakir_core::engine::{EngineConfig, NodeEffect, NodeEngine, NodeEvent};
use alakir_core::pg::{
    PgDecision, PgLocalState, active_primary, decide_pg_action, failover_barrier,
    format_sync_standby_names, parse_pg_lsn, pg_app_name, pg_holder_id, pg_lease_name,
    pg_service_name,
};
use alakir_core::raft::MembershipConfig;
use alakir_core::state::{ClusterState, Command, CommandOutcome};
use alakir_core::types::{
    DbName, NodeId, NodeReport, NodeRole, PgMemberState, PgRole, PgSpec, Resources, SecretName,
    ServiceName, ServiceSpec, StorePath, UpdateStrategy, db_password_secret_name,
    db_repl_secret_name, db_url_secret_name,
};

struct Rng(u64);
impl Rng {
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
}

fn add_node(state: &mut ClusterState, id: u64) {
    state.apply_mut(&Command::AddNode {
        id: NodeId(id),
        role: NodeRole::Voter,
        wg_pubkey: format!("pk-{id}"),
        control_addr: format!("10.0.0.{id}:7401"),
        labels: BTreeMap::new(),
        capacity: Resources::new(4096, 4000),
    });
}

#[test]
fn test_pg_single_primary_vip_and_database_url_binding() {
    let mut st = ClusterState::new();
    add_node(&mut st, 1);
    add_node(&mut st, 2);

    let db_name = DbName("app".into());
    assert!(db_name.is_valid());
    assert_eq!(parse_pg_lsn("0/16B3748"), Some(0x16B3748));
    assert_eq!(parse_pg_lsn("2/00000010"), Some((2u64 << 32) | 0x10));

    let url_sec = db_url_secret_name(&db_name);
    st.apply_mut(&Command::SetSecret {
        name: url_sec.clone(),
        encrypted_blob: b"enc-url-v1".to_vec(),
    });
    assert!(
        st.apply_mut(&Command::CreateDatabase {
            spec: PgSpec::new("app", 2),
            url_secret: url_sec.clone(),
            password_secret: db_password_secret_name(&db_name),
            repl_secret: db_repl_secret_name(&db_name),
            now_ms: 100,
        })
        .is_ok()
    );
    // Duplicate DB name conflicts.
    assert_eq!(
        st.apply_mut(&Command::CreateDatabase {
            spec: PgSpec::new("app", 2),
            url_secret: url_sec.clone(),
            password_secret: db_password_secret_name(&db_name),
            repl_secret: db_repl_secret_name(&db_name),
            now_ms: 100,
        }),
        CommandOutcome::Conflict
    );
    // Second DB auto-assigns next port (5433).
    assert!(
        st.apply_mut(&Command::CreateDatabase {
            spec: PgSpec::new("analytics", 1),
            url_secret: db_url_secret_name(&DbName("analytics".into())),
            password_secret: db_password_secret_name(&DbName("analytics".into())),
            repl_secret: db_repl_secret_name(&DbName("analytics".into())),
            now_ms: 100,
        })
        .is_ok()
    );
    assert_eq!(st.databases[&db_name].spec.pg_port, 5432);
    assert_eq!(st.databases[&DbName("analytics".into())].spec.pg_port, 5433);

    st.apply_mut(&Command::SetDbMembers {
        name: db_name.clone(),
        members: vec![NodeId(1), NodeId(2)],
    });

    // No lease yet -> VIP exists with 0 backends.
    let map = derive_service_map(&st);
    let ep = &map[&pg_service_name(&db_name)];
    assert_eq!(ep.port, 5432);
    assert!(ep.backends.is_empty());

    // Node 1 acquires primary lease (token=1) and reports healthy Primary -> VIP routes exclusively to Node 1!
    let CommandOutcome::Lease(lease) = st.apply_mut(&Command::AcquireLease {
        name: pg_lease_name(&db_name),
        holder: pg_holder_id(NodeId(1)),
        ttl_ms: 6_000,
        now_ms: 200,
    }) else {
        panic!("expected lease");
    };
    assert_eq!(lease.fence_token, 1);

    // Even if Node 2 falsely reports Primary with stale token 1, VIP STILL routes only to Node 1!
    st.apply_mut(&Command::ReportPgMember {
        name: db_name.clone(),
        state: PgMemberState {
            node_id: NodeId(1),
            role: PgRole::Primary,
            wal_lsn: 100,
            timeline: 1,
            fence_token: 1,
            wal_fence_token: 1,
            healthy: true,
            updated_at_ms: 250,
            reported_barrier: 0,
        },
    });
    st.apply_mut(&Command::ReportPgMember {
        name: db_name.clone(),
        state: PgMemberState {
            node_id: NodeId(2),
            role: PgRole::Primary,
            wal_lsn: 100,
            timeline: 1,
            fence_token: 1,
            wal_fence_token: 1,
            healthy: true,
            updated_at_ms: 250,
            reported_barrier: 0,
        },
    });
    let map = derive_service_map(&st);
    let ep = &map[&pg_service_name(&db_name)];
    assert_eq!(ep.backends.len(), 1);
    assert_eq!(ep.backends[0].node_id, NodeId(1));
    assert_eq!(ep.backends[0].port, 5432);

    // Service declaring `databases: ["app"]` auto-binds DATABASE_URL + DATABASE_URL_APP
    // and tracks `db/app/url` version for rotation!
    let svc_spec = ServiceSpec {
        name: ServiceName("api".into()),
        store_path: StorePath("/nix/store/api".into()),
        exec: vec!["api".into()],
        replicas: 1,
        routes: Vec::new(),
        healthcheck: None,
        resources: Resources::new(256, 250),
        env: BTreeMap::new(),
        secrets: Vec::new(),
        secret_env: BTreeMap::new(),
        databases: vec![db_name.clone()],
        placement: BTreeMap::new(),
        strategy: UpdateStrategy::Rolling,
        internal_port: None,
        pre_deploy: None,
    };
    let eff = svc_spec.effective_secret_env();
    assert_eq!(eff.get("DATABASE_URL"), Some(&url_sec));
    assert_eq!(eff.get("DATABASE_URL_APP"), Some(&url_sec));
    assert_eq!(st.secret_versions_for(&svc_spec).get(&url_sec), Some(&1));

    // Unrelated service does NOT receive DB URL secret.
    let other_spec = ServiceSpec {
        name: ServiceName("static".into()),
        databases: Vec::new(),
        ..svc_spec
    };
    assert!(
        !other_spec
            .effective_secret_env()
            .contains_key("DATABASE_URL")
    );
    assert!(st.secret_versions_for(&other_spec).is_empty());
}

#[test]
fn test_pg_lsn_ordered_promotion_and_rewind_on_heal() {
    let mut st = ClusterState::new();
    for id in 1..=3 {
        add_node(&mut st, id);
    }
    let db_name = DbName("app".into());
    st.apply_mut(&Command::CreateDatabase {
        spec: PgSpec::new("app", 3),
        url_secret: SecretName("db/app/url".into()),
        password_secret: SecretName("db/app/password".into()),
        repl_secret: SecretName("db/app/repl".into()),
        now_ms: 0,
    });
    st.apply_mut(&Command::SetDbMembers {
        name: db_name.clone(),
        members: vec![NodeId(1), NodeId(2), NodeId(3)],
    });

    // Node 1 holds lease (token=1, expires at 6_000). Node 2 is caught up (LSN 1000), Node 3 lags (LSN 700).
    st.apply_mut(&Command::AcquireLease {
        name: pg_lease_name(&db_name),
        holder: pg_holder_id(NodeId(1)),
        ttl_ms: 6_000,
        now_ms: 1_000,
    });
    st.apply_mut(&Command::ReportPgMember {
        name: db_name.clone(),
        state: PgMemberState {
            node_id: NodeId(1),
            role: PgRole::Primary,
            wal_lsn: 1000,
            timeline: 1,
            fence_token: 1,
            wal_fence_token: 1,
            healthy: true,
            updated_at_ms: 1_500,
            reported_barrier: 0,
        },
    });
    st.apply_mut(&Command::ReportPgMember {
        name: db_name.clone(),
        state: PgMemberState {
            node_id: NodeId(2),
            role: PgRole::Standby,
            wal_lsn: 1000,
            timeline: 1,
            fence_token: 0,
            wal_fence_token: 1,
            healthy: true,
            updated_at_ms: 6_900,
            reported_barrier: 1,
        },
    });
    st.apply_mut(&Command::ReportPgMember {
        name: db_name.clone(),
        state: PgMemberState {
            node_id: NodeId(3),
            role: PgRole::Standby,
            wal_lsn: 700,
            timeline: 1,
            fence_token: 0,
            wal_fence_token: 1,
            healthy: true,
            updated_at_ms: 6_900,
            reported_barrier: 1,
        },
    });

    let db = &st.databases[&db_name];
    let n2_local = PgLocalState {
        initialized: true,
        running: true,
        in_recovery: true,
        wal_lsn: 1000,
        timeline: 1,
        wal_fence_token: 1,
        ..Default::default()
    };
    let n3_local = PgLocalState {
        initialized: true,
        running: true,
        in_recovery: true,
        wal_lsn: 700,
        timeline: 1,
        wal_fence_token: 1,
        ..Default::default()
    };

    // At t=7_000 (lease just expired!), Node 2 (LSN 1000) promotes immediately while Node 3 (LSN 700)
    // is strictly blocked by the RPO=0 quorum LSN barrier — and Raft rejects Node 3's AcquireLease!
    assert_eq!(
        decide_pg_action(&st, db, NodeId(2), &n2_local, 7_000),
        PgDecision::AcquireAndPromote
    );
    assert!(matches!(
        decide_pg_action(&st, db, NodeId(3), &n3_local, 7_000),
        PgDecision::WaitForPromotion { .. }
    ));
    assert_eq!(
        st.apply_mut(&Command::AcquireLease {
            name: pg_lease_name(&db_name),
            holder: pg_holder_id(NodeId(3)),
            ttl_ms: 6_000,
            now_ms: 7_000,
        }),
        CommandOutcome::Conflict
    );

    // Node 2 promotes with fence_token=2.
    let CommandOutcome::Lease(l2) = st.apply_mut(&Command::AcquireLease {
        name: pg_lease_name(&db_name),
        holder: pg_holder_id(NodeId(2)),
        ttl_ms: 6_000,
        now_ms: 7_000,
    }) else {
        panic!("expected lease");
    };
    assert_eq!(l2.fence_token, 2);

    // Sync standby list formats cleanly with epoch-fenced application names for Postgres `synchronous_standby_names`.
    assert_eq!(
        format_sync_standby_names(&[pg_app_name(NodeId(1), 2), pg_app_name(NodeId(3), 2)]),
        "ANY 1 (\"alakir_n1_t2\", \"alakir_n3_t2\")"
    );

    // Node 1 heals while still thinking it is Primary (token=1) -> DemoteImmediate!
    let db = &st.databases[&db_name];
    let mut n1_local = PgLocalState {
        initialized: true,
        running: true,
        in_recovery: false,
        wal_lsn: 1000,
        timeline: 1,
        local_fence_token: 1,
        local_deadline_ms: 5_500,
        synced_fence_token: 0,
        wal_fence_token: 1,
    };
    assert_eq!(
        decide_pg_action(&st, db, NodeId(1), &n1_local, 7_100),
        PgDecision::DemoteImmediate
    );

    // Once Node 1 demotes (running=false), it sees lease.fence_token=2 > local_fence_token=1 -> RewindAndFollow!
    n1_local.running = false;
    assert_eq!(
        decide_pg_action(&st, db, NodeId(1), &n1_local, 7_150),
        PgDecision::RewindAndFollow {
            primary_id: NodeId(2),
            target_fence_token: 2
        }
    );

    // After pg_rewind completes (`synced_fence_token = 2`), Node 1 transitions to RunStandby!
    n1_local.synced_fence_token = 2;
    n1_local.in_recovery = true;
    n1_local.running = true;
    assert_eq!(
        decide_pg_action(&st, db, NodeId(1), &n1_local, 7_200),
        PgDecision::RunStandby {
            primary_id: NodeId(2),
            target_fence_token: 2
        }
    );
}

#[derive(Clone, Default)]
struct SimPgInstance {
    local: PgLocalState,
    /// Durable WAL log of `(lsn, tx_id)`.
    wal: Vec<(u64, u64)>,
}

/// 80-seed full 3-node Raft + Managed Postgres HA chaos simulator proving:
/// - Single-primary safety (zero split-brain primaries at any instant)
/// - VIP `pg-app.alakir:5432` always routes to at most 1 backend (the active primary)
/// - RPO = 0 under `ANY 1` synchronous replication across primary kills & partitions
/// - Fenced WAL archive rejects any zombie primary with stale `fence_token`
/// - Healed former primaries automatically rewind & rejoin as hot standbys
#[test]
fn pbt_managed_postgres_rpo0_zero_split_brain_and_fenced_wal_archive() {
    let db_name = DbName("app".into());
    let lease_name = pg_lease_name(&db_name);
    let ttl_ms = 2_000u64;
    let margin_ms = 500u64;

    for seed in 0..80u64 {
        let mut rng = Rng(seed.wrapping_mul(0x517c_c1b7_2722_0a95) ^ 0xbeef_cafe);
        let mut cfg = EngineConfig::default();
        cfg.raft.heartbeat_interval = 1;
        cfg.raft.election_timeout_min = 3;
        cfg.raft.election_timeout_max = 6;
        cfg.snapshot_interval = 48;

        let membership = MembershipConfig::new([NodeId(1), NodeId(2), NodeId(3)]);
        let mut nodes: BTreeMap<NodeId, NodeEngine> = [NodeId(1), NodeId(2), NodeId(3)]
            .into_iter()
            .map(|id| {
                (
                    id,
                    NodeEngine::new(id, cfg, membership.clone(), seed ^ id.0),
                )
            })
            .collect();
        let mut pg: BTreeMap<NodeId, SimPgInstance> = [NodeId(1), NodeId(2), NodeId(3)]
            .into_iter()
            .map(|id| (id, SimPgInstance::default()))
            .collect();

        let mut in_flight = Vec::new();
        let mut down: BTreeSet<NodeId> = BTreeSet::new();
        let mut now_ms = 1_000u64;
        let mut db_created = false;
        let mut next_tx_id = 1u64;
        let mut acked_txs: Vec<u64> = Vec::new();
        let mut archive_max_token = 0u64;
        let mut archive_wal: BTreeMap<u64, u64> = BTreeMap::new();
        let mut max_seen_token = 0u64;
        let mut failovers = 0u64;
        let mut rewinds = 0u64;

        // Pending linearizable Lease RPCs: `(log_index, term, node_id, t_send, is_acquire)`
        let mut pending_leases: Vec<(u64, u64, NodeId, u64, bool)> = Vec::new();

        for step in 0..450u64 {
            now_ms += 100;

            // Inject single-node crashes / partitions during middle chaos window; heal for final 120 steps!
            if (40..330).contains(&step) && rng.next_u64().is_multiple_of(25) {
                let target = NodeId(1 + (rng.next_u64() % 3));
                if down.contains(&target) {
                    down.remove(&target);
                } else if down.is_empty() {
                    down.insert(target);
                    // Simulated crash/partition: if crash (50%), stop local PG; if freeze/partition, keep it running to test self-fencing!
                    if rng.next_u64().is_multiple_of(2) {
                        let inst = pg.get_mut(&target).unwrap();
                        inst.local.running = false;
                        inst.local.local_deadline_ms = 0;
                    }
                }
            }
            if step == 330 {
                down.clear();
            }

            // Deliver Raft messages & tick live nodes.
            let batch = std::mem::take(&mut in_flight);
            for (from, to, msg) in batch {
                if down.contains(&from) || down.contains(&to) {
                    continue;
                }
                for eff in
                    nodes
                        .get_mut(&to)
                        .unwrap()
                        .step(NodeEvent::RaftMessage { from, msg, now_ms })
                {
                    if let NodeEffect::SendRaft { to: dst, msg: m } = eff {
                        in_flight.push((to, dst, m));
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

            // Bootstrap cluster nodes & Managed Postgres DB once Raft elects initial leader.
            let raft_leader = nodes
                .values()
                .find(|n| !down.contains(&n.id) && n.raft.can_serve_linearizable_read())
                .map(|n| n.id);
            if let Some(lid) = raft_leader {
                let leader = nodes.get_mut(&lid).unwrap();
                for id in [NodeId(1), NodeId(2), NodeId(3)] {
                    if !down.contains(&id) {
                        for eff in leader.step(NodeEvent::Heartbeat {
                            report: NodeReport {
                                node_id: id,
                                allocs: BTreeMap::new(),
                            },
                            now_ms,
                        }) {
                            if let NodeEffect::SendRaft { to, msg } = eff {
                                in_flight.push((lid, to, msg));
                            }
                        }
                    }
                }
            }
            if !db_created && let Some(lid) = raft_leader {
                let leader = nodes.get_mut(&lid).unwrap();
                for id in 1..=3 {
                    for eff in leader.step(NodeEvent::Propose(Command::AddNode {
                        id: NodeId(id),
                        role: NodeRole::Voter,
                        wg_pubkey: format!("pk-{id}"),
                        control_addr: format!("10.0.0.{id}:7401"),
                        labels: BTreeMap::new(),
                        capacity: Resources::new(4096, 4000),
                    })) {
                        if let NodeEffect::SendRaft { to, msg } = eff {
                            in_flight.push((lid, to, msg));
                        }
                    }
                }
                let mut spec = PgSpec::new("app", 3);
                spec.lease_ttl_ms = ttl_ms;
                spec.fence_margin_ms = margin_ms;
                for eff in leader.step(NodeEvent::Propose(Command::CreateDatabase {
                    spec,
                    url_secret: SecretName("db/app/url".into()),
                    password_secret: SecretName("db/app/password".into()),
                    repl_secret: SecretName("db/app/repl".into()),
                    now_ms,
                })) {
                    if let NodeEffect::SendRaft { to, msg } = eff {
                        in_flight.push((lid, to, msg));
                    }
                }
                db_created = true;
            }

            // Resolve pending linearizable Lease proposals on current Raft leader.
            if let Some(lid) = raft_leader {
                let applied = nodes[&lid].applied_index();
                let term = nodes[&lid].raft.current_term();
                let mut still = Vec::new();
                for (idx, pterm, nid, t_send, is_acq) in pending_leases.drain(..) {
                    if term != pterm {
                        continue;
                    }
                    if applied >= idx {
                        if let Some(CommandOutcome::Lease(lease)) = nodes[&lid].applied_result(idx)
                            && !down.contains(&nid)
                            && lease.holder == pg_holder_id(nid)
                        {
                            let deadline = t_send + ttl_ms - margin_ms;
                            if now_ms < deadline {
                                let inst = pg.get_mut(&nid).unwrap();
                                if is_acq {
                                    assert!(
                                        lease.fence_token > max_seen_token,
                                        "seed={seed}: non-monotonic fence token"
                                    );
                                    if max_seen_token > 0 {
                                        failovers += 1;
                                    }
                                    max_seen_token = lease.fence_token;
                                    // Promote to Primary! Verify RPO = 0: every acked SQL commit MUST be in our WAL!
                                    let my_txs: BTreeSet<u64> =
                                        inst.wal.iter().map(|(_, tx)| *tx).collect();
                                    for &tx in &acked_txs {
                                        assert!(
                                            my_txs.contains(&tx),
                                            "seed={seed} step={step}: RPO VIOLATION! promoted node {:?} missing acked tx {tx}",
                                            nid
                                        );
                                    }
                                    inst.local.initialized = true;
                                    inst.local.running = true;
                                    inst.local.in_recovery = false;
                                    inst.local.timeline += 1;
                                    inst.local.local_fence_token = lease.fence_token;
                                    inst.local.synced_fence_token = lease.fence_token;
                                    inst.local.wal_fence_token = lease.fence_token;
                                }
                                inst.local.local_deadline_ms = deadline;
                            }
                        }
                    } else {
                        still.push((idx, pterm, nid, t_send, is_acq));
                    }
                }
                pending_leases = still;
            }

            // Drive EVERY node's local PG HA controller (including partitioned nodes to test self-fencing!).
            for id in [NodeId(1), NodeId(2), NodeId(3)] {
                let node_state = nodes[&id].state.clone();
                let Some(db) = node_state.databases.get(&db_name) else {
                    continue;
                };
                let decision = decide_pg_action(&node_state, db, id, &pg[&id].local, now_ms);
                match decision {
                    PgDecision::Stop | PgDecision::DemoteImmediate => {
                        let inst = pg.get_mut(&id).unwrap();
                        inst.local.running = false;
                        inst.local.in_recovery = true;
                        inst.local.local_deadline_ms = 0;
                    }
                    PgDecision::RenewLease { fence_token, .. } => {
                        if !down.contains(&id)
                            && let Some(lid) = raft_leader
                            && !pending_leases.iter().any(|(_, _, nid, _, _)| *nid == id)
                        {
                            let leader = nodes.get_mut(&lid).unwrap();
                            let pterm = leader.raft.current_term();
                            for eff in leader.step(NodeEvent::Propose(Command::RenewLease {
                                name: lease_name.clone(),
                                holder: pg_holder_id(id),
                                fence_token,
                                ttl_ms,
                                now_ms,
                            })) {
                                if let NodeEffect::SendRaft { to, msg } = eff {
                                    in_flight.push((lid, to, msg));
                                }
                            }
                            pending_leases.push((
                                leader.raft.last_log_index(),
                                pterm,
                                id,
                                now_ms,
                                false,
                            ));
                        }
                    }
                    PgDecision::RunPrimary { .. } => {}
                    PgDecision::RewindAndFollow {
                        primary_id,
                        target_fence_token,
                    } => {
                        if !down.contains(&id) && !down.contains(&primary_id) {
                            let primary_wal = pg[&primary_id].wal.clone();
                            let primary_tl = pg[&primary_id].local.timeline;
                            let primary_wal_tok = pg[&primary_id].local.wal_fence_token;
                            let inst = pg.get_mut(&id).unwrap();
                            // pg_rewind discards any uncommitted diverged tail and syncs to primary WAL!
                            inst.wal = primary_wal;
                            inst.local.initialized = true;
                            inst.local.running = true;
                            inst.local.in_recovery = true;
                            inst.local.wal_lsn = inst.wal.last().map_or(0, |(l, _)| *l);
                            inst.local.timeline = primary_tl;
                            inst.local.synced_fence_token = target_fence_token;
                            inst.local.wal_fence_token = primary_wal_tok;
                            rewinds += 1;
                        }
                    }
                    PgDecision::RunStandby {
                        primary_id,
                        target_fence_token,
                    } => {
                        if !down.contains(&id) && !down.contains(&primary_id) {
                            let primary_wal = pg[&primary_id].wal.clone();
                            let primary_tl = pg[&primary_id].local.timeline;
                            let primary_wal_tok = pg[&primary_id].local.wal_fence_token;
                            let inst = pg.get_mut(&id).unwrap();
                            if !inst.local.initialized
                                || inst.local.synced_fence_token < target_fence_token
                            {
                                inst.wal = primary_wal;
                                inst.local.initialized = true;
                                inst.local.synced_fence_token = target_fence_token;
                                inst.local.wal_fence_token = primary_wal_tok;
                            } else if inst.wal.len() < primary_wal.len() {
                                // Stream WAL from primary.
                                inst.wal = primary_wal;
                                inst.local.wal_fence_token = primary_wal_tok;
                            }
                            inst.local.running = true;
                            inst.local.in_recovery = true;
                            inst.local.wal_lsn = inst.wal.last().map_or(0, |(l, _)| *l);
                            inst.local.timeline = primary_tl;
                        }
                    }
                    PgDecision::AcquireAndPromote => {
                        if !down.contains(&id)
                            && let Some(lid) = raft_leader
                            && !pending_leases.iter().any(|(_, _, nid, _, _)| *nid == id)
                        {
                            let leader = nodes.get_mut(&lid).unwrap();
                            let pterm = leader.raft.current_term();
                            for eff in leader.step(NodeEvent::Propose(Command::AcquireLease {
                                name: lease_name.clone(),
                                holder: pg_holder_id(id),
                                ttl_ms,
                                now_ms,
                            })) {
                                if let NodeEffect::SendRaft { to, msg } = eff {
                                    in_flight.push((lid, to, msg));
                                }
                            }
                            pending_leases.push((
                                leader.raft.last_log_index(),
                                pterm,
                                id,
                                now_ms,
                                true,
                            ));
                        }
                    }
                    PgDecision::ReleaseStaleLease { fence_token } => {
                        if !down.contains(&id)
                            && let Some(lid) = raft_leader
                        {
                            let leader = nodes.get_mut(&lid).unwrap();
                            for eff in leader.step(NodeEvent::Propose(Command::ReleaseLease {
                                name: lease_name.clone(),
                                holder: pg_holder_id(id),
                                fence_token,
                            })) {
                                if let NodeEffect::SendRaft { to, msg } = eff {
                                    in_flight.push((lid, to, msg));
                                }
                            }
                        }
                    }
                    PgDecision::WaitForPromotion { .. } => {}
                }

                // Report local PG state into Raft periodically if reachable.
                if !down.contains(&id)
                    && let Some(lid) = raft_leader
                {
                    let inst = &pg[&id];
                    let role = if !inst.local.running {
                        PgRole::Stopped
                    } else if inst.local.in_recovery {
                        PgRole::Standby
                    } else {
                        PgRole::Primary
                    };
                    let barrier = nodes[&id].state.databases.get(&db_name).and_then(|d| {
                        failover_barrier(d, nodes[&id].state.leases.get(&lease_name), now_ms)
                    });
                    let reported_barrier = if role != PgRole::Primary
                        && (inst.local.wal_lsn > 0 || inst.local.timeline > 0)
                    {
                        barrier.unwrap_or(0)
                    } else {
                        0
                    };
                    let report = PgMemberState {
                        node_id: id,
                        role,
                        wal_lsn: inst.local.wal_lsn,
                        timeline: inst.local.timeline,
                        fence_token: inst.local.local_fence_token,
                        wal_fence_token: inst.local.wal_fence_token,
                        healthy: inst.local.running,
                        updated_at_ms: now_ms,
                        reported_barrier,
                    };
                    let prev = nodes[&lid]
                        .state
                        .databases
                        .get(&db_name)
                        .and_then(|d| d.member_states.get(&id));
                    if prev.is_none_or(|p| {
                        p.role != report.role
                            || p.wal_lsn != report.wal_lsn
                            || p.fence_token != report.fence_token
                            || p.wal_fence_token != report.wal_fence_token
                            || p.healthy != report.healthy
                            || p.reported_barrier != report.reported_barrier
                    }) {
                        let leader = nodes.get_mut(&lid).unwrap();
                        for eff in leader.step(NodeEvent::Propose(Command::ReportPgMember {
                            name: db_name.clone(),
                            state: report,
                        })) {
                            if let NodeEffect::SendRaft { to, msg } = eff {
                                in_flight.push((lid, to, msg));
                            }
                        }
                    }
                }
            }

            // CRITICAL INVARIANT 1: ZERO SPLIT-BRAIN! At most ONE active Primary across ALL nodes!
            let primaries: Vec<NodeId> = pg
                .iter()
                .filter(|(_, inst)| inst.local.running && !inst.local.in_recovery)
                .map(|(&id, _)| id)
                .collect();
            assert!(
                primaries.len() <= 1,
                "seed={seed} step={step}: SPLIT-BRAIN POSTGRES PRIMARIES: {primaries:?}"
            );

            // CRITICAL INVARIANT 2: VIP `pg-app.alakir:5432` ALWAYS has <= 1 backend!
            for n in nodes.values() {
                let map = derive_service_map(&n.state);
                if let Some(ep) = map.get(&pg_service_name(&db_name)) {
                    assert!(
                        ep.backends.len() <= 1,
                        "seed={seed} step={step}: VIP routed to multiple backends: {:?}",
                        ep.backends
                    );
                }
            }

            // Simulate a SQL WRITE on the active primary with `ANY 1` sync replication + fenced S3 WAL archive!
            if let Some(&pid) = primaries.first() {
                let p_token = pg[&pid].local.local_fence_token;
                let tx_id = next_tx_id;
                next_tx_id += 1;
                let new_lsn = pg[&pid].wal.last().map_or(0, |(l, _)| *l) + 1;
                pg.get_mut(&pid).unwrap().wal.push((new_lsn, tx_id));
                pg.get_mut(&pid).unwrap().local.wal_lsn = new_lsn;

                // `ANY 1` sync commit: succeeds ONLY if primary is not partitioned AND >=1 reachable standby persists the WAL!
                let mut sync_acked = 0usize;
                if !down.contains(&pid) {
                    for sid in [NodeId(1), NodeId(2), NodeId(3)] {
                        if sid != pid
                            && !down.contains(&sid)
                            && pg[&sid].local.running
                            && pg[&sid].local.in_recovery
                            && pg[&sid].local.synced_fence_token == p_token
                        {
                            let standby_wal = pg[&pid].wal.clone();
                            let s = pg.get_mut(&sid).unwrap();
                            s.wal = standby_wal;
                            s.local.wal_lsn = new_lsn;
                            sync_acked += 1;
                        }
                    }
                }
                if sync_acked >= 1 {
                    acked_txs.push(tx_id);
                    // Fenced WAL archive upload: rejects stale fence tokens!
                    assert!(
                        p_token >= archive_max_token,
                        "seed={seed}: zombie primary token {p_token} < archive token {archive_max_token}"
                    );
                    archive_max_token = p_token;
                    archive_wal.insert(new_lsn, tx_id);
                }
            }
        }

        // FINAL CONVERGENCE CHECKS after heal:
        let leader = nodes
            .values()
            .find(|n| n.is_leader())
            .expect("healed Raft leader");
        let db = leader
            .state
            .databases
            .get(&db_name)
            .expect("database exists");
        let (active_pid, _) = active_primary(&leader.state, db).expect("active healthy PG primary");
        let map = derive_service_map(&leader.state);
        assert_eq!(map[&pg_service_name(&db_name)].backends.len(), 1);
        assert_eq!(
            map[&pg_service_name(&db_name)].backends[0].node_id,
            active_pid
        );

        // Every acked SQL commit is present on the final primary AND on all 3 converged PG members!
        assert!(
            !acked_txs.is_empty(),
            "seed={seed}: expected committed SQL writes"
        );
        let final_primary_wal = &pg[&active_pid].wal;
        let final_txs: BTreeSet<u64> = final_primary_wal.iter().map(|(_, tx)| *tx).collect();
        for &tx in &acked_txs {
            assert!(
                final_txs.contains(&tx),
                "seed={seed}: RPO VIOLATION at end! missing tx {tx}"
            );
        }
        for id in [NodeId(1), NodeId(2), NodeId(3)] {
            assert!(
                pg[&id].local.running,
                "seed={seed}: node {id:?} not running after heal"
            );
            assert_eq!(
                pg[&id].wal, *final_primary_wal,
                "seed={seed}: node {id:?} WAL did not converge to primary"
            );
        }
        let _ = (failovers, rewinds, archive_wal.len());
    }
}

/// Regression test for Kinoko DST node 2334:
/// Under ANY 1 sync replication, if the sync standby (`n2`) is down and the former primary (`n1`)
/// has higher LSN than lagged standby (`n3`), `n3` MUST NOT promote ahead of `n1` — and Raft MUST
/// reject any promotion until a majority (2 of 3) report fresh post-fence LSNs for the barrier.
#[test]
fn test_pg_quorum_lsn_barrier_prevents_rpo_loss() {
    let mut st = ClusterState::new();
    for id in 1..=3 {
        add_node(&mut st, id);
    }
    let db_name = DbName("app".into());
    st.apply_mut(&Command::CreateDatabase {
        spec: PgSpec::new("app", 3),
        url_secret: SecretName("db/app/url".into()),
        password_secret: SecretName("db/app/password".into()),
        repl_secret: SecretName("db/app/repl".into()),
        now_ms: 0,
    });
    st.apply_mut(&Command::SetDbMembers {
        name: db_name.clone(),
        members: vec![NodeId(1), NodeId(2), NodeId(3)],
    });
    assert!(matches!(
        st.apply_mut(&Command::AcquireLease {
            name: pg_lease_name(&db_name),
            holder: pg_holder_id(NodeId(1)),
            ttl_ms: 6_000,
            now_ms: 1_000,
        }),
        CommandOutcome::Lease(_)
    ));
    // Bootstrap complete on n1 (LSN 200); n3 lags behind at LSN 100.
    st.apply_mut(&Command::ReportPgMember {
        name: db_name.clone(),
        state: PgMemberState {
            node_id: NodeId(1),
            role: PgRole::Primary,
            wal_lsn: 200,
            timeline: 1,
            fence_token: 1,
            wal_fence_token: 1,
            healthy: true,
            updated_at_ms: 2_000,
            reported_barrier: 0,
        },
    });
    st.apply_mut(&Command::ReportPgMember {
        name: db_name.clone(),
        state: PgMemberState {
            node_id: NodeId(3),
            role: PgRole::Standby,
            wal_lsn: 100,
            timeline: 1,
            fence_token: 0,
            wal_fence_token: 1,
            healthy: true,
            updated_at_ms: 2_000,
            reported_barrier: 0,
        },
    });

    // Lease expires at t=7_000. Only n3 reports post-fence barrier=1 (1 of 3 < quorum 2) -> BLOCKED!
    st.apply_mut(&Command::ReportPgMember {
        name: db_name.clone(),
        state: PgMemberState {
            node_id: NodeId(3),
            role: PgRole::Standby,
            wal_lsn: 100,
            timeline: 1,
            fence_token: 0,
            wal_fence_token: 1,
            healthy: true,
            updated_at_ms: 7_100,
            reported_barrier: 1,
        },
    });
    assert_eq!(
        st.apply_mut(&Command::AcquireLease {
            name: pg_lease_name(&db_name),
            holder: pg_holder_id(NodeId(3)),
            ttl_ms: 6_000,
            now_ms: 7_100,
        }),
        CommandOutcome::Conflict,
        "must not allow single member to promote before post-fence quorum reports"
    );

    // Self-fenced former primary n1 replays local WAL and reports post-fence LSN 200 (2 of 3 quorum!).
    st.apply_mut(&Command::ReportPgMember {
        name: db_name.clone(),
        state: PgMemberState {
            node_id: NodeId(1),
            role: PgRole::Standby,
            wal_lsn: 200,
            timeline: 1,
            fence_token: 0,
            wal_fence_token: 1,
            healthy: true,
            updated_at_ms: 7_200,
            reported_barrier: 1,
        },
    });
    // Lagged standby n3 STILL MUST NOT promote even though n1 was `last_primary`!
    assert_eq!(
        st.apply_mut(&Command::AcquireLease {
            name: pg_lease_name(&db_name),
            holder: pg_holder_id(NodeId(3)),
            ttl_ms: 6_000,
            now_ms: 7_200,
        }),
        CommandOutcome::Conflict,
        "behind standby n3 (LSN 100) must NEVER outrank higher-LSN n1 (LSN 200)"
    );
    // Higher-LSN n1 promotes cleanly with fence_token=2 and zero lost commits!
    let CommandOutcome::Lease(l2) = st.apply_mut(&Command::AcquireLease {
        name: pg_lease_name(&db_name),
        holder: pg_holder_id(NodeId(1)),
        ttl_ms: 6_000,
        now_ms: 7_200,
    }) else {
        panic!("expected higher-LSN n1 to acquire primary lease");
    };
    assert_eq!(l2.fence_token, 2);
}

/// Regression test for Kinoko DST node 4541:
/// Two distinct former primaries can branch from Postgres `timeline = 1` onto the SAME
/// `timeline = 2` under different Raft fencing tokens (`token = 2` on `n3` with an un-acked
/// higher-LSN WAL vs `token = 3` on `n1`+`n2` with an acked `ANY 1` commit at a slightly lower LSN).
/// Ordering quorum promotion by `(synced_fence_token, timeline, wal_lsn)` guarantees stale
/// `token = 2` `n3` can NEVER outrank `token = 3` `n2` and lose acknowledged commits!
#[test]
fn test_pg_synced_fence_token_beats_stale_primary_same_timeline() {
    let mut st = ClusterState::new();
    for id in 1..=3 {
        add_node(&mut st, id);
    }
    let db_name = DbName("app".into());
    st.apply_mut(&Command::CreateDatabase {
        spec: PgSpec::new("app", 3),
        url_secret: SecretName("db/app/url".into()),
        password_secret: SecretName("db/app/password".into()),
        repl_secret: SecretName("db/app/repl".into()),
        now_ms: 0,
    });
    st.apply_mut(&Command::SetDbMembers {
        name: db_name.clone(),
        members: vec![NodeId(1), NodeId(2), NodeId(3)],
    });

    // Token 1 (bootstrap on n1) -> Token 2 (n3 promotes to tl=2, writes un-acked LSN 67369256)
    // -> Token 3 (n1 promotes to tl=2, commits acked tx with sync standby n2 at LSN 67365776).
    for (holder, t) in [(1, 1_000), (3, 10_000), (1, 20_000)] {
        if holder == 3 {
            st.apply_mut(&Command::ReportPgMember {
                name: db_name.clone(),
                state: PgMemberState {
                    node_id: NodeId(1),
                    role: PgRole::Primary,
                    wal_lsn: 67_000_000,
                    timeline: 1,
                    fence_token: 1,
                    wal_fence_token: 1,
                    healthy: true,
                    updated_at_ms: 2_000,
                    reported_barrier: 0,
                },
            });
            for id in [2u64, 3] {
                st.apply_mut(&Command::ReportPgMember {
                    name: db_name.clone(),
                    state: PgMemberState {
                        node_id: NodeId(id),
                        role: PgRole::Standby,
                        wal_lsn: 67_000_000,
                        timeline: 1,
                        fence_token: 0,
                        wal_fence_token: 1,
                        healthy: true,
                        updated_at_ms: t,
                        reported_barrier: 1,
                    },
                });
            }
        } else if t == 20_000 {
            for id in [1u64, 2] {
                st.apply_mut(&Command::ReportPgMember {
                    name: db_name.clone(),
                    state: PgMemberState {
                        node_id: NodeId(id),
                        role: PgRole::Standby,
                        wal_lsn: 67_000_000,
                        timeline: 1,
                        fence_token: 0,
                        wal_fence_token: 1,
                        healthy: true,
                        updated_at_ms: t,
                        reported_barrier: 2,
                    },
                });
            }
        }
        assert!(matches!(
            st.apply_mut(&Command::AcquireLease {
                name: pg_lease_name(&db_name),
                holder: pg_holder_id(NodeId(holder)),
                ttl_ms: 6_000,
                now_ms: t,
            }),
            CommandOutcome::Lease(_)
        ));
    }

    // Token 3 expires at t=26_000. Both n3 (stale token=2, tl=2, higher LSN 67_369_256)
    // and n2 (synced token=3, tl=2, lower LSN 67_365_776) report barrier=3.
    st.apply_mut(&Command::ReportPgMember {
        name: db_name.clone(),
        state: PgMemberState {
            node_id: NodeId(3),
            role: PgRole::Standby,
            wal_lsn: 67_369_256,
            timeline: 2,
            fence_token: 0,
            wal_fence_token: 2,
            healthy: true,
            updated_at_ms: 27_000,
            reported_barrier: 3,
        },
    });
    st.apply_mut(&Command::ReportPgMember {
        name: db_name.clone(),
        state: PgMemberState {
            node_id: NodeId(2),
            role: PgRole::Standby,
            wal_lsn: 67_365_776,
            timeline: 2,
            fence_token: 0,
            wal_fence_token: 3,
            healthy: true,
            updated_at_ms: 27_000,
            reported_barrier: 3,
        },
    });

    // Stale token=2 n3 MUST BE REJECTED despite higher raw WAL LSN on the same PG timeline!
    assert_eq!(
        st.apply_mut(&Command::AcquireLease {
            name: pg_lease_name(&db_name),
            holder: pg_holder_id(NodeId(3)),
            ttl_ms: 6_000,
            now_ms: 27_000,
        }),
        CommandOutcome::Conflict,
        "stale former primary (synced_fence_token=2) must NEVER beat synced_fence_token=3 on same timeline"
    );

    // Sync standby n2 (synced_fence_token=3) promotes with token=4 and preserves every acked commit!
    let CommandOutcome::Lease(l4) = st.apply_mut(&Command::AcquireLease {
        name: pg_lease_name(&db_name),
        holder: pg_holder_id(NodeId(2)),
        ttl_ms: 6_000,
        now_ms: 27_000,
    }) else {
        panic!("expected synced_fence_token=3 standby n2 to acquire token 4");
    };
    assert_eq!(l4.fence_token, 4);
}
