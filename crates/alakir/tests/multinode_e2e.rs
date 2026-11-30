use std::collections::{BTreeMap, BTreeSet};
use std::net::TcpListener as StdTcpListener;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use alakir::cli::{JoinOpts, join_cluster};
use alakir::config::NodeConfig;
use alakir::daemon::{DaemonHandle, StateResponse, spawn_daemon};
use alakir::http::http_request;
use alakir::runtime::mock::MockRuntime;
use alakir::wg::mock::MockWgRuntime;
use alakir_core::engine::EngineConfig;
use alakir_core::raft::RaftConfig;
use alakir_core::schedule::ReconcileConfig;
use alakir_core::types::{
    AllocObserved, Domain, HealthCheck, NodeId, NodeRole, NodeStatus, Resources, Route,
    ServiceName, ServiceSpec, StorePath, UpdateStrategy,
};

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "alakir-multinode-{}-{}-{}",
            label,
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn free_local_addr() -> String {
    let listener = StdTcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().to_string()
}

fn cluster_engine_cfg() -> EngineConfig {
    EngineConfig {
        raft: RaftConfig {
            heartbeat_interval: 2,
            election_timeout_min: 6,
            election_timeout_max: 12,
            max_entries_per_append: 32,
        },
        reconcile: ReconcileConfig {
            drain_grace_ms: 250,
            max_unhealthy_retries: 2,
            ..Default::default()
        },
        node_timeout_ms: 1_500,
        snapshot_interval: 16,
    }
}

fn make_spec(name: &str, store: &str, replicas: u32) -> ServiceSpec {
    ServiceSpec {
        name: ServiceName(name.into()),
        store_path: StorePath(format!("/nix/store/{store}")),
        exec: vec!["bin/server".into()],
        replicas,
        routes: vec![Route {
            host: Domain(format!("{name}.internal")),
            path_prefix: "/".into(),
        }],
        healthcheck: Some(HealthCheck::Tcp),
        resources: Resources::new(128, 100),
        env: BTreeMap::new(),
        secrets: Vec::new(),
        placement: BTreeMap::new(),
        strategy: UpdateStrategy::Rolling,
    }
}

async fn get_state(addr: &str) -> StateResponse {
    let resp = http_request(addr, "GET", "/v1/state", None).await.unwrap();
    assert_eq!(resp.status, 200);
    serde_json::from_slice(&resp.body).unwrap()
}

async fn wait_until<F>(addr: &str, timeout: Duration, mut pred: F) -> StateResponse
where
    F: FnMut(&StateResponse) -> bool,
{
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Ok(resp) = http_request(addr, "GET", "/v1/state", None).await
            && resp.status == 200
            && let Ok(st) = serde_json::from_slice::<StateResponse>(&resp.body)
            && pred(&st)
        {
            return st;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting on {addr}"
        );
        tokio::time::sleep(Duration::from_millis(60)).await;
    }
}

struct LiveNode {
    id: NodeId,
    dir: TempDir,
    rt: Arc<MockRuntime>,
    wg: Arc<MockWgRuntime>,
    handle: Option<DaemonHandle>,
    api_addr: String,
}

#[tokio::test]
async fn test_4node_mtls_cluster_join_wg_mesh_forwarding_and_leader_failover() {
    // 1. Bootstrap Voter 1 with a fixed local peer port so revival rebinds the same address.
    let d1 = TempDir::new("n1");
    let cfg1 = NodeConfig::init_cluster(
        &d1.0,
        "127.0.0.1:0".into(),
        free_local_addr(),
        None,
        BTreeMap::new(),
    )
    .unwrap();
    let token = cfg1.join_token.clone().unwrap();

    let rt1 = Arc::new(MockRuntime::new());
    let wg1 = Arc::new(MockWgRuntime::new());
    let h1 = spawn_daemon(&d1.0, rt1.clone(), wg1.clone(), cluster_engine_cfg())
        .await
        .unwrap();
    let api1 = h1.api_addr.to_string();

    wait_until(&api1, Duration::from_secs(5), |st| {
        st.is_leader && st.state.nodes.len() == 1
    })
    .await;

    let mut nodes: Vec<LiveNode> = vec![LiveNode {
        id: NodeId(1),
        dir: d1,
        rt: rt1,
        wg: wg1,
        handle: Some(h1),
        api_addr: api1.clone(),
    }];

    // 2. Join Voter 2, Voter 3, and stateless Worker 4 one by one via POST /v1/join!
    for (idx, role) in [
        (2usize, NodeRole::Voter),
        (3usize, NodeRole::Voter),
        (4usize, NodeRole::Worker),
    ] {
        let dir = TempDir::new(&format!("n{idx}"));
        let peer_addr = free_local_addr();
        let joined_cfg = join_cluster(JoinOpts {
            leader_api: api1.clone(),
            token: token.clone(),
            role,
            data_dir: dir.0.clone(),
            api_addr: "127.0.0.1:0".into(),
            peer_addr,
            binary_cache: None,
            labels: BTreeMap::new(),
        })
        .await
        .unwrap();
        assert_eq!(joined_cfg.node_id, NodeId(idx as u64));

        let rt = Arc::new(MockRuntime::new());
        let wg = Arc::new(MockWgRuntime::new());
        let handle = spawn_daemon(&dir.0, rt.clone(), wg.clone(), cluster_engine_cfg())
            .await
            .unwrap();
        let api_addr = handle.api_addr.to_string();

        // Wait until the new node has caught up and sees all `idx` nodes in ClusterState.
        wait_until(&api_addr, Duration::from_secs(8), |st| {
            st.state.nodes.len() == idx && st.leader_id.is_some()
        })
        .await;

        nodes.push(LiveNode {
            id: joined_cfg.node_id,
            dir,
            rt,
            wg,
            handle: Some(handle),
            api_addr,
        });
    }

    // 3. Verify full-mesh WireGuard (every node has its own wg_ip + 3 peer pubkeys)!
    for n in &nodes {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let snap = n.wg.snapshot();
            if snap.wg_ip.is_some() && snap.peers.len() == 3 {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "node {:?} WireGuard mesh did not converge: {:?}",
                n.id,
                snap
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    // 4. Deploy `api` (replicas = 4) by sending POST /v1/deploy to WORKER 4 (tests leader forwarding!).
    let worker4_api = nodes[3].api_addr.clone();
    let deploy_body = serde_json::to_vec(&make_spec("api", "v1-good", 4)).unwrap();
    let resp = http_request(&worker4_api, "POST", "/v1/deploy", Some(&deploy_body))
        .await
        .unwrap();
    assert_eq!(resp.status, 200, "deploy via worker failed: {resp:?}");

    // Wait until all 4 replicas are Healthy and spread across all 4 nodes!
    let st_v1 = wait_until(&worker4_api, Duration::from_secs(8), |st| {
        st.state.allocs.len() == 4
            && st
                .state
                .allocs
                .values()
                .all(|a| a.generation == 1 && a.observed == AllocObserved::Healthy)
            && st.routes.len() == 1
            && st.routes[0].backends.len() == 4
    })
    .await;

    let spread_nodes: BTreeSet<NodeId> = st_v1.state.allocs.values().map(|a| a.node_id).collect();
    assert_eq!(
        spread_nodes,
        BTreeSet::from([NodeId(1), NodeId(2), NodeId(3), NodeId(4)]),
        "4 replicas should spread 1 per node across all 4 nodes"
    );

    // Every single node's local MockRuntime should hold exactly 1 unit.
    for n in &nodes {
        assert_eq!(n.rt.snapshot().len(), 1, "node {:?} unit count", n.id);
    }

    // 5. Kill the active Raft leader!
    let leader_id = st_v1.leader_id.unwrap();
    let leader_idx = nodes.iter().position(|n| n.id == leader_id).unwrap();
    let killed_handle = nodes[leader_idx].handle.take().unwrap();
    killed_handle.shutdown().await.unwrap();

    // Pick a surviving voter API to observe failover.
    let survivor_api = nodes
        .iter()
        .find(|n| n.id != leader_id && n.id.0 <= 3)
        .unwrap()
        .api_addr
        .clone();

    // Remaining 2 voters must elect a new leader, mark the dead node Down, and reschedule its replica!
    wait_until(&survivor_api, Duration::from_secs(10), |st| {
        st.leader_id.is_some()
            && st.leader_id != Some(leader_id)
            && st.state.nodes[&leader_id].status == NodeStatus::Down
            && st.state.allocs.len() == 4
            && st.state.allocs.values().all(|a| {
                a.node_id != leader_id && a.observed == AllocObserved::Healthy
            })
    })
    .await;

    // 6. Deploy v2 (replicas = 3) while original leader is STILL DEAD!
    let v2_body = serde_json::to_vec(&make_spec("api", "v2-good", 3)).unwrap();
    let resp = http_request(&survivor_api, "POST", "/v1/deploy", Some(&v2_body))
        .await
        .unwrap();
    assert_eq!(resp.status, 200);

    wait_until(&survivor_api, Duration::from_secs(10), |st| {
        st.state.allocs.len() == 3
            && st
                .state
                .allocs
                .values()
                .all(|a| a.generation == 2 && a.observed == AllocObserved::Healthy)
    })
    .await;

    // 7. Revive the killed node from its WAL -> must catch up, flip back to Ready, and drop its old zombie unit!
    let revived_rt = nodes[leader_idx].rt.clone(); // still holds old gen-1 zombie unit!
    assert_eq!(revived_rt.snapshot().len(), 1);
    let revived_wg = nodes[leader_idx].wg.clone();
    let revived_handle = spawn_daemon(
        &nodes[leader_idx].dir.0,
        revived_rt.clone(),
        revived_wg,
        cluster_engine_cfg(),
    )
    .await
    .unwrap();
    let revived_api = revived_handle.api_addr.to_string();
    nodes[leader_idx].handle = Some(revived_handle);
    nodes[leader_idx].api_addr = revived_api.clone();

    let final_st = wait_until(&revived_api, Duration::from_secs(10), |st| {
        st.state.nodes[&leader_id].status == NodeStatus::Ready
            && st.state.allocs.len() == 3
            && st
                .state
                .allocs
                .values()
                .all(|a| a.generation == 2 && a.observed == AllocObserved::Healthy)
            && revived_rt.snapshot().is_empty()
    })
    .await;

    // All 4 nodes agree on exact ClusterState!
    for n in &nodes {
        let st = get_state(&n.api_addr).await;
        assert_eq!(
            st.state, final_st.state,
            "node {:?} state diverged after leader revival",
            n.id
        );
    }

    // Clean shutdown.
    for mut n in nodes {
        if let Some(h) = n.handle.take() {
            h.shutdown().await.unwrap();
        }
    }
}
