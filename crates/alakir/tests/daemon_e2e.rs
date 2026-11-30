use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use alakir::config::NodeConfig;
use alakir::daemon::{LogsResponse, RollbackRequest, SetSecretRequest, StateResponse, spawn_daemon};
use alakir::http::http_request;
use alakir::runtime::mock::MockRuntime;
use alakir::wg::mock::MockWgRuntime;
use alakir_core::engine::EngineConfig;
use alakir_core::raft::RaftConfig;
use alakir_core::schedule::ReconcileConfig;
use alakir_core::types::{
    AllocObserved, Domain, HealthCheck, Resources, Route, SecretName, ServiceName, ServiceSpec,
    StorePath, UpdateStrategy,
};

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "alakir-daemon-e2e-{}-{}-{}",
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

fn test_engine_cfg() -> EngineConfig {
    EngineConfig {
        raft: RaftConfig {
            heartbeat_interval: 1,
            election_timeout_min: 2,
            election_timeout_max: 4,
            max_entries_per_append: 32,
        },
        reconcile: ReconcileConfig {
            drain_grace_ms: 200,
            max_unhealthy_retries: 2,
            ..Default::default()
        },
        node_timeout_ms: 5_000,
        snapshot_interval: 8,
    }
}

fn make_spec(name: &str, store: &str, replicas: u32) -> ServiceSpec {
    ServiceSpec {
        name: ServiceName(name.into()),
        store_path: StorePath(format!("/nix/store/{store}")),
        exec: vec!["bin/server".into()],
        replicas,
        routes: vec![Route {
            host: Domain(format!("{name}.local")),
            path_prefix: "/".into(),
        }],
        healthcheck: Some(HealthCheck::HttpGet {
            path: "/healthz".into(),
        }),
        resources: Resources::new(128, 100),
        env: BTreeMap::new(),
        secrets: vec![SecretName("db_url".into())],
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
        let st = get_state(addr).await;
        if pred(&st) {
            return st;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for predicate; last state: {st:#?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test]
async fn test_single_node_daemon_deploy_bad_upgrade_restart_rollback_delete() {
    let dir = TempDir::new("full-lifecycle");
    NodeConfig::init_cluster(
        &dir.0,
        "127.0.0.1:0".into(),
        "127.0.0.1:0".into(),
        None,
        BTreeMap::new(),
    )
    .unwrap();

    let mock_rt = Arc::new(MockRuntime::new());
    let mock_wg = Arc::new(MockWgRuntime::new());
    let handle = spawn_daemon(&dir.0, mock_rt.clone(), mock_wg, test_engine_cfg())
        .await
        .unwrap();
    let addr = handle.api_addr.to_string();

    // 1. Wait for self-election and auto-registration.
    wait_until(&addr, Duration::from_secs(5), |st| {
        st.is_leader && st.state.nodes.len() == 1
    })
    .await;

    // 2. Set secret.
    let sec_body = serde_json::to_vec(&SetSecretRequest {
        value: b"postgres://secret".to_vec(),
    })
    .unwrap();
    let r = http_request(&addr, "PUT", "/v1/secrets/db_url", Some(&sec_body))
        .await
        .unwrap();
    assert_eq!(r.status, 200);

    // 3. Deploy api v1 (replicas = 2).
    let body = serde_json::to_vec(&make_spec("api", "v1-good", 2)).unwrap();
    let r = http_request(&addr, "POST", "/v1/deploy", Some(&body))
        .await
        .unwrap();
    assert_eq!(r.status, 200);

    let st = wait_until(&addr, Duration::from_secs(5), |st| {
        st.state.allocs.len() == 2
            && st
                .state
                .allocs
                .values()
                .all(|a| a.generation == 1 && a.observed == AllocObserved::Healthy)
            && st.routes.len() == 1
            && st.routes[0].backends.len() == 2
    })
    .await;

    // Verify secret was delivered to MockRuntime units.
    let running = mock_rt.snapshot();
    assert_eq!(running.len(), 2);
    for u in running.values() {
        assert_eq!(
            u.secrets.get(&SecretName("db_url".into())),
            Some(&b"postgres://secret".to_vec())
        );
    }

    // 4. Verify logs endpoint.
    let logs_resp = http_request(&addr, "GET", "/v1/logs/api?lines=10", None)
        .await
        .unwrap();
    assert_eq!(logs_resp.status, 200);
    let logs: LogsResponse = serde_json::from_slice(&logs_resp.body).unwrap();
    assert_eq!(logs.logs.len(), 2);
    assert!(logs.logs.values().all(|l| l.contains("v1-good")));

    // 5. Deploy broken v2 -> v1 must stay healthy and routable!
    let gen1_ids: Vec<_> = st.state.allocs.keys().copied().collect();
    let bad_body = serde_json::to_vec(&make_spec("api", "v2-broken", 2)).unwrap();
    let r = http_request(&addr, "POST", "/v1/deploy", Some(&bad_body))
        .await
        .unwrap();
    assert_eq!(r.status, 200);

    tokio::time::sleep(Duration::from_millis(600)).await;
    let st_after_bad = get_state(&addr).await;
    assert_eq!(st_after_bad.routes[0].backends.len(), 2);
    for id in &gen1_ids {
        assert_eq!(
            st_after_bad.state.allocs[id].observed,
            AllocObserved::Healthy,
            "broken deploy must not disturb gen 1"
        );
    }

    // 6. Deploy good v3 -> rolling upgrade converges cleanly to gen 3!
    let v3_body = serde_json::to_vec(&make_spec("api", "v3-good", 2)).unwrap();
    let r = http_request(&addr, "POST", "/v1/deploy", Some(&v3_body))
        .await
        .unwrap();
    assert_eq!(r.status, 200);

    wait_until(&addr, Duration::from_secs(5), |st| {
        st.state.allocs.len() == 2
            && st
                .state
                .allocs
                .values()
                .all(|a| a.generation == 3 && a.observed == AllocObserved::Healthy)
    })
    .await;

    // 7. Shut down daemon and restart from WAL on a fresh MockRuntime (simulating reboot!).
    handle.shutdown().await.unwrap();

    let fresh_rt = Arc::new(MockRuntime::new());
    let fresh_wg = Arc::new(MockWgRuntime::new());
    let handle2 = spawn_daemon(&dir.0, fresh_rt.clone(), fresh_wg, test_engine_cfg())
        .await
        .unwrap();
    let addr2 = handle2.api_addr.to_string();

    let st_restarted = wait_until(&addr2, Duration::from_secs(5), |st| {
        st.is_leader
            && st.state.services.contains_key(&ServiceName("api".into()))
            && st.state.allocs.len() == 2
            && st
                .state
                .allocs
                .values()
                .all(|a| a.generation == 3 && a.observed == AllocObserved::Healthy)
            && fresh_rt.snapshot().len() == 2
    })
    .await;
    assert_eq!(
        st_restarted.state.secrets.get(&SecretName("db_url".into())),
        Some(&b"postgres://secret".to_vec())
    );

    // 8. Rollback explicitly to generation 1 (v1-good) -> becomes generation 4!
    let rb_body = serde_json::to_vec(&RollbackRequest {
        name: ServiceName("api".into()),
        target_generation: Some(1),
    })
    .unwrap();
    let r = http_request(&addr2, "POST", "/v1/rollback", Some(&rb_body))
        .await
        .unwrap();
    assert_eq!(r.status, 200);

    wait_until(&addr2, Duration::from_secs(5), |st| {
        st.state.allocs.len() == 2
            && st.state.allocs.values().all(|a| {
                a.generation == 4
                    && a.spec.store_path.0.contains("v1-good")
                    && a.observed == AllocObserved::Healthy
            })
    })
    .await;

    // 9. Delete service -> drains, stops, prunes all allocs!
    let r = http_request(&addr2, "DELETE", "/v1/services/api", None)
        .await
        .unwrap();
    assert_eq!(r.status, 200);

    wait_until(&addr2, Duration::from_secs(5), |st| {
        st.state.services.is_empty()
            && st.state.allocs.is_empty()
            && st.routes.is_empty()
            && fresh_rt.snapshot().is_empty()
    })
    .await;

    handle2.shutdown().await.unwrap();
}
