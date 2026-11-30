#![allow(dead_code)]

use std::collections::BTreeMap;
use std::net::TcpListener as StdTcpListener;
use std::path::PathBuf;
use std::time::Duration;

use alakir::api::StateResponse;
use alakir::http::http_request;
use alakir_core::engine::EngineConfig;
use alakir_core::raft::RaftConfig;
use alakir_core::schedule::ReconcileConfig;
use alakir_core::types::{
    Domain, HealthCheck, Resources, Route, ServiceName, ServiceSpec, StorePath, UpdateStrategy,
};

pub struct TempDir(pub PathBuf);

impl TempDir {
    pub fn new(label: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "alakir-test-{}-{}-{}",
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

pub fn free_local_addr() -> String {
    let listener = StdTcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().to_string()
}

pub fn engine_cfg() -> EngineConfig {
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

pub fn make_spec(name: &str, store: &str, replicas: u32, host: &str) -> ServiceSpec {
    ServiceSpec {
        name: ServiceName(name.into()),
        store_path: StorePath(format!("/nix/store/{store}")),
        exec: vec!["bin/server".into()],
        replicas,
        routes: vec![Route {
            host: Domain(host.into()),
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

pub async fn get_state(addr: &str) -> StateResponse {
    let resp = http_request(addr, "GET", "/v1/state", None).await.unwrap();
    assert_eq!(resp.status, 200);
    serde_json::from_slice(&resp.body).unwrap()
}

pub async fn wait_until<F>(addr: &str, timeout: Duration, mut pred: F) -> StateResponse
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
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
