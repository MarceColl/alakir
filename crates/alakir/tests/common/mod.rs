#![allow(dead_code)]

use std::collections::BTreeMap;
use std::net::TcpListener as StdTcpListener;
use std::path::PathBuf;
use std::time::Duration;

use alakir::api::{ApiClient, StateResponse};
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
        secret_env: BTreeMap::new(),
        databases: Vec::new(),
        placement: BTreeMap::new(),
        strategy: UpdateStrategy::Rolling,
        internal_port: None,
        pre_deploy: None,
        capabilities: None,
        internal_ci: false,
    }
}

pub async fn get_state(addr: &str, token: &str) -> StateResponse {
    ApiClient::new(addr)
        .with_token(Some(token.to_string()))
        .get("/v1/state")
        .await
        .unwrap()
}

pub async fn wait_until<F>(addr: &str, token: &str, timeout: Duration, mut pred: F) -> StateResponse
where
    F: FnMut(&StateResponse) -> bool,
{
    let client = ApiClient::new(addr).with_token(Some(token.to_string()));
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Ok(st) = client.get::<StateResponse>("/v1/state").await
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
