mod common;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use alakir::api::{
    ApiClient, KvCasRequest, LeaseAcquireRequest, LeaseReleaseRequest, LeaseRenewRequest,
};
use alakir::config::NodeConfig;
use alakir::daemon::spawn_daemon;
use alakir::runtime::mock::MockRuntime;
use alakir::wg::mock::MockWgRuntime;
use alakir_core::types::{KvEntry, Lease};

use common::{TempDir, engine_cfg, wait_until};

#[tokio::test]
async fn test_linearizable_kv_cas_and_fenced_leases_e2e() {
    let dir = TempDir::new("alakir-chubby-e2e");
    let cfg = NodeConfig::init_cluster(
        &dir.0,
        "127.0.0.1:0".into(),
        "127.0.0.1:0".into(),
        None,
        BTreeMap::new(),
    )
    .unwrap();
    let token = cfg.api_token.clone().unwrap();

    let handle = spawn_daemon(
        &dir.0,
        Arc::new(MockRuntime::new()),
        Arc::new(MockWgRuntime::new()),
        engine_cfg(),
    )
    .await
    .unwrap();
    let addr = handle.api_addr.to_string();
    let cli = ApiClient::new(&addr).with_token(Some(token.clone()));

    wait_until(&addr, &token, Duration::from_secs(3), |st| st.is_leader).await;

    // 1. CAS-KV create-if-absent, conflict, update, get, conditional delete.
    let e1: KvEntry = cli
        .put_res(
            "/v1/kv/pg/timeline",
            &KvCasRequest {
                expected_version: Some(0),
                value: b"1".to_vec(),
            },
        )
        .await
        .unwrap();
    assert_eq!(e1.version, 1);

    // Racing create-if-absent must return 409 Conflict!
    let conflict = cli
        .put_res::<_, KvEntry>(
            "/v1/kv/pg/timeline",
            &KvCasRequest {
                expected_version: Some(0),
                value: b"99".to_vec(),
            },
        )
        .await;
    assert!(conflict.unwrap_err().to_string().contains("409"));

    // Exact CAS v1 -> v2 succeeds!
    let e2: KvEntry = cli
        .put_res(
            "/v1/kv/pg/timeline",
            &KvCasRequest {
                expected_version: Some(1),
                value: b"2".to_vec(),
            },
        )
        .await
        .unwrap();
    assert_eq!(e2.version, 2);
    let fetched: KvEntry = cli.get("/v1/kv/pg/timeline").await.unwrap();
    assert_eq!(fetched.value, b"2");

    // Conditional delete with stale version -> 409; right version -> 200.
    assert!(
        cli.delete("/v1/kv/pg/timeline?expected_version=1")
            .await
            .is_err()
    );
    cli.delete("/v1/kv/pg/timeline?expected_version=2")
        .await
        .unwrap();

    // 2. Leases with monotonic fencing tokens: acquire -> conflict -> renew -> expiry -> acquire(token=2) -> release -> acquire(token=3).
    let l1: Lease = cli
        .post(
            "/v1/leases/acquire",
            &LeaseAcquireRequest {
                name: "pg/primary".into(),
                holder: "node-1".into(),
                ttl_ms: 400,
            },
        )
        .await
        .unwrap();
    assert_eq!(l1.fence_token, 1);
    assert_eq!(l1.holder, "node-1");

    // Competing node-2 blocked with 409 while active!
    let blocked = cli
        .post::<_, Lease>(
            "/v1/leases/acquire",
            &LeaseAcquireRequest {
                name: "pg/primary".into(),
                holder: "node-2".into(),
                ttl_ms: 400,
            },
        )
        .await;
    assert!(blocked.unwrap_err().to_string().contains("409"));

    // Renew keeps fence_token=1 and extends expiry.
    let l1_renew: Lease = cli
        .post(
            "/v1/leases/renew",
            &LeaseRenewRequest {
                name: "pg/primary".into(),
                holder: "node-1".into(),
                fence_token: 1,
                ttl_ms: 450,
            },
        )
        .await
        .unwrap();
    assert_eq!(l1_renew.fence_token, 1);
    assert!(l1_renew.expires_at_ms > l1.expires_at_ms);

    // Wait for TTL expiry -> node-2 acquires with strictly monotonic fence_token=2!
    tokio::time::sleep(Duration::from_millis(520)).await;
    let l2: Lease = cli
        .post(
            "/v1/leases/acquire",
            &LeaseAcquireRequest {
                name: "pg/primary".into(),
                holder: "node-2".into(),
                ttl_ms: 5_000,
            },
        )
        .await
        .unwrap();
    assert_eq!(l2.fence_token, 2);
    assert_eq!(l2.holder, "node-2");

    // Stale node-1 cannot release token 1 -> 409; node-2 releases token 2 -> node-3 acquires token 3!
    assert!(
        cli.post_json(
            "/v1/leases/release",
            &LeaseReleaseRequest {
                name: "pg/primary".into(),
                holder: "node-1".into(),
                fence_token: 1,
            },
        )
        .await
        .is_err()
    );
    cli.post_json(
        "/v1/leases/release",
        &LeaseReleaseRequest {
            name: "pg/primary".into(),
            holder: "node-2".into(),
            fence_token: 2,
        },
    )
    .await
    .unwrap();
    let l3: Lease = cli
        .post(
            "/v1/leases/acquire",
            &LeaseAcquireRequest {
                name: "pg/primary".into(),
                holder: "node-3".into(),
                ttl_ms: 5_000,
            },
        )
        .await
        .unwrap();
    assert_eq!(l3.fence_token, 3);

    handle.shutdown().await.unwrap();
}
