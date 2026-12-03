mod common;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use alakir::api::{ApiClient, LogsResponse, RollbackRequest, SetSecretRequest};
use alakir::config::NodeConfig;
use alakir::daemon::spawn_daemon;
use alakir::http::http_request;
use alakir::runtime::mock::MockRuntime;
use alakir::wg::mock::MockWgRuntime;
use alakir_core::engine::EngineConfig;
use alakir_core::raft::RaftConfig;
use alakir_core::types::{AllocObserved, HealthCheck, SecretName, ServiceName, ServiceSpec};
use common::{TempDir, engine_cfg, get_state, make_spec, wait_until};

fn test_engine_cfg() -> EngineConfig {
    let mut cfg = engine_cfg();
    cfg.raft = RaftConfig {
        heartbeat_interval: 1,
        election_timeout_min: 2,
        election_timeout_max: 4,
        max_entries_per_append: 32,
    };
    cfg.reconcile.drain_grace_ms = 200;
    cfg.node_timeout_ms = 5_000;
    cfg.snapshot_interval = 8;
    cfg
}

fn api_spec(name: &str, store: &str, replicas: u32) -> ServiceSpec {
    let mut spec = make_spec(name, store, replicas, &format!("{name}.local"));
    spec.healthcheck = Some(HealthCheck::HttpGet {
        path: "/healthz".into(),
    });
    spec.secrets = vec![SecretName("db_url".into())];
    spec.secret_env
        .insert("DATABASE_URL".into(), SecretName("db_url".into()));
    spec
}

#[tokio::test]
async fn test_single_node_daemon_deploy_bad_upgrade_restart_rollback_delete() {
    let dir = TempDir::new("full-lifecycle");
    let cfg = NodeConfig::init_cluster(
        &dir.0,
        "127.0.0.1:0".into(),
        "127.0.0.1:0".into(),
        None,
        BTreeMap::new(),
    )
    .unwrap();
    let api_token = cfg.api_token.clone().unwrap();

    let mock_rt = Arc::new(MockRuntime::new());
    let mock_wg = Arc::new(MockWgRuntime::new());
    let handle = spawn_daemon(&dir.0, mock_rt.clone(), mock_wg, test_engine_cfg())
        .await
        .unwrap();
    let addr = handle.api_addr.to_string();
    let cli = ApiClient::new(&addr).with_token(Some(api_token.clone()));

    // 0. Unauthenticated /v1/* MUST return 401; /ui HTML is served cleanly!
    let unauth = http_request(&addr, "GET", "/v1/state", None).await.unwrap();
    assert_eq!(unauth.status, 401);
    let ui = http_request(&addr, "GET", "/ui", None).await.unwrap();
    assert_eq!(ui.status, 200);
    assert!(String::from_utf8_lossy(&ui.body).contains("ALAKIR"));

    // 1. Wait for self-election and auto-registration.
    wait_until(&addr, &api_token, Duration::from_secs(5), |st| {
        st.is_leader && st.state.nodes.len() == 1
    })
    .await;

    // 2. Set secret (must be AEAD encrypted at rest in Raft/WAL!).
    cli.put(
        "/v1/secrets/db_url",
        &SetSecretRequest {
            value: b"postgres://secret".to_vec(),
        },
    )
    .await
    .unwrap();

    // 3. Deploy api v1 (replicas = 2).
    cli.post_json("/v1/deploy", &api_spec("api", "v1-good", 2))
        .await
        .unwrap();

    let st = wait_until(&addr, &api_token, Duration::from_secs(5), |st| {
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

    // Verify secret is encrypted in ClusterState AND WAL (never plaintext!),
    // while decrypted plaintext WAS delivered to MockRuntime units.
    let sec_entry = &st.state.secrets[&SecretName("db_url".into())];
    assert_eq!(sec_entry.version, 1);
    assert_ne!(sec_entry.ciphertext, b"postgres://secret");
    let wal_bytes = std::fs::read(dir.0.join("raft.wal")).unwrap();
    assert!(
        !String::from_utf8_lossy(&wal_bytes).contains("postgres://secret"),
        "plaintext secret leaked into raft.wal!"
    );

    let running = mock_rt.snapshot();
    assert_eq!(running.len(), 2);
    for u in running.values() {
        assert_eq!(
            u.secrets.get(&SecretName("db_url".into())),
            Some(&b"postgres://secret".to_vec())
        );
    }

    // 3b. Rotate secret -> must roll allocs automatically to version 2 with new plaintext!
    cli.put(
        "/v1/secrets/db_url",
        &SetSecretRequest {
            value: b"postgres://rotated".to_vec(),
        },
    )
    .await
    .unwrap();
    let st = wait_until(&addr, &api_token, Duration::from_secs(5), |st| {
        st.state.allocs.len() == 2
            && st.state.allocs.values().all(|a| {
                a.secret_versions.get(&SecretName("db_url".into())) == Some(&2)
                    && a.observed == AllocObserved::Healthy
            })
    })
    .await;
    for u in mock_rt.snapshot().values() {
        assert_eq!(
            u.secrets.get(&SecretName("db_url".into())),
            Some(&b"postgres://rotated".to_vec())
        );
    }

    // 4. Verify logs endpoint.
    let logs: LogsResponse = cli.get("/v1/logs/api?lines=10").await.unwrap();
    assert_eq!(logs.logs.len(), 2);
    assert!(logs.logs.values().all(|l| l.contains("v1-good")));

    // 5. Deploy broken v2 -> v1 must stay healthy and routable!
    let gen1_ids: Vec<_> = st.state.allocs.keys().copied().collect();
    cli.post_json("/v1/deploy", &api_spec("api", "v2-broken", 2))
        .await
        .unwrap();

    tokio::time::sleep(Duration::from_millis(600)).await;
    let st_after_bad = get_state(&addr, &api_token).await;
    assert_eq!(st_after_bad.routes[0].backends.len(), 2);
    for id in &gen1_ids {
        assert_eq!(
            st_after_bad.state.allocs[id].observed,
            AllocObserved::Healthy,
            "broken deploy must not disturb gen 1"
        );
    }
    // `deploy --wait` must fail loudly when a rollout halts on unhealthy attempts.
    assert!(
        alakir::cli::wait_for_rollout(&cli, &ServiceName("api".into()), 2, Duration::from_secs(2))
            .await
            .is_err(),
        "wait_for_rollout should fail fast on halted unhealthy generation"
    );

    // 6. Deploy good v3 -> rolling upgrade converges cleanly to gen 3 via `wait_for_rollout`!
    cli.post_json("/v1/deploy", &api_spec("api", "v3-good", 2))
        .await
        .unwrap();

    alakir::cli::wait_for_rollout(&cli, &ServiceName("api".into()), 3, Duration::from_secs(5))
        .await
        .unwrap();
    let st_v3 = get_state(&addr, &api_token).await;
    assert_eq!(st_v3.state.allocs.len(), 2);
    assert!(
        st_v3
            .state
            .allocs
            .values()
            .all(|a| a.generation == 3 && a.observed == AllocObserved::Healthy)
    );

    // 7. Shut down daemon and restart from WAL on a fresh MockRuntime (simulating reboot!).
    handle.shutdown().await.unwrap();

    let fresh_rt = Arc::new(MockRuntime::new());
    let fresh_wg = Arc::new(MockWgRuntime::new());
    let handle2 = spawn_daemon(&dir.0, fresh_rt.clone(), fresh_wg, test_engine_cfg())
        .await
        .unwrap();
    let addr2 = handle2.api_addr.to_string();
    let cli2 = ApiClient::new(&addr2).with_token(Some(api_token.clone()));

    let st_restarted = wait_until(&addr2, &api_token, Duration::from_secs(5), |st| {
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
        st_restarted.state.secrets[&SecretName("db_url".into())].version,
        2
    );
    for u in fresh_rt.snapshot().values() {
        assert_eq!(
            u.secrets.get(&SecretName("db_url".into())),
            Some(&b"postgres://rotated".to_vec())
        );
    }

    // 8. Rollback explicitly to generation 1 (v1-good) -> becomes generation 4!
    cli2.post_json(
        "/v1/rollback",
        &RollbackRequest {
            name: ServiceName("api".into()),
            target_generation: Some(1),
        },
    )
    .await
    .unwrap();

    wait_until(&addr2, &api_token, Duration::from_secs(5), |st| {
        st.state.allocs.len() == 2
            && st.state.allocs.values().all(|a| {
                a.generation == 4
                    && a.spec.store_path.0.contains("v1-good")
                    && a.observed == AllocObserved::Healthy
            })
    })
    .await;

    // 9. Delete service -> drains, stops, prunes all allocs!
    cli2.delete("/v1/services/api").await.unwrap();

    wait_until(&addr2, &api_token, Duration::from_secs(5), |st| {
        st.state.services.is_empty()
            && st.state.allocs.is_empty()
            && st.routes.is_empty()
            && fresh_rt.snapshot().is_empty()
    })
    .await;

    handle2.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_core_raft_s3_backup_and_total_disk_wipe_restore() {
    use alakir::api::{ClusterS3CostResponse, KvCasRequest};
    use alakir::crypto::SecretKey;
    use alakir::pg_archive::ArchiveTarget;
    use alakir::raft_backup::{RaftBackupResult, raft_backup_key, restore_raft_backup_to_dir};
    use alakir_core::types::NodeId;

    let dir = TempDir::new("raft-backup-dr");
    let cfg = NodeConfig::init_cluster(
        &dir.0,
        "127.0.0.1:0".into(),
        "127.0.0.1:0".into(),
        None,
        BTreeMap::new(),
    )
    .unwrap();
    let api_token = cfg.api_token.clone().unwrap();
    let secret_key = SecretKey::load_from_dir(&dir.0).unwrap();

    let mock_rt = Arc::new(MockRuntime::new());
    let mock_wg = Arc::new(MockWgRuntime::new());
    let handle = spawn_daemon(&dir.0, mock_rt.clone(), mock_wg, test_engine_cfg())
        .await
        .unwrap();
    let addr = handle.api_addr.to_string();
    let cli = ApiClient::new(&addr).with_token(Some(api_token.clone()));

    wait_until(&addr, &api_token, Duration::from_secs(5), |st| {
        st.is_leader && st.state.nodes.len() == 1
    })
    .await;

    // Seed secret + KV + service into Core Raft.
    cli.put(
        "/v1/secrets/db_url",
        &SetSecretRequest {
            value: b"postgres://dr-survives".to_vec(),
        },
    )
    .await
    .unwrap();
    cli.put(
        "/v1/kv/release",
        &KvCasRequest {
            value: b"v42".to_vec(),
            expected_version: Some(0),
        },
    )
    .await
    .unwrap();
    cli.post_json("/v1/deploy", &api_spec("api", "v1-dr", 1))
        .await
        .unwrap();
    wait_until(&addr, &api_token, Duration::from_secs(5), |st| {
        st.state.allocs.len() == 1
            && st
                .state
                .allocs
                .values()
                .all(|a| a.observed == AllocObserved::Healthy)
    })
    .await;

    // Trigger encrypted Core Raft backup to S3 (`POST /v1/raft/backup`).
    let backup: RaftBackupResult = cli
        .post("/v1/raft/backup", &serde_json::json!({}))
        .await
        .unwrap();
    assert!(backup.backed_up);
    assert_eq!(
        backup.key,
        raft_backup_key(backup.leader_term, backup.applied_index)
    );
    assert!(backup.applied_index >= 1);

    // Verify the backup file on S3 is encrypted (does NOT contain plaintext secret or KV!).
    let backup_path = dir.0.join("raft-s3").join(&backup.key);
    let raw_backup = std::fs::read(&backup_path).unwrap();
    assert!(raw_backup.starts_with(b"AKRB\x01"));
    assert!(
        !String::from_utf8_lossy(&raw_backup).contains("dr-survives"),
        "backup must not contain plaintext secrets"
    );

    // Verify GET /v1/costs tracks the `raft` subsystem operation!
    let costs: ClusterS3CostResponse = cli.get("/v1/costs").await.unwrap();
    assert!(
        costs
            .cluster_total
            .by_subsystem
            .get("raft")
            .is_some_and(|b| b.puts >= 1),
        "GET /v1/costs must record Core Raft backup PUT under `raft` subsystem"
    );

    handle.shutdown().await.unwrap();

    // Simulate TOTAL disk loss: wipe ALL local Raft WAL & snapshot files!
    for fname in [
        "raft.wal",
        "raft.hard_state",
        "raft.hard_state.json",
        "raft.snapshot",
        "raft.snapshot.cbor",
        "raft.snapshot.json",
    ] {
        let _ = std::fs::remove_file(dir.0.join(fname));
    }

    // Disaster Recovery: restore encrypted Core Raft backup from S3 into the wiped node dir!
    let s3_target = ArchiveTarget::file(dir.0.join("raft-s3"));
    let (hdr, restored) = restore_raft_backup_to_dir(&s3_target, &secret_key, &dir.0, NodeId(1))
        .await
        .unwrap();
    assert_eq!(hdr.applied_index, backup.applied_index);
    assert!(restored.allocs.is_empty());
    assert!(restored.services.contains_key(&ServiceName("api".into())));
    assert!(restored.secrets.contains_key(&SecretName("db_url".into())));

    // Boot fresh daemon on the recovered disk and verify full cluster + workload recovery!
    let fresh_rt = Arc::new(MockRuntime::new());
    let fresh_wg = Arc::new(MockWgRuntime::new());
    let handle2 = spawn_daemon(&dir.0, fresh_rt.clone(), fresh_wg, test_engine_cfg())
        .await
        .unwrap();
    let addr2 = handle2.api_addr.to_string();

    let st2 = wait_until(&addr2, &api_token, Duration::from_secs(5), |st| {
        st.is_leader
            && st.state.kv.get("release").map(|e| e.value.as_slice()) == Some(b"v42".as_slice())
            && st.state.allocs.len() == 1
            && st
                .state
                .allocs
                .values()
                .all(|a| a.observed == AllocObserved::Healthy)
    })
    .await;
    assert!(st2.term > backup.leader_term);
    assert!(st2.state.secrets.contains_key(&SecretName("db_url".into())));
    // Confirm the recovered service received the decrypted secret cleanly!
    let allocs = fresh_rt.snapshot();
    assert_eq!(allocs.len(), 1);
    let unit = allocs.values().next().unwrap();
    assert_eq!(
        unit.secrets.get(&SecretName("db_url".into())),
        Some(&b"postgres://dr-survives".to_vec())
    );

    handle2.shutdown().await.unwrap();
}
