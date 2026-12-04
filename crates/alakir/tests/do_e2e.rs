//! 4-node (3 Voters + 1 stateless Worker) E2E test for Elm-Wasm Workers & Durable Objects:
//! - Control-plane Worker deploy + RF=3 range-sharded Multi-Raft initialization
//! - In-process Edge Ingress routing on a stateless Worker node (`n4`):
//!   * Stateless `EdgeWorker` (local zero-Raft execution)
//!   * 1-RTT HTTP `update` forwarded to shard leader + lock-free `AT LSN` `view` on `n4`
//!   * Adversarial Wasm fuel exhaustion (`/runaway` -> 422, state untouched)
//!   * Cross-shard `BankAccount` `Cmd::SendDo` transfer + Conservation of Money (`SUM == 2000`)
//!   * Historical DO `fork` (`@LSN 1`) & strict fork isolation
//!   * `evict` (0 active objects & 0 cached timelines on shard leader)
//!   * Shard leader kill -> cold S3 wake on surviving new leader (RPO=0) + `409 fenced` zombie check!

mod common;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use alakir::api::{
    ApiClient, CasGcRequest, CasMissingRequest, CasMissingResponse, CasPutResponse,
    DeployWorkerRequest, DoEvictResponse, DoForkRequest, DoForkResponse, DoPutStateRequest,
    DoRawStepRequest, DoRawStepResponse, DoStateResponse, DoViewResponse,
};
use alakir::cas::{CasGcReport, CasStore};
use alakir::cli::{JoinOpts, join_cluster};
use alakir::config::NodeConfig;
use alakir::daemon::spawn_daemon_full;
use alakir::discovery::DiscoveryConfig;
use alakir::do_shard::{DoShardStatus, diff_state_pages};
use alakir::ingress::IngressConfig;
use alakir::runtime::mock::MockRuntime;
use alakir::wg::mock::MockWgRuntime;
use alakir_core::do_shard::{ObjectKey, StepCommit, shard_for_key};
use alakir_core::types::{DoClassSpec, Domain, NodeId, NodeRole, WorkerName, WorkerRoute};
use base64::Engine as _;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use common::{TempDir, engine_cfg, free_local_addr, wait_until};

fn load_actors_wasm() -> Vec<u8> {
    if let Ok(explicit) = std::env::var("ALAKIR_DO_ACTORS_WASM") {
        return std::fs::read(&explicit).expect("read ALAKIR_DO_ACTORS_WASM");
    }
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let workspace_root = manifest_dir.parent().unwrap().parent().unwrap();
    let wasm_path =
        workspace_root.join("target/wasm32-unknown-unknown/release/alakir_do_actors.wasm");
    if !wasm_path.is_file() {
        let status = std::process::Command::new("cargo")
            .args([
                "build",
                "-p",
                "alakir-do-actors",
                "--target",
                "wasm32-unknown-unknown",
                "--release",
            ])
            .current_dir(workspace_root)
            .status()
            .expect("spawn cargo build wasm32");
        assert!(status.success(), "building alakir-do-actors wasm failed");
    }
    std::fs::read(&wasm_path).expect("read compiled alakir_do_actors.wasm")
}

async fn ingress_http(
    addr: &str,
    host: &str,
    method: &str,
    path: &str,
    body: &[u8],
) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: {host}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    if !body.is_empty() {
        stream.write_all(body).await.unwrap();
    }
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let text = String::from_utf8_lossy(&raw).to_string();
    let (head, resp_body) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
    let status = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(0);
    (status, resp_body.to_string())
}

fn do_engine_cfg() -> alakir_core::engine::EngineConfig {
    let mut cfg = engine_cfg();
    // Deploying a ~280 KiB Wasm bundle through JSON Raft WAL in unoptimized debug CI builds
    // can pause a 2-vCPU runner >300ms; give cluster Raft generous election margins.
    cfg.raft.heartbeat_interval = 4;
    cfg.raft.election_timeout_min = 24;
    cfg.raft.election_timeout_max = 48;
    cfg
}

#[tokio::test]
async fn test_4node_elm_wasm_durable_objects_ingress_cross_shard_failover_and_fencing() {
    let wasm_bytes = load_actors_wasm();

    let d1 = TempDir::new("alakir-do-n1");
    let d2 = TempDir::new("alakir-do-n2");
    let d3 = TempDir::new("alakir-do-n3");
    let d4 = TempDir::new("alakir-do-n4");
    let s3_dir = TempDir::new("alakir-do-shared-s3");

    // Point all nodes in this test process at the shared local S3 directory.
    // SAFETY: test runs in its own test binary (`do_e2e`) with a single test function.
    unsafe {
        std::env::set_var(
            "ALAKIR_DO_S3_TARGET",
            format!("file://{}", s3_dir.0.display()),
        );
        std::env::set_var("ALAKIR_DO_MAX_CACHED_LAYERS", "4");
    }

    let cfg1 = NodeConfig::init_cluster(
        &d1.0,
        "127.0.0.1:0".into(),
        free_local_addr(),
        None,
        BTreeMap::new(),
    )
    .unwrap();
    let api_token = cfg1.api_token.clone().unwrap();
    let join_token = cfg1.join_token.clone().unwrap();

    let h1 = spawn_daemon_full(
        &d1.0,
        Arc::new(MockRuntime::new()),
        Arc::new(MockWgRuntime::new()),
        do_engine_cfg(),
        IngressConfig::default(),
        DiscoveryConfig::default(),
    )
    .await
    .unwrap();
    let addr1 = h1.api_addr.to_string();

    wait_until(&addr1, &api_token, Duration::from_secs(5), |st| {
        st.is_leader && st.state.nodes.len() == 1
    })
    .await;

    let mut handles: BTreeMap<NodeId, alakir::daemon::DaemonHandle> = BTreeMap::new();
    let mut api_addrs: BTreeMap<NodeId, String> = BTreeMap::new();
    handles.insert(NodeId(1), h1);
    api_addrs.insert(NodeId(1), addr1.clone());

    // Join 2 more Voters (n2, n3) + 1 stateless Worker (n4) with HTTP Ingress enabled on n4!
    let mut n4_ingress_addr = String::new();
    for (idx, (dir, role)) in [
        (&d2.0, NodeRole::Voter),
        (&d3.0, NodeRole::Voter),
        (&d4.0, NodeRole::Worker),
    ]
    .into_iter()
    .enumerate()
    {
        let expected_nodes = idx + 2;
        let peer_addr = free_local_addr();
        let assigned_id = loop {
            let mut joined = None;
            for peer_api in api_addrs.values() {
                if let Ok(cfg) = join_cluster(JoinOpts {
                    leader_api: peer_api.clone(),
                    token: join_token.clone(),
                    role,
                    data_dir: dir.clone(),
                    api_addr: "127.0.0.1:0".into(),
                    peer_addr: peer_addr.clone(),
                    labels: BTreeMap::new(),
                    binary_cache: None,
                })
                .await
                {
                    joined = Some(cfg.node_id);
                    break;
                }
            }
            if let Some(id) = joined {
                break id;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        let ingress_cfg = if role == NodeRole::Worker {
            IngressConfig {
                http_addr: Some("127.0.0.1:0".into()),
                ..IngressConfig::default()
            }
        } else {
            IngressConfig::default()
        };
        let h = spawn_daemon_full(
            dir,
            Arc::new(MockRuntime::new()),
            Arc::new(MockWgRuntime::new()),
            do_engine_cfg(),
            ingress_cfg,
            DiscoveryConfig::default(),
        )
        .await
        .unwrap();
        if role == NodeRole::Worker {
            n4_ingress_addr = h.ingress_http_addr.unwrap().to_string();
        }
        api_addrs.insert(assigned_id, h.api_addr.to_string());
        handles.insert(assigned_id, h);

        wait_until(&addr1, &api_token, Duration::from_secs(6), |st| {
            st.state.nodes.len() == expected_nodes
                && st
                    .state
                    .nodes
                    .values()
                    .all(|n| n.labels.contains_key("_api_addr"))
        })
        .await;
    }

    // 1. Upload Wasm to S3 CAS (deduped via /v1/cas/missing) and deploy `demo` Worker by digest!
    let wasm_digest = CasStore::compute_digest(&wasm_bytes);
    let cas_client = ApiClient::new(addr1.clone()).with_token(Some(api_token.clone()));
    let miss_before: CasMissingResponse = cas_client
        .post(
            "/v1/cas/missing",
            &CasMissingRequest {
                digests: vec![wasm_digest.clone()],
            },
        )
        .await
        .unwrap();
    assert_eq!(miss_before.missing, vec![wasm_digest.clone()]);
    let put_raw = cas_client
        .post_raw_bytes("/v1/cas", &wasm_bytes)
        .await
        .unwrap();
    let put_resp: CasPutResponse = serde_json::from_slice(&put_raw).unwrap();
    assert_eq!(put_resp.digest, wasm_digest);
    assert_eq!(put_resp.len, wasm_bytes.len() as u64);
    assert!(
        cas_client
            .head(&format!("/v1/cas/{wasm_digest}"))
            .await
            .unwrap()
    );
    assert_eq!(
        cas_client
            .get_raw_bytes(&format!("/v1/cas/{wasm_digest}"))
            .await
            .unwrap(),
        wasm_bytes
    );
    let miss_after: CasMissingResponse = cas_client
        .post(
            "/v1/cas/missing",
            &CasMissingRequest {
                digests: vec![wasm_digest.clone()],
            },
        )
        .await
        .unwrap();
    assert!(miss_after.missing.is_empty());

    // Upload an unreferenced orphan blob so we can verify CAS GC below.
    let orphan_raw = cas_client
        .post_raw_bytes("/v1/cas", b"unreferenced-orphan-blob")
        .await
        .unwrap();
    let orphan_resp: CasPutResponse = serde_json::from_slice(&orphan_raw).unwrap();

    // Set a cluster secret bound via `secret_env` to verify decrypted `Ctx::env` injection + `required_secrets`!
    cas_client
        .put::<alakir::api::SetSecretRequest>(
            "/v1/secrets/demo-app-secret",
            &alakir::api::SetSecretRequest {
                value: "cluster-secret-42".into(),
            },
        )
        .await
        .unwrap();

    let mut secret_env = BTreeMap::new();
    secret_env.insert(
        "APP_SECRET".into(),
        alakir_core::types::SecretName("demo-app-secret".into()),
    );

    // Deploy `demo` Worker referencing ONLY `wasm_digest` (0 Wasm bytes enter Core Raft!).
    let deploy = DeployWorkerRequest {
        name: WorkerName("demo".into()),
        wasm_digest: Some(wasm_digest.clone()),
        wasm_len: Some(wasm_bytes.len() as u64),
        wasm_b64: None,
        assets_digest: None,
        routes: vec![
            WorkerRoute {
                host: Domain("edge.local".into()),
                path_prefix: "/".into(),
                do_class: None,
            },
            WorkerRoute {
                host: Domain("edge.local".into()),
                path_prefix: "/wf".into(),
                do_class: Some("Workflow".into()),
            },
            WorkerRoute {
                host: Domain("edge.local".into()),
                path_prefix: "/bank".into(),
                do_class: Some("BankAccount".into()),
            },
        ],
        do_classes: vec![
            DoClassSpec {
                name: "Workflow".into(),
                idle_hibernate_ms: 60_000,
                max_fuel: 2_000_000,
                max_memory_mb: 16,
                workflow: true,
            },
            DoClassSpec::new("BankAccount"),
        ],
        env: BTreeMap::new(),
        secret_env,
        required_secrets: vec![alakir_core::types::SecretName("demo-app-secret".into())],
        databases: Vec::new(),
        max_fuel: None,
        max_memory_mb: None,
        reply_timeout_ms: Some(10_000),
        capabilities: None,
    };

    // Verify CAS GC with grace_window_ms = 0 deletes ONLY the orphan while keeping the worker's Wasm!
    // (Run after worker deploy commits below.)
    let _orphan_digest_for_gc = orphan_resp.digest;
    let deploy_deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    let mut deployed = false;
    while tokio::time::Instant::now() < deploy_deadline {
        for nid in [NodeId(1), NodeId(2), NodeId(3)] {
            let cli = ApiClient::new(api_addrs[&nid].clone()).with_token(Some(api_token.clone()));
            if let Ok(st) = cli.get::<alakir::api::StateResponse>("/v1/state").await
                && st.is_leader
                && st.leader_ready
                && cli
                    .post::<_, serde_json::Value>("/v1/workers", &deploy)
                    .await
                    .is_ok()
            {
                deployed = true;
                break;
            }
        }
        if deployed {
            break;
        }
        tokio::time::sleep(Duration::from_millis(60)).await;
    }
    assert!(deployed, "timed out deploying demo worker to Raft leader");

    // Wait for all 8 RF=3 DO shards to be created AND for n4 to mirror the worker & shards!
    let n4_addr = api_addrs[&NodeId(4)].clone();
    let st_ready = wait_until(&n4_addr, &api_token, Duration::from_secs(6), |st| {
        st.state.workers.contains_key(&WorkerName("demo".into())) && st.state.do_shards.len() == 8
    })
    .await;
    assert_eq!(
        st_ready.state.workers[&WorkerName("demo".into())]
            .spec
            .wasm_digest,
        wasm_digest
    );

    // Run CAS GC on the cluster leader with grace_window_ms = 0:
    // - Active worker Wasm digest MUST be retained as a root.
    // - Unreferenced orphan blob MUST be deleted.
    for nid in [NodeId(1), NodeId(2), NodeId(3)] {
        let cli = ApiClient::new(api_addrs[&nid].clone()).with_token(Some(api_token.clone()));
        if let Ok(st) = cli.get::<alakir::api::StateResponse>("/v1/state").await
            && st.is_leader
        {
            let gc: CasGcReport = cli
                .post(
                    "/v1/cas/gc",
                    &CasGcRequest {
                        grace_window_ms: Some(0),
                    },
                )
                .await
                .unwrap();
            assert_eq!(gc.kept_roots, 1, "active worker wasm must be kept: {gc:?}");
            assert_eq!(gc.deleted, 1, "orphan blob must be deleted: {gc:?}");
            assert!(cli.head(&format!("/v1/cas/{wasm_digest}")).await.unwrap());
            assert!(
                !cli.head(&format!("/v1/cas/{_orphan_digest_for_gc}"))
                    .await
                    .unwrap()
            );
            // Verify `/v1/metrics` reports live cache usage % across CAS, Mini-Neon, and DO shards.
            let metrics: alakir::api::MetricsResponse = cli.get("/v1/metrics").await.unwrap();
            assert_eq!(metrics.caches.cas_disk.unit, "bytes");
            assert!(metrics.caches.cas_disk.capacity > 0);
            assert!(metrics.caches.cas_disk.used >= wasm_bytes.len() as u64);
            assert!(metrics.caches.cas_disk.usage_pct >= 0.0);
            assert_eq!(metrics.caches.neon_page_cache.unit, "bytes");
            assert!(metrics.caches.neon_page_cache.capacity > 0);
            assert_eq!(metrics.caches.do_layer_cache.unit, "layers");
            assert!(metrics.caches.do_layer_cache.capacity > 0);
            break;
        }
    }

    // Wait until every shard has elected a leader among the 3 voters.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    loop {
        let mut leaders_found = 0usize;
        for nid in [NodeId(1), NodeId(2), NodeId(3)] {
            let cli = ApiClient::new(api_addrs[&nid].clone()).with_token(Some(api_token.clone()));
            if let Ok(shards) = cli.get::<Vec<DoShardStatus>>("/v1/do/shards").await {
                leaders_found += shards.iter().filter(|s| s.is_leader).count();
            }
        }
        if leaders_found >= 8 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for all 8 DO shards to elect leaders (found {leaders_found})"
        );
        tokio::time::sleep(Duration::from_millis(60)).await;
    }

    // 2. Stateless EdgeWorker executed directly on stateless Worker `n4` via Ingress!
    let (st, body) = ingress_http(&n4_ingress_addr, "edge.local", "GET", "/hello", b"").await;
    assert_eq!(st, 200, "stateless edge worker failed: {body}");
    let edge_json: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(edge_json["path"], "/hello");

    // 3. 1-RTT HTTP updates to `Workflow/wf-1` via `n4` Ingress -> forwarded 1-hop to shard leader!
    let (st1, b1) = ingress_http(
        &n4_ingress_addr,
        "edge.local",
        "POST",
        "/wf/wf-1/inc",
        br#"{"seq":101}"#,
    )
    .await;
    assert_eq!(st1, 200, "inc 1 failed: {b1}");
    let (st2, b2) = ingress_http(
        &n4_ingress_addr,
        "edge.local",
        "POST",
        "/wf/wf-1/inc",
        br#"{"seq":202}"#,
    )
    .await;
    assert_eq!(st2, 200, "inc 2 failed: {b2}");

    // Lock-free historical `AT LSN 1` `view` executed right on stateless Worker `n4`!
    let (st_v1, b_v1) = ingress_http(
        &n4_ingress_addr,
        "edge.local",
        "GET",
        "/wf/wf-1/?view=1&lsn=1",
        b"",
    )
    .await;
    assert_eq!(st_v1, 200, "AT LSN 1 view failed: {b_v1}");
    let v1: serde_json::Value = serde_json::from_str(&b_v1).unwrap();
    assert_eq!(v1["count"], 1);
    assert_eq!(v1["seqs"], serde_json::json!([101]));

    // 4. Adversarial Wasm fuel exhaustion (`/runaway` -> 422, state untouched!).
    let (st_trap, _) = ingress_http(
        &n4_ingress_addr,
        "edge.local",
        "POST",
        "/wf/wf-1/runaway",
        b"",
    )
    .await;
    assert_eq!(st_trap, 422, "expected 422 on Wasm OutOfFuel");

    // 5. Cross-shard `BankAccount` `SendDo` transfer (`acct-1` -> `acct-2`, amount = 250)!
    let tr_body = serde_json::to_vec(&serde_json::json!({
        "worker": "demo",
        "to_id": "acct-2",
        "amount": 250,
        "tx_id": "e2e-tx-1"
    }))
    .unwrap();
    let (st_tr, b_tr) = ingress_http(
        &n4_ingress_addr,
        "edge.local",
        "POST",
        "/bank/acct-1/transfer",
        &tr_body,
    )
    .await;
    assert_eq!(st_tr, 200, "transfer failed: {b_tr}");

    // Wait for async cross-shard `SendDo` to deliver and commit on `acct-2`!
    let tr_deadline = tokio::time::Instant::now() + Duration::from_secs(6);
    loop {
        let (sa1, ba1) = ingress_http(
            &n4_ingress_addr,
            "edge.local",
            "GET",
            "/bank/acct-1/?view=1",
            b"",
        )
        .await;
        let (sa2, ba2) = ingress_http(
            &n4_ingress_addr,
            "edge.local",
            "GET",
            "/bank/acct-2/?view=1",
            b"",
        )
        .await;
        if sa1 == 200 && sa2 == 200 {
            let j1: serde_json::Value = serde_json::from_str(&ba1).unwrap_or_default();
            let j2: serde_json::Value = serde_json::from_str(&ba2).unwrap_or_default();
            if j1["balance"] == 750 && j2["balance"] == 1250 {
                break;
            }
        }
        if tokio::time::Instant::now() >= tr_deadline {
            for nid in [NodeId(1), NodeId(2), NodeId(3)] {
                let cli =
                    ApiClient::new(api_addrs[&nid].clone()).with_token(Some(api_token.clone()));
                let shards = cli.get::<Vec<DoShardStatus>>("/v1/do/shards").await;
                eprintln!("NODE {nid:?} shards: {shards:?}");
            }
            panic!(
                "timed out waiting for cross-shard SendDo credit on acct-2 (a1={sa1}:{ba1}, a2={sa2}:{ba2})"
            );
        }
        tokio::time::sleep(Duration::from_millis(80)).await;
    }

    // 6. Historical DO `fork` (`wf-1@LSN 1 -> wf-fork`) & verify strict isolation!
    let c4 = ApiClient::new(n4_addr.clone()).with_token(Some(api_token.clone()));
    let forked: DoForkResponse = c4
        .post(
            "/v1/do/demo/Workflow/wf-1/fork",
            &DoForkRequest {
                dst_id: "wf-fork".into(),
                lsn: Some(1),
                override_state_b64: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(forked.src_lsn, 1);
    let fork_view: DoViewResponse = c4.get("/v1/do/demo/Workflow/wf-fork/view").await.unwrap();
    let fj: serde_json::Value = serde_json::from_slice(&fork_view.response.unwrap().body).unwrap();
    assert_eq!(fj["count"], 1);
    assert_eq!(fj["seqs"], serde_json::json!([101]));

    // 6b. State Explorer API: transparent cross-node GET /state, inline PUT /state with
    //     expected_lsn optimistic concurrency, and atomic Fork & Modify (override_state_b64)!
    let fork_state: DoStateResponse = c4.get("/v1/do/demo/Workflow/wf-fork/state").await.unwrap();
    assert_eq!(fork_state.lsn, forked.dst_lsn);
    let raw_fork_bytes = base64::engine::general_purpose::STANDARD
        .decode(&fork_state.state_b64)
        .unwrap();
    let mut raw_fork_json: serde_json::Value =
        ciborium::from_reader(raw_fork_bytes.as_slice()).unwrap();
    assert_eq!(raw_fork_json["count"], 1);

    let mut edited_json = raw_fork_json.clone();
    edited_json["count"] = serde_json::json!(42);
    edited_json["seqs"] = serde_json::json!([101, 999]);
    let mut edited_bytes = Vec::new();
    ciborium::into_writer(&edited_json, &mut edited_bytes).unwrap();
    let edited_b64 = base64::engine::general_purpose::STANDARD.encode(&edited_bytes);
    let put_res: DoStateResponse = c4
        .put_res(
            "/v1/do/demo/Workflow/wf-fork/state",
            &DoPutStateRequest {
                state_b64: edited_b64.clone(),
                expected_lsn: Some(fork_state.lsn),
            },
        )
        .await
        .unwrap();
    assert_eq!(put_res.lsn, fork_state.lsn + 1);

    let fork_view_after: DoViewResponse =
        c4.get("/v1/do/demo/Workflow/wf-fork/view").await.unwrap();
    let fj_after: serde_json::Value =
        serde_json::from_slice(&fork_view_after.response.unwrap().body).unwrap();
    assert_eq!(fj_after["count"], 42);
    assert_eq!(fj_after["seqs"], serde_json::json!([101, 999]));

    // Stale expected_lsn must fail with HTTP 409 Conflict
    let stale_err = c4
        .put_res::<_, DoStateResponse>(
            "/v1/do/demo/Workflow/wf-fork/state",
            &DoPutStateRequest {
                state_b64: edited_b64,
                expected_lsn: Some(fork_state.lsn),
            },
        )
        .await
        .unwrap_err();
    assert!(
        stale_err.to_string().contains("HTTP 409"),
        "expected HTTP 409 conflict for stale expected_lsn, got: {stale_err}"
    );

    // Fork & Modify in one atomic call: fork wf-1 -> wf-fork-override with custom state
    raw_fork_json["count"] = serde_json::json!(77);
    raw_fork_json["seqs"] = serde_json::json!([777]);
    let mut override_bytes = Vec::new();
    ciborium::into_writer(&raw_fork_json, &mut override_bytes).unwrap();
    let override_b64 = base64::engine::general_purpose::STANDARD.encode(&override_bytes);
    let forked_override: DoForkResponse = c4
        .post(
            "/v1/do/demo/Workflow/wf-1/fork",
            &DoForkRequest {
                dst_id: "wf-fork-override".into(),
                lsn: Some(1),
                override_state_b64: Some(override_b64),
            },
        )
        .await
        .unwrap();
    assert_eq!(forked_override.src_lsn, 1);
    let ov_view: DoViewResponse = c4
        .get("/v1/do/demo/Workflow/wf-fork-override/view")
        .await
        .unwrap();
    let ov_json: serde_json::Value =
        serde_json::from_slice(&ov_view.response.unwrap().body).unwrap();
    assert_eq!(ov_json["count"], 77);
    assert_eq!(ov_json["seqs"], serde_json::json!([777]));

    // Confirm source wf-1 was completely untouched by both forks and edits
    let src_view: DoViewResponse = c4.get("/v1/do/demo/Workflow/wf-1/view").await.unwrap();
    let src_json: serde_json::Value =
        serde_json::from_slice(&src_view.response.unwrap().body).unwrap();
    assert_eq!(src_json["count"], 2);

    // 7. Find `wf-1`'s shard & current leader, evict `wf-1` to S3, verify 0 active entry,
    //    then KILL the shard leader and verify cold S3 wake (RPO=0) + zombie rejection!
    let wf_key = ObjectKey::new("demo", "Workflow", "wf-1");
    let wf_shard = shard_for_key(&st_ready.state.do_shards, &wf_key).unwrap();
    let mut old_leader = None;
    let mut old_fence = 0u64;
    for nid in [NodeId(1), NodeId(2), NodeId(3)] {
        let cli = ApiClient::new(api_addrs[&nid].clone()).with_token(Some(api_token.clone()));
        if let Ok(shards) = cli.get::<Vec<DoShardStatus>>("/v1/do/shards").await
            && let Some(s) = shards
                .iter()
                .find(|s| s.shard_id == wf_shard && s.is_leader)
        {
            old_leader = Some(nid);
            old_fence = s
                .objects
                .iter()
                .find(|o| o.key == wf_key)
                .map_or(s.next_fence_token, |o| o.fence_token);
            break;
        }
    }
    let old_leader = old_leader.expect("wf-1 shard must have a leader");
    assert!(old_fence >= 1);

    let ev: DoEvictResponse = c4
        .post("/v1/do/demo/Workflow/wf-1/evict", &serde_json::json!({}))
        .await
        .unwrap();
    assert!(ev.evicted, "wf-1 should have evicted cleanly");

    // Verify `wf-1` is gone from `old_leader`'s active ShardState.objects & cache cap holds!
    {
        let cli =
            ApiClient::new(api_addrs[&old_leader].clone()).with_token(Some(api_token.clone()));
        let shards: Vec<DoShardStatus> = cli.get("/v1/do/shards").await.unwrap();
        let s = shards.iter().find(|s| s.shard_id == wf_shard).unwrap();
        assert!(!s.objects.iter().any(|o| o.key == wf_key));
        assert!(s.cached_layers <= s.max_cached_layers);
    }

    // KILL `old_leader`!
    let _ = handles.remove(&old_leader).unwrap().shutdown().await;

    // Wait for a surviving voter to take over `wf_shard`.
    let survivors: Vec<NodeId> = [NodeId(1), NodeId(2), NodeId(3)]
        .into_iter()
        .filter(|&id| id != old_leader)
        .collect();
    let mut new_leader = None;
    let fail_deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    while tokio::time::Instant::now() < fail_deadline {
        for &nid in &survivors {
            let cli = ApiClient::new(api_addrs[&nid].clone()).with_token(Some(api_token.clone()));
            if let Ok(shards) = cli.get::<Vec<DoShardStatus>>("/v1/do/shards").await
                && shards.iter().any(|s| s.shard_id == wf_shard && s.is_leader)
            {
                new_leader = Some(nid);
                break;
            }
        }
        if new_leader.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(60)).await;
    }
    let new_leader = new_leader.expect("surviving voters must elect a new DO shard leader");
    assert_ne!(new_leader, old_leader);

    // Cold-wake `wf-1` through `n4` Ingress on the new leader -> RPO=0 (`count == 3`)!
    let (st3, b3) = ingress_http(
        &n4_ingress_addr,
        "edge.local",
        "POST",
        "/wf/wf-1/inc",
        br#"{"seq":303}"#,
    )
    .await;
    assert_eq!(st3, 200, "cold wake after failover failed: {b3}");
    let v3: serde_json::Value = serde_json::from_str(&b3).unwrap();
    assert_eq!(v3["count"], 3);
    assert_eq!(v3["seqs"], serde_json::json!([101, 202, 303]));

    // Adversarial zombie attack using `old_fence` against `new_leader` MUST return 409 fenced!
    let raw_req = DoRawStepRequest {
        commit: StepCommit {
            key: wf_key.clone(),
            fence_token: old_fence,
            expected_lsn: 3,
            pop_inbox_seq: None,
            fired_alarm: None,
            records: diff_state_pages(b"", b"ZOMBIE"),
            new_effects: Vec::new(),
            set_alarms: Vec::new(),
            cancel_alarms: Vec::new(),
            destroy_self: false,
            now_ms: 9_999_999,
        },
    };
    let resp = alakir::http::http_request_with_auth(
        &api_addrs[&new_leader],
        "POST",
        &format!("/v1/do/shards/{}/step", wf_shard.0),
        Some(&serde_json::to_vec(&raw_req).unwrap()),
        Some(&api_token),
    )
    .await
    .unwrap();
    assert_eq!(resp.status, 409, "zombie step must be rejected with 409");
    let raw_resp: DoRawStepResponse = serde_json::from_slice(&resp.body).unwrap();
    assert_eq!(raw_resp.status, "fenced");
    assert!(raw_resp.current_token.unwrap() > old_fence);

    // Slice 11B E2E: verify decrypted `secret_env` in `Ctx`, cross-node `CallDo`, and `/v1/logs/worker/{name}`!
    let (st_ctx, b_ctx) =
        ingress_http(&n4_ingress_addr, "edge.local", "POST", "/wf/wf-1/ctx", b"").await;
    assert_eq!(st_ctx, 200, "ctx step failed: {b_ctx}");
    let v_ctx: serde_json::Value = serde_json::from_str(&b_ctx).unwrap();
    assert_eq!(v_ctx["last_secret"], "cluster-secret-42");
    assert_eq!(v_ctx["last_uuid"].as_str().unwrap().len(), 36);

    let call_payload = serde_json::json!({
        "target": { "worker": "demo", "class": "BankAccount", "id": "acct-2" },
        "payload": r#"{"op":"balance"}"#,
        "timeout_ms": 5000
    });
    let (st_call, b_call) = ingress_http(
        &n4_ingress_addr,
        "edge.local",
        "POST",
        "/wf/wf-1/call",
        &serde_json::to_vec(&call_payload).unwrap(),
    )
    .await;
    assert_eq!(st_call, 200, "cross-node CallDo failed: {b_call}");
    let v_call: serde_json::Value = serde_json::from_str(&b_call).unwrap();
    assert!(
        v_call["fetch_result"]
            .as_str()
            .unwrap_or("")
            .starts_with(r#"reply:{"balance":"#),
        "unexpected CallDo reply: {v_call}"
    );

    let wlogs: alakir::api::WorkerLogsResponse = ApiClient::new(&api_addrs[&new_leader])
        .with_token(Some(api_token.clone()))
        .get("/v1/logs/worker/demo?class=Workflow&id=wf-1")
        .await
        .unwrap();
    assert!(
        wlogs
            .entries
            .iter()
            .any(|e| e.message.contains("ctx check at")),
        "expected structured Wasm logs via /v1/logs/worker/demo: {wlogs:?}"
    );

    for (_, h) in handles {
        let _ = h.shutdown().await;
    }
}
