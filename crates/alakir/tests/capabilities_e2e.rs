mod common;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use alakir::api::{
    ApiClient, AppDeployRequest, AppDeployResponse, CasPutResponse, DoCallRequest, DoCallResponse,
    DoHttpCallRequest, DoHttpCallResponse, LeaseAcquireRequest, RunWorkloadRequest,
    RunWorkloadResponse, SetSecretRequest, SqlQueryRequest,
};
use alakir::config::NodeConfig;
use alakir::daemon::spawn_daemon;
use alakir::http::http_request_unix;
use alakir::runtime::mock::MockRuntime;
use alakir::wg::mock::MockWgRuntime;
use alakir_core::capabilities::{Capabilities, CapabilityGraph, CasOp, DoCapability, DoOp};
use alakir_core::types::{
    AllocObserved, DbName, DoClassSpec, JobSpec, JobStatus, PgSpec, Resources, SecretName,
    ServiceName, ServiceSpec, StorePath, UpdateStrategy, WorkerName, WorkerSpec,
};
use alakir_sdk::HttpRequest as SdkHttpRequest;
use base64::Engine as _;

use common::{TempDir, engine_cfg, wait_until};

fn load_actors_wasm() -> Vec<u8> {
    if let Ok(explicit) = std::env::var("ALAKIR_DO_ACTORS_WASM") {
        return std::fs::read(&explicit).expect("read ALAKIR_DO_ACTORS_WASM");
    }
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let wasm_path = manifest_dir
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .join("target/wasm32-unknown-unknown/release/alakir_do_actors.wasm");
    std::fs::read(&wasm_path).unwrap_or_else(|e| {
        panic!(
            "missing {} ({e}); run `cargo build -p alakir-do-actors --target wasm32-unknown-unknown --release`",
            wasm_path.display()
        )
    })
}

#[tokio::test]
async fn test_capabilities_e2e_app_deploy_alakir_sock_wasm_leases_and_run() {
    let wasm_bytes = load_actors_wasm();
    let dir = TempDir::new("alakir-caps-e2e");
    let cfg = NodeConfig::init_cluster(
        &dir.0,
        "127.0.0.1:0".into(),
        "127.0.0.1:0".into(),
        None,
        BTreeMap::new(),
    )
    .unwrap();
    let token = cfg.api_token.clone().unwrap();

    let mock_rt = Arc::new(MockRuntime::new());
    let mock_wg = Arc::new(MockWgRuntime::new());
    let handle = spawn_daemon(&dir.0, mock_rt.clone(), mock_wg, engine_cfg())
        .await
        .unwrap();
    let api_addr = handle.api_addr.to_string();
    let client = ApiClient::new(api_addr.clone()).with_token(Some(token.clone()));

    // Wait for single-node leader readiness.
    let _ = wait_until(&api_addr, &token, Duration::from_secs(5), |st| {
        st.leader_ready && !st.state.nodes.is_empty()
    })
    .await;

    // Seed two cluster secrets: APP_TOKEN (granted) and TOP_SECRET (never granted).
    client
        .put(
            "/v1/secrets/APP_TOKEN",
            &SetSecretRequest {
                value: b"tok-12345".to_vec(),
            },
        )
        .await
        .unwrap();
    client
        .put(
            "/v1/secrets/TOP_SECRET",
            &SetSecretRequest {
                value: b"never-leak".to_vec(),
            },
        )
        .await
        .unwrap();

    // Upload Wasm & a test blob to S3 CAS.
    let wasm_put: CasPutResponse =
        serde_json::from_slice(&client.post_raw_bytes("/v1/cas", &wasm_bytes).await.unwrap())
            .unwrap();
    let blob_put: CasPutResponse = serde_json::from_slice(
        &client
            .post_raw_bytes("/v1/cas", b"hello-from-cas")
            .await
            .unwrap(),
    )
    .unwrap();

    // 1. Fail-closed deploy validation: missing secret + missing database MUST fail with 400 and mutate NOTHING!
    let bad_bundle = AppDeployRequest {
        databases: Vec::new(),
        services: vec![ServiceSpec {
            name: ServiceName("bad-svc".into()),
            store_path: StorePath("/nix/store/bad".into()),
            exec: vec!["bin/bad".into()],
            replicas: 1,
            routes: Vec::new(),
            healthcheck: None,
            resources: Resources::new(64, 100),
            env: BTreeMap::new(),
            secrets: Vec::new(),
            secret_env: BTreeMap::new(),
            databases: Vec::new(),
            placement: BTreeMap::new(),
            strategy: UpdateStrategy::Rolling,
            internal_port: Some(8080),
            pre_deploy: None,
            capabilities: Some(Capabilities {
                secrets: vec![SecretName("MISSING_SECRET".into())],
                databases: vec![DbName("missingdb".into())],
                ..Default::default()
            }),
            internal_ci: false,
        }],
        workers: Vec::new(),
        jobs: Vec::new(),
        crons: Vec::new(),
    };
    let bad_err = client
        .post::<AppDeployRequest, AppDeployResponse>("/v1/apps/deploy", &bad_bundle)
        .await
        .unwrap_err();
    assert!(
        bad_err.to_string().contains("400") && bad_err.to_string().contains("MISSING_SECRET"),
        "expected fail-closed 400 with missing secret, got: {bad_err}"
    );
    let st_after_bad = common::get_state(&api_addr, &token).await;
    assert!(
        !st_after_bad
            .state
            .services
            .contains_key(&ServiceName("bad-svc".into())),
        "failed bundle deploy must not leave partial state"
    );

    // 2. Valid unified AppBundle deploy: Database + Nix Service + Wasm Worker/Workflow + registered JobDef!
    let svc_caps = Capabilities {
        secrets: vec![SecretName("APP_TOKEN".into())],
        databases: vec![DbName("appdb".into())],
        dos: vec![DoCapability::with_worker(
            "demo",
            "Workflow",
            vec![DoOp::Call],
        )],
        services: Vec::new(),
        cas: vec![CasOp::Read],
        leases: vec!["svc/*".into()],
        egress: Vec::new(),
    };
    let worker_caps = Capabilities {
        secrets: vec![SecretName("APP_TOKEN".into())],
        databases: vec![DbName("appdb".into())],
        dos: vec![DoCapability::all("Workflow")],
        services: vec![ServiceName("backend".into())],
        cas: vec![CasOp::Read],
        leases: vec!["wf/*".into()],
        egress: vec!["allowed.example".into()],
    };
    let job_caps = Capabilities {
        databases: vec![DbName("appdb".into())],
        cas: vec![CasOp::Read],
        ..Default::default()
    };

    let bundle = AppDeployRequest {
        databases: vec![PgSpec::new("appdb", 1)],
        services: vec![ServiceSpec {
            name: ServiceName("backend".into()),
            store_path: StorePath("/nix/store/backend".into()),
            exec: vec!["bin/backend".into()],
            replicas: 1,
            routes: Vec::new(),
            healthcheck: None,
            resources: Resources::new(64, 100),
            env: BTreeMap::new(),
            secrets: Vec::new(),
            secret_env: BTreeMap::new(),
            databases: Vec::new(),
            placement: BTreeMap::new(),
            strategy: UpdateStrategy::Rolling,
            internal_port: Some(8080),
            pre_deploy: None,
            capabilities: Some(svc_caps),
            internal_ci: false,
        }],
        workers: vec![WorkerSpec {
            name: WorkerName("demo".into()),
            wasm_digest: wasm_put.digest.clone(),
            wasm_len: wasm_bytes.len() as u64,
            assets_digest: None,
            routes: Vec::new(),
            do_classes: vec![DoClassSpec::workflow("Workflow")],
            env: BTreeMap::new(),
            secret_env: BTreeMap::from([("APP_TOKEN".into(), SecretName("APP_TOKEN".into()))]),
            required_secrets: vec![SecretName("APP_TOKEN".into())],
            databases: vec![DbName("appdb".into())],
            max_fuel: Some(5_000_000),
            max_memory_mb: Some(32),
            reply_timeout_ms: Some(5_000),
            capabilities: Some(worker_caps),
        }],
        jobs: vec![JobSpec {
            name: "import-dict".into(),
            store_path: StorePath("/nix/store/import-dict".into()),
            exec: vec!["bin/import".into()],
            resources: Resources::new(64, 100),
            env: BTreeMap::new(),
            secrets: Vec::new(),
            secret_env: BTreeMap::new(),
            databases: Vec::new(),
            placement: BTreeMap::new(),
            max_retries: 2,
            capabilities: Some(job_caps),
            internal_ci: false,
        }],
        crons: Vec::new(),
    };

    let dep_resp: AppDeployResponse = client.post("/v1/apps/deploy", &bundle).await.unwrap();
    assert!(dep_resp.ok);
    assert_eq!(dep_resp.databases, 1);
    assert_eq!(dep_resp.services, 1);
    assert_eq!(dep_resp.workers, 1);
    assert_eq!(dep_resp.jobs, 1);

    // Wait for `backend` service alloc to become Healthy and have its ALAKIR_SOCK spawned!
    let _ = wait_until(&api_addr, &token, Duration::from_secs(6), |st| {
        st.state.allocs.values().any(|a| {
            a.service == ServiceName("backend".into()) && a.observed == AllocObserved::Healthy
        }) && !st.state.do_shards.is_empty()
    })
    .await;

    // 3. Verify live Capability Graph (`GET /v1/graph` & `?format=dot`).
    let graph: CapabilityGraph = client.get("/v1/graph").await.unwrap();
    assert!(
        graph.edges.iter().any(|e| e.from == "service:backend"
            && e.to == "db:appdb"
            && e.capability == "database")
    );
    assert!(graph.edges.iter().any(|e| {
        e.from == "worker:demo" && e.to == "service:backend" && e.capability == "service"
    }));
    assert!(
        graph
            .edges
            .iter()
            .any(|e| e.from == "job:import-dict" && e.to == "db:appdb")
    );
    let dot_raw = client.get_raw("/v1/graph?format=dot").await.unwrap();
    assert!(String::from_utf8_lossy(&dot_raw).contains("digraph alakir_capabilities"));

    // 4. Verify identity-bound ALAKIR_SOCK enforcement for the `backend` Nix service alloc!
    let units = mock_rt.snapshot();
    let backend_unit = units
        .values()
        .find(|u| u.alloc.service == ServiceName("backend".into()))
        .expect("backend unit running in MockRuntime");
    let sock_path = PathBuf::from(
        backend_unit
            .alloc
            .spec
            .env
            .get("ALAKIR_SOCK")
            .expect("ALAKIR_SOCK injected into alloc env"),
    );

    // 4a. Identity check (`/v1/whoami`).
    let whoami = http_request_unix(&sock_path, "GET", "/v1/whoami", None)
        .await
        .unwrap();
    assert_eq!(whoami.status, 200);
    let whoami_json: serde_json::Value = serde_json::from_slice(&whoami.body).unwrap();
    assert_eq!(whoami_json["service"], "backend");

    // 4b. Secrets: APP_TOKEN allowed (200), TOP_SECRET denied (403)!
    let sec_ok = http_request_unix(&sock_path, "GET", "/v1/secrets/APP_TOKEN", None)
        .await
        .unwrap();
    assert_eq!(sec_ok.status, 200);
    let sec_json: serde_json::Value = serde_json::from_slice(&sec_ok.body).unwrap();
    assert_eq!(sec_json["value_utf8"], "tok-12345");

    let sec_denied = http_request_unix(&sock_path, "GET", "/v1/secrets/TOP_SECRET", None)
        .await
        .unwrap();
    assert_eq!(sec_denied.status, 403);

    // 4c. CAS: read allowed (200), write denied (403)!
    let cas_ok = http_request_unix(
        &sock_path,
        "GET",
        &format!("/v1/cas/{}", blob_put.digest.0),
        None,
    )
    .await
    .unwrap();
    assert_eq!(cas_ok.status, 200);
    assert_eq!(cas_ok.body, b"hello-from-cas");

    let cas_denied = http_request_unix(&sock_path, "POST", "/v1/cas", Some(b"blocked"))
        .await
        .unwrap();
    assert_eq!(cas_denied.status, 403);

    // 4d. Leases: `svc/*` allowed (200 + fence_token >= 1), `other/lock` denied (403)!
    let lease_ok_body = serde_json::to_vec(&LeaseAcquireRequest {
        name: "svc/leader".into(),
        holder: "backend-1".into(),
        ttl_ms: 5_000,
    })
    .unwrap();
    let lease_ok = http_request_unix(
        &sock_path,
        "POST",
        "/v1/leases/acquire",
        Some(&lease_ok_body),
    )
    .await
    .unwrap();
    assert_eq!(lease_ok.status, 200);

    let lease_denied_body = serde_json::to_vec(&LeaseAcquireRequest {
        name: "other/leader".into(),
        holder: "backend-1".into(),
        ttl_ms: 5_000,
    })
    .unwrap();
    let lease_denied = http_request_unix(
        &sock_path,
        "POST",
        "/v1/leases/acquire",
        Some(&lease_denied_body),
    )
    .await
    .unwrap();
    assert_eq!(lease_denied.status, 403);

    // 4e. Database: `appdb` allowed (200), `otherdb` denied (403)!
    let sql_body = serde_json::to_vec(&SqlQueryRequest {
        sql: "SELECT 1 AS ok".into(),
    })
    .unwrap();
    let db_ok = http_request_unix(&sock_path, "POST", "/v1/db/appdb/sql", Some(&sql_body))
        .await
        .unwrap();
    assert_eq!(db_ok.status, 200);

    let db_denied = http_request_unix(&sock_path, "POST", "/v1/db/otherdb/sql", Some(&sql_body))
        .await
        .unwrap();
    assert_eq!(db_denied.status, 403);

    // 4f. DO call/cast: `demo/Workflow` Call allowed (200), Cast denied (403)!
    let call_body = serde_json::to_vec(&DoCallRequest {
        from: None,
        payload_b64: base64::engine::general_purpose::STANDARD.encode(b"ping-from-sock"),
        timeout_ms: Some(5_000),
    })
    .unwrap();
    let do_call_ok = http_request_unix(
        &sock_path,
        "POST",
        "/v1/do/demo/Workflow/sock-1/call",
        Some(&call_body),
    )
    .await
    .unwrap();
    assert_eq!(
        do_call_ok.status,
        200,
        "body: {}",
        String::from_utf8_lossy(&do_call_ok.body)
    );
    let call_resp: DoCallResponse = serde_json::from_slice(&do_call_ok.body).unwrap();
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(&call_resp.payload_b64)
        .unwrap();
    assert_eq!(decoded, b"echo:ping-from-sock");

    let do_cast_denied = http_request_unix(
        &sock_path,
        "POST",
        "/v1/do/demo/Workflow/sock-1/cast",
        Some(&call_body),
    )
    .await
    .unwrap();
    assert_eq!(do_cast_denied.status, 403);

    // 5. Verify Wasm actor `Cmd::AcquireLease` + deny-by-default capability enforcement!
    // 5a. Allowed lease (`wf/lock-1`) succeeds with monotonic fence_token!
    let mut lease_req = SdkHttpRequest::post(0, "/lease", b"");
    lease_req.query.insert("name".into(), "wf/lock-1".into());
    lease_req.query.insert("holder".into(), "wf-a".into());
    let lease_res: DoHttpCallResponse = client
        .post(
            "/v1/do/demo/Workflow/wf-lease-ok/http",
            &DoHttpCallRequest {
                request: lease_req,
                timeout_ms: Some(5_000),
            },
        )
        .await
        .unwrap();
    assert_eq!(lease_res.response.status, 200);
    let wf_body = String::from_utf8_lossy(&lease_res.response.body);
    assert!(
        wf_body.contains("lease:wf/lock-1#"),
        "expected Wasm AcquireLease to succeed, got: {wf_body}"
    );

    // 5b. Forbidden lease (`billing/lock-1`) is denied by capability check!
    let mut denied_lease_req = SdkHttpRequest::post(0, "/lease", b"");
    denied_lease_req
        .query
        .insert("name".into(), "billing/lock-1".into());
    let denied_lease_res: DoHttpCallResponse = client
        .post(
            "/v1/do/demo/Workflow/wf-lease-denied/http",
            &DoHttpCallRequest {
                request: denied_lease_req,
                timeout_ms: Some(5_000),
            },
        )
        .await
        .unwrap();
    let denied_wf_body = String::from_utf8_lossy(&denied_lease_res.response.body);
    assert!(
        denied_wf_body.contains("leaseerr:capability denied"),
        "expected forbidden Wasm lease to be denied, got: {denied_wf_body}"
    );

    // 5c. Forbidden egress host (`https://evil.example/steal`) is denied by capability check!
    let fetch_body = serde_json::to_vec(&serde_json::json!({
        "url": "https://evil.example/steal",
        "defer_reply": true
    }))
    .unwrap();
    let denied_fetch_req = SdkHttpRequest::post(0, "/fetch", fetch_body);
    let denied_fetch_res: DoHttpCallResponse = client
        .post(
            "/v1/do/demo/Workflow/wf-egress-denied/http",
            &DoHttpCallRequest {
                request: denied_fetch_req,
                timeout_ms: Some(5_000),
            },
        )
        .await
        .unwrap();
    let denied_fetch_body = String::from_utf8_lossy(&denied_fetch_res.response.body);
    assert!(
        denied_fetch_body.contains("err:capability denied"),
        "expected forbidden Wasm egress to be denied, got: {denied_fetch_body}"
    );

    // 6. Unified `POST /v1/run/{name}` (Definition vs Deployment):
    // 6a. Trigger registered Job `import-dict` by name with zero spec!
    let run_job: RunWorkloadResponse = client
        .post(
            "/v1/run/import-dict",
            &RunWorkloadRequest {
                env: BTreeMap::from([("RUN_MODE".into(), "fast".into())]),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(run_job.kind, "job");
    let job_run_id = run_job.job_run_id.expect("job_run_id returned");
    let _ = wait_until(&api_addr, &token, Duration::from_secs(5), |st| {
        st.state
            .jobs
            .get(&alakir_core::types::JobRunId(job_run_id))
            .is_some_and(|j| j.status == JobStatus::Succeeded)
    })
    .await;

    // 6b. Trigger registered Workflow `Workflow` by name with `--input`!
    let run_wf: RunWorkloadResponse = client
        .post(
            "/v1/run/Workflow",
            &RunWorkloadRequest {
                id: Some("wf-run-1".into()),
                input: Some("hello-workflow".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(run_wf.kind, "workflow");
    assert_eq!(run_wf.worker.as_deref(), Some("demo"));
    assert_eq!(run_wf.class.as_deref(), Some("Workflow"));
    assert_eq!(run_wf.output_utf8.as_deref(), Some("echo:hello-workflow"));

    handle.shutdown().await.unwrap();
}
