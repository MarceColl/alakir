use std::collections::BTreeMap;
use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use alakir::api::ApiClient;
use alakir::ci::{
    BoxFuture, EvalOutput, InvalidateCiRunRequest, InvalidateCiRunResponse, NixCommandRunner,
    RealiseDrvRequest, RealiseDrvResult, StartCiRunRequest,
};
use alakir::config::{CacheConfig, NodeConfig};
use alakir::daemon::spawn_daemon_with_ci_runner;
use alakir::discovery::DiscoveryConfig;
use alakir::http::http_request_with_auth;
use alakir::ingress::IngressConfig;
use alakir::runtime::mock::MockRuntime;
use alakir::wg::mock::MockWgRuntime;
use alakir_core::ci::{
    CiNodeStatus, CiRepoState, CiRunState, CiRunStatus, EvaluatedTarget, RawDerivation,
    extract_store_hash,
};
use alakir_core::engine::EngineConfig;
use alakir_core::raft::RaftConfig;

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "alakir-ci-e2e-{tag}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// Deterministic mock Nix runner simulating:
/// - `deps` (shared by `flaky` and `clean`)
/// - `clean` (always passes and uploads signed `.narinfo` + `.nar.zst` to `/nix-cache`)
/// - `flaky` (fails on its 1st build attempt without caching, passes on attempt >= 2!)
struct MockNixRunner {
    deps_drv: String,
    deps_out: String,
    clean_drv: String,
    clean_out: String,
    flaky_drv: String,
    flaky_out: String,
    deps_builds: AtomicUsize,
    clean_builds: AtomicUsize,
    flaky_builds: AtomicUsize,
}

impl MockNixRunner {
    fn new() -> Self {
        Self {
            deps_drv: "/nix/store/11111111111111111111111111111111-deps.drv".into(),
            deps_out: "/nix/store/11111111111111111111111111111112-deps".into(),
            clean_drv: "/nix/store/22222222222222222222222222222221-clean.drv".into(),
            clean_out: "/nix/store/22222222222222222222222222222222-clean".into(),
            flaky_drv: "/nix/store/33333333333333333333333333333331-flaky.drv".into(),
            flaky_out: "/nix/store/33333333333333333333333333333332-flaky".into(),
            deps_builds: AtomicUsize::new(0),
            clean_builds: AtomicUsize::new(0),
            flaky_builds: AtomicUsize::new(0),
        }
    }

    async fn push_to_cache(cache_url: &str, api_token: Option<&str>, out_path: &str) {
        let addr = cache_url
            .strip_prefix("http://")
            .unwrap_or(cache_url)
            .split('/')
            .next()
            .unwrap();
        let hash = extract_store_hash(out_path).unwrap();
        let nar_name = format!("{hash}00000000000000000000.nar.zst");
        let payload = format!("nar-bytes-for-{hash}");
        let r1 = http_request_with_auth(
            addr,
            "PUT",
            &format!("/nix-cache/nar/{nar_name}"),
            Some(payload.as_bytes()),
            api_token,
        )
        .await
        .unwrap();
        assert_eq!(r1.status, 200);

        let narinfo = format!(
            "StorePath: {out_path}\n\
             URL: nar/{nar_name}\n\
             Compression: zstd\n\
             FileHash: sha256:0mdqa9w1p6cmli6976v4wi0sw9r4p5prkj7lzfd1877wk11c9c73\n\
             FileSize: {}\n\
             NarHash: sha256:0mdqa9w1p6cmli6976v4wi0sw9r4p5prkj7lzfd1877wk11c9c73\n\
             NarSize: 128\n\
             References:\n",
            payload.len()
        );
        let r2 = http_request_with_auth(
            addr,
            "PUT",
            &format!("/nix-cache/{hash}.narinfo"),
            Some(narinfo.as_bytes()),
            api_token,
        )
        .await
        .unwrap();
        assert_eq!(r2.status, 200);
    }
}

impl NixCommandRunner for MockNixRunner {
    fn eval_flake<'a>(
        &'a self,
        _flake_ref: &'a str,
        _requested_attrs: &'a [String],
        _github_token: Option<&'a str>,
    ) -> BoxFuture<'a, io::Result<EvalOutput>> {
        Box::pin(async move {
            let mut drvs = BTreeMap::new();
            drvs.insert(
                self.deps_drv.clone(),
                RawDerivation {
                    system: "x86_64-linux".into(),
                    input_drvs: vec![],
                    outputs: BTreeMap::from([("out".into(), self.deps_out.clone())]),
                },
            );
            drvs.insert(
                self.clean_drv.clone(),
                RawDerivation {
                    system: "x86_64-linux".into(),
                    input_drvs: vec![self.deps_drv.clone()],
                    outputs: BTreeMap::from([("out".into(), self.clean_out.clone())]),
                },
            );
            drvs.insert(
                self.flaky_drv.clone(),
                RawDerivation {
                    system: "x86_64-linux".into(),
                    input_drvs: vec![self.deps_drv.clone()],
                    outputs: BTreeMap::from([("out".into(), self.flaky_out.clone())]),
                },
            );
            let targets = vec![
                EvaluatedTarget {
                    attr: "checks.x86_64-linux.clean".into(),
                    drv_path: self.clean_drv.clone(),
                    system: "x86_64-linux".into(),
                },
                EvaluatedTarget {
                    attr: "checks.x86_64-linux.flaky".into(),
                    drv_path: self.flaky_drv.clone(),
                    system: "x86_64-linux".into(),
                },
            ];
            Ok(EvalOutput {
                targets,
                drvs,
                log: b"eval ok: 2 checks + 1 shared dep\n".to_vec(),
            })
        })
    }

    fn realise_drv<'a>(
        &'a self,
        req: &'a RealiseDrvRequest,
    ) -> BoxFuture<'a, io::Result<RealiseDrvResult>> {
        Box::pin(async move {
            if req.drv_path == self.deps_drv {
                let n = self.deps_builds.fetch_add(1, Ordering::SeqCst) + 1;
                Self::push_to_cache(&req.cache_url, req.api_token.as_deref(), &self.deps_out).await;
                Ok(RealiseDrvResult {
                    succeeded: true,
                    log: format!("built shared deps attempt={n}\n").into_bytes(),
                    error: None,
                    built_outputs: vec![self.deps_out.clone()],
                })
            } else if req.drv_path == self.clean_drv {
                let n = self.clean_builds.fetch_add(1, Ordering::SeqCst) + 1;
                Self::push_to_cache(&req.cache_url, req.api_token.as_deref(), &self.clean_out)
                    .await;
                Ok(RealiseDrvResult {
                    succeeded: true,
                    log: format!("clean test passed attempt={n}\n").into_bytes(),
                    error: None,
                    built_outputs: vec![self.clean_out.clone()],
                })
            } else if req.drv_path == self.flaky_drv {
                let n = self.flaky_builds.fetch_add(1, Ordering::SeqCst) + 1;
                if n == 1 {
                    // Fail on first attempt and DO NOT push to `/nix-cache`!
                    Ok(RealiseDrvResult {
                        succeeded: false,
                        log: b"flaky test timed out on attempt 1\n".to_vec(),
                        error: Some("flaky test failure".into()),
                        built_outputs: vec![],
                    })
                } else {
                    Self::push_to_cache(&req.cache_url, req.api_token.as_deref(), &self.flaky_out)
                        .await;
                    Ok(RealiseDrvResult {
                        succeeded: true,
                        log: format!("flaky test passed on attempt={n}\n").into_bytes(),
                        error: None,
                        built_outputs: vec![self.flaky_out.clone()],
                    })
                }
            } else {
                Ok(RealiseDrvResult {
                    succeeded: false,
                    log: b"unknown drv\n".to_vec(),
                    error: Some("unknown drv".into()),
                    built_outputs: vec![],
                })
            }
        })
    }
}

async fn wait_for_run_terminal(client: &ApiClient, repo: &str, run_id: &str) -> CiRunState {
    for _ in 0..100 {
        let st: CiRunState = client
            .get(&format!("/v1/ci/runs/{repo}/{run_id}"))
            .await
            .unwrap();
        if st.status.is_terminal() {
            return st;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("timed out waiting for CI run {repo}/{run_id} to reach terminal state");
}

#[tokio::test]
async fn ci_dag_shared_deps_cache_hits_and_flaky_invalidation_e2e() {
    let dir = temp_dir("dag");
    let cfg = NodeConfig::init_cluster(
        &dir,
        "127.0.0.1:0".into(),
        "127.0.0.1:0".into(),
        None,
        BTreeMap::new(),
    )
    .unwrap();
    let api_token = cfg.api_token.clone().unwrap();

    let eng = EngineConfig {
        raft: RaftConfig {
            heartbeat_interval: 1,
            election_timeout_min: 2,
            election_timeout_max: 4,
            max_entries_per_append: 32,
        },
        ..Default::default()
    };
    let runner = Arc::new(MockNixRunner::new());
    let daemon = spawn_daemon_with_ci_runner(
        &dir,
        Arc::new(MockRuntime::new()),
        Arc::new(MockWgRuntime::new()),
        eng,
        IngressConfig::default(),
        DiscoveryConfig::default(),
        CacheConfig::default(),
        runner.clone(),
    )
    .await
    .unwrap();

    let api_addr = daemon.api_addr.to_string();
    let client = ApiClient::new(&api_addr).with_token(Some(api_token.clone()));

    // Wait for cluster leader + self-registered local node (DO shards lazy-init on first CI call!).
    for _ in 0..80 {
        if let Ok(st) = client.get::<alakir::api::StateResponse>("/v1/state").await
            && st.leader_ready
            && !st.state.nodes.is_empty()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // 1. Run #1 (cold): shared `deps` builds ONCE -> fans out `clean` (Pass) + `flaky` (Fail).
    let run1_init: CiRunState = client
        .post(
            "/v1/ci/runs",
            &StartCiRunRequest {
                repo: "kinoko-sh/kinoko-dst".into(),
                flake_ref: "github:kinoko-sh/kinoko-dst/deadbeef".into(),
                attrs: vec![],
                git_rev: Some("deadbeef".into()),
                git_ref: Some("refs/heads/main".into()),
                trigger: Some("push".into()),
                no_cache: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(run1_init.run_id, "run-1");

    let run1 = wait_for_run_terminal(&client, "kinoko-sh/kinoko-dst", "run-1").await;
    assert_eq!(run1.status, CiRunStatus::Failed);
    assert_eq!(run1.nodes.len(), 3, "expected 1 shared dep + 2 checks");
    assert_eq!(runner.deps_builds.load(Ordering::SeqCst), 1);
    assert_eq!(runner.clean_builds.load(Ordering::SeqCst), 1);
    assert_eq!(runner.flaky_builds.load(Ordering::SeqCst), 1);

    // Build logs MUST be archived in S3 CAS and readable over HTTP!
    let flaky_node = run1
        .nodes
        .values()
        .find(|n| n.label == "checks.x86_64-linux.flaky")
        .unwrap()
        .clone();
    assert_eq!(flaky_node.status, CiNodeStatus::Failed);
    assert!(flaky_node.log_digest.is_some());
    let log_resp = http_request_with_auth(
        &api_addr,
        "GET",
        &format!(
            "/v1/ci/runs/kinoko-sh/kinoko-dst/run-1/logs/{}",
            flaky_node.id
        ),
        None,
        Some(&api_token),
    )
    .await
    .unwrap();
    assert_eq!(log_resp.status, 200);
    assert!(String::from_utf8_lossy(&log_resp.body).contains("flaky test timed out on attempt 1"));

    // 2. Retry failed node via `/invalidate` -> ONLY `flaky` re-runs (attempt 2 passes!),
    //    `deps` and `clean` are NOT rebuilt!
    let retry_resp: InvalidateCiRunResponse = client
        .post(
            "/v1/ci/runs/kinoko-sh/kinoko-dst/run-1/invalidate",
            &InvalidateCiRunRequest {
                node_ids: vec![],
                all: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(retry_resp.run.status, CiRunStatus::Running);
    let run1_fixed = wait_for_run_terminal(&client, "kinoko-sh/kinoko-dst", "run-1").await;
    assert_eq!(run1_fixed.status, CiRunStatus::Passed);
    assert_eq!(runner.deps_builds.load(Ordering::SeqCst), 1);
    assert_eq!(runner.clean_builds.load(Ordering::SeqCst), 1);
    assert_eq!(runner.flaky_builds.load(Ordering::SeqCst), 2);

    // 3. Run #2 on the same commit -> 100% cache hit in `/nix-cache` (0 builds invoked)!
    let run2_init: CiRunState = client
        .post(
            "/v1/ci/runs",
            &StartCiRunRequest {
                repo: "kinoko-sh/kinoko-dst".into(),
                flake_ref: "github:kinoko-sh/kinoko-dst/deadbeef".into(),
                attrs: vec![],
                git_rev: Some("deadbeef".into()),
                git_ref: Some("refs/heads/main".into()),
                trigger: Some("push".into()),
                no_cache: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(run2_init.run_id, "run-2");
    let run2 = wait_for_run_terminal(&client, "kinoko-sh/kinoko-dst", "run-2").await;
    assert_eq!(run2.status, CiRunStatus::Passed);
    assert!(
        run2.nodes
            .values()
            .all(|n| n.status == CiNodeStatus::Cached)
    );
    assert_eq!(runner.deps_builds.load(Ordering::SeqCst), 1);
    assert_eq!(runner.clean_builds.load(Ordering::SeqCst), 1);
    assert_eq!(runner.flaky_builds.load(Ordering::SeqCst), 2);

    // 4. Explicitly invalidate the cached `flaky` node in run-2 -> deletes its `.narinfo` from
    //    `/nix-cache` (invalidated_hashes == 1) and forces a fresh rebuild!
    let inv_cached: InvalidateCiRunResponse = client
        .post(
            "/v1/ci/runs/kinoko-sh/kinoko-dst/run-2/invalidate",
            &InvalidateCiRunRequest {
                node_ids: vec![flaky_node.id.clone()],
                all: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(inv_cached.invalidated_hashes, 1);
    let run2_rebuilt = wait_for_run_terminal(&client, "kinoko-sh/kinoko-dst", "run-2").await;
    assert_eq!(run2_rebuilt.status, CiRunStatus::Passed);
    assert_eq!(runner.flaky_builds.load(Ordering::SeqCst), 3);

    // 5. Repo run history lists both runs in newest-first order.
    let repo_state: CiRepoState = client
        .get("/v1/ci/repos/kinoko-sh/kinoko-dst")
        .await
        .unwrap();
    assert_eq!(repo_state.recent_runs.len(), 2);
    assert_eq!(repo_state.recent_runs[0].run_id, "run-2");
    assert_eq!(repo_state.recent_runs[1].run_id, "run-1");

    let _ = daemon.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}
