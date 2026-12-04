use std::collections::BTreeMap;
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

fn s3_metrics_gate() -> &'static tokio::sync::RwLock<()> {
    static GATE: OnceLock<tokio::sync::RwLock<()>> = OnceLock::new();
    GATE.get_or_init(|| tokio::sync::RwLock::new(()))
}

use alakir::api::{ApiClient, ClusterS3CostResponse, SetSecretRequest, StateResponse};
use alakir::ci::{
    BoxFuture, CiWebhookResponse, EvalOutput, InvalidateCiRunRequest, InvalidateCiRunResponse,
    NixCommandRunner, RealiseDrvRequest, RealiseDrvResult, StartCiRunRequest, host_nix_system,
};
use alakir::ci_github::{
    CheckRunUpdate, GitHubAppCreds, GitHubClient, SECRET_GH_APP_ID, SECRET_GH_APP_PRIVATE_KEY,
    SECRET_GH_WEBHOOK_SECRET, sign_github_webhook_body,
};
use alakir::config::{CacheConfig, NodeConfig};
use alakir::daemon::{spawn_daemon_with_ci_backends, spawn_daemon_with_ci_runner};
use alakir::discovery::DiscoveryConfig;
use alakir::http::{http_request_with_auth, http_request_with_headers};
use alakir::ingress::IngressConfig;
use alakir::runtime::mock::MockRuntime;
use alakir::wg::mock::MockWgRuntime;
use alakir_core::ci::{
    CiNodeKind, CiNodeStatus, CiRepoState, CiRunState, CiRunStatus, EvaluatedTarget,
    ImpureEffectSpec, RawDerivation, extract_store_hash,
};
use alakir_core::engine::EngineConfig;
use alakir_core::raft::RaftConfig;
use alakir_core::types::SecretName;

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
    effects: Vec<ImpureEffectSpec>,
    last_eval_token: Mutex<Option<String>>,
    deps_builds: AtomicUsize,
    clean_builds: AtomicUsize,
    flaky_builds: AtomicUsize,
}

impl MockNixRunner {
    fn new() -> Self {
        Self::with_effects(Vec::new())
    }

    fn with_effects(effects: Vec<ImpureEffectSpec>) -> Self {
        Self {
            deps_drv: "/nix/store/11111111111111111111111111111111-deps.drv".into(),
            deps_out: "/nix/store/11111111111111111111111111111112-deps".into(),
            clean_drv: "/nix/store/22222222222222222222222222222221-clean.drv".into(),
            clean_out: "/nix/store/22222222222222222222222222222222-clean".into(),
            flaky_drv: "/nix/store/33333333333333333333333333333331-flaky.drv".into(),
            flaky_out: "/nix/store/33333333333333333333333333333332-flaky".into(),
            effects,
            last_eval_token: Mutex::new(None),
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
        github_token: Option<&'a str>,
    ) -> BoxFuture<'a, io::Result<EvalOutput>> {
        Box::pin(async move {
            *self.last_eval_token.lock().unwrap() = github_token.map(str::to_string);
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
                effects: self.effects.clone(),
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
    let _metrics_shared = s3_metrics_gate().read().await;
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
                effects: vec![],
                git_rev: Some("deadbeef".into()),
                git_ref: Some("refs/heads/main".into()),
                trigger: Some("push".into()),
                installation_id: None,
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

    // Verify both eval and pure-Nix builds executed as isolated Alakir `JobRun`s with
    // deny-by-default capabilities (zero in-daemon `nix` child processes).
    let state_after_run1: alakir::api::StateResponse = client.get("/v1/state").await.unwrap();
    let eval_jobs: Vec<_> = state_after_run1
        .state
        .jobs
        .values()
        .filter(|j| j.spec.name.starts_with("ci-eval-"))
        .collect();
    let drv_jobs: Vec<_> = state_after_run1
        .state
        .jobs
        .values()
        .filter(|j| j.spec.name.starts_with("ci-drv-"))
        .collect();
    assert!(
        !eval_jobs.is_empty(),
        "expected ci-eval JobRun in ClusterState.jobs"
    );
    assert_eq!(
        drv_jobs.len(),
        3,
        "expected 3 isolated ci-drv JobRuns (deps + clean + flaky)"
    );
    for j in eval_jobs.into_iter().chain(drv_jobs.into_iter()) {
        assert!(
            j.spec.capabilities.is_some(),
            "CI job {} must declare deny-by-default capabilities",
            j.spec.name
        );
        assert_eq!(
            j.spec.env.get("ALAKIR_CI_JOB").map(String::as_str),
            Some("1")
        );
    }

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
                effects: vec![],
                git_rev: Some("deadbeef".into()),
                git_ref: Some("refs/heads/main".into()),
                trigger: Some("push".into()),
                installation_id: None,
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

#[derive(Default)]
struct MockGitHubClient {
    next_check_id: AtomicU64,
    /// Records `(repo, installation_id, check_id, CheckRunUpdate)` in call order.
    check_updates: Mutex<Vec<(String, u64, u64, CheckRunUpdate)>>,
}

impl MockGitHubClient {
    fn new() -> Self {
        Self {
            next_check_id: AtomicU64::new(1000),
            check_updates: Mutex::new(Vec::new()),
        }
    }

    fn latest_by_name(&self) -> BTreeMap<String, CheckRunUpdate> {
        let mut out = BTreeMap::new();
        for (_, _, _, u) in self.check_updates.lock().unwrap().iter() {
            out.insert(u.name.clone(), u.clone());
        }
        out
    }
}

impl GitHubClient for MockGitHubClient {
    fn installation_token<'a>(
        &'a self,
        _creds: &'a GitHubAppCreds,
        installation_id: u64,
    ) -> BoxFuture<'a, io::Result<String>> {
        Box::pin(async move { Ok(format!("ghs_mock_inst_{installation_id}")) })
    }

    fn upsert_check_run<'a>(
        &'a self,
        _creds: &'a GitHubAppCreds,
        repo: &'a str,
        installation_id: u64,
        existing_check_id: Option<u64>,
        update: &'a CheckRunUpdate,
    ) -> BoxFuture<'a, io::Result<u64>> {
        Box::pin(async move {
            let cid = existing_check_id
                .unwrap_or_else(|| self.next_check_id.fetch_add(1, Ordering::SeqCst) + 1);
            self.check_updates.lock().unwrap().push((
                repo.to_string(),
                installation_id,
                cid,
                update.clone(),
            ));
            Ok(cid)
        })
    }
}

#[tokio::test]
async fn ci_github_webhook_check_runs_rerun_and_impure_effect_job_e2e() {
    let _metrics_shared = s3_metrics_gate().read().await;
    let dir = temp_dir("slice3");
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

    let effect = ImpureEffectSpec {
        name: "deploy-staging".into(),
        only_ref: Some("refs/heads/main".into()),
        needs: vec![],
        store_path: "checks.x86_64-linux.clean".into(),
        exec: vec!["bin/deploy-staging".into()],
        env: BTreeMap::from([("TARGET_ENV".into(), "staging".into())]),
        secret_env: BTreeMap::from([("DEPLOY_TOKEN".into(), "deploy/aws_token".into())]),
        placement: BTreeMap::new(),
        system: host_nix_system().to_string(),
    };
    let runtime = Arc::new(MockRuntime::new());
    let runner = Arc::new(MockNixRunner::with_effects(vec![effect]));
    let github = Arc::new(MockGitHubClient::new());
    let daemon = spawn_daemon_with_ci_backends(
        &dir,
        runtime.clone(),
        Arc::new(MockWgRuntime::new()),
        eng,
        IngressConfig::default(),
        DiscoveryConfig::default(),
        CacheConfig::default(),
        runner.clone(),
        github.clone(),
    )
    .await
    .unwrap();

    let api_addr = daemon.api_addr.to_string();
    let client = ApiClient::new(&api_addr).with_token(Some(api_token.clone()));

    // Wait for leader + self-registered node.
    for _ in 0..80 {
        if let Ok(st) = client.get::<alakir::api::StateResponse>("/v1/state").await
            && st.leader_ready
            && !st.state.nodes.is_empty()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Store encrypted GitHub App + deploy secrets via standard `/v1/secrets/*`.
    let webhook_secret = "whsec_alakir_ci_test_secret";
    for (name, val) in [
        (SECRET_GH_WEBHOOK_SECRET, webhook_secret),
        (SECRET_GH_APP_ID, "123456"),
        (SECRET_GH_APP_PRIVATE_KEY, "mock-pem-key"),
        ("deploy/aws_token", "aws-secret-staging-42"),
    ] {
        client
            .put(
                &format!("/v1/secrets/{name}"),
                &SetSecretRequest {
                    value: val.as_bytes().to_vec(),
                },
            )
            .await
            .unwrap();
    }

    // 1. Unsigned or wrongly-signed webhook MUST be rejected with 401 (no Bearer token!).
    let push_payload = serde_json::to_vec(&serde_json::json!({
        "ref": "refs/heads/main",
        "after": "cafebabe00112233",
        "deleted": false,
        "repository": { "full_name": "kinoko-sh/kinoko-dst" },
        "installation": { "id": 9901 }
    }))
    .unwrap();
    let bad_resp = http_request_with_headers(
        &api_addr,
        "POST",
        "/v1/ci/webhooks/github",
        Some(&push_payload),
        None,
        &[
            ("X-GitHub-Event", "push"),
            (
                "X-Hub-Signature-256",
                "sha256=0000000000000000000000000000000000000000000000000000000000000000",
            ),
        ],
    )
    .await
    .unwrap();
    assert_eq!(bad_resp.status, 401);

    // 2. Properly HMAC-signed `push` webhook starts `run-1` without needing a Bearer token!
    let push_sig = sign_github_webhook_body(webhook_secret.as_bytes(), &push_payload);
    let ok_resp = http_request_with_headers(
        &api_addr,
        "POST",
        "/v1/ci/webhooks/github",
        Some(&push_payload),
        None,
        &[
            ("X-GitHub-Event", "push"),
            ("X-Hub-Signature-256", &push_sig),
        ],
    )
    .await
    .unwrap();
    assert_eq!(ok_resp.status, 200);
    let wh: CiWebhookResponse = serde_json::from_slice(&ok_resp.body).unwrap();
    assert_eq!(wh.action, "started");
    assert_eq!(wh.run_id.as_deref(), Some("run-1"));

    // Run #1 fails on `flaky` (attempt 1) -> `effect:deploy-staging` MUST be Skipped (not run!).
    let run1 = wait_for_run_terminal(&client, "kinoko-sh/kinoko-dst", "run-1").await;
    assert_eq!(run1.status, CiRunStatus::Failed);
    assert_eq!(
        runner.last_eval_token.lock().unwrap().as_deref(),
        Some("ghs_mock_inst_9901"),
        "expected GitHub App installation token to be minted & passed to eval_flake"
    );
    assert_eq!(
        run1.nodes["effect:deploy-staging"].status,
        CiNodeStatus::Skipped
    );
    assert!(
        runtime
            .snapshot()
            .values()
            .all(|u| u.alloc.spec.env.contains_key("ALAKIR_CI_JOB")),
        "impure deploy job must NOT execute while a pure check failed!"
    );
    let state_fail: alakir::api::StateResponse = client.get("/v1/state").await.unwrap();
    assert!(
        !state_fail
            .state
            .jobs
            .values()
            .any(|j| j.spec.name.contains("deploy-staging")),
        "impure deploy JobRun must NOT be submitted while a pure check failed!"
    );

    // Verify GitHub Check Runs reported per-target & per-effect statuses via the DO outbox!
    let mut checks_after_fail = github.latest_by_name();
    for _ in 0..40 {
        if checks_after_fail
            .get("alakir / effect:deploy-staging")
            .and_then(|c| c.conclusion.as_deref())
            == Some("skipped")
            && checks_after_fail
                .get("alakir / checks.x86_64-linux.flaky")
                .and_then(|c| c.conclusion.as_deref())
                == Some("failure")
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        checks_after_fail = github.latest_by_name();
    }
    assert_eq!(
        checks_after_fail["alakir / checks.x86_64-linux.clean"]
            .conclusion
            .as_deref(),
        Some("success")
    );
    assert_eq!(
        checks_after_fail["alakir / checks.x86_64-linux.flaky"]
            .conclusion
            .as_deref(),
        Some("failure")
    );
    assert_eq!(
        checks_after_fail["alakir / effect:deploy-staging"]
            .conclusion
            .as_deref(),
        Some("skipped")
    );
    let flaky_external_id = checks_after_fail["alakir / checks.x86_64-linux.flaky"]
        .external_id
        .clone();

    // 3. Clicking "Re-run" in GitHub sends `check_run` (`action: rerequested`) -> invalidates
    //    `flaky`, transitively re-queues `effect:deploy-staging`, `flaky` passes on attempt 2,
    //    and `effect:deploy-staging` executes as a real Alakir `JobRun` with `ALAKIR_CI_OUT_*` + secrets!
    let rerun_payload = serde_json::to_vec(&serde_json::json!({
        "action": "rerequested",
        "repository": { "full_name": "kinoko-sh/kinoko-dst" },
        "check_run": { "external_id": flaky_external_id }
    }))
    .unwrap();
    let rerun_sig = sign_github_webhook_body(webhook_secret.as_bytes(), &rerun_payload);
    let rerun_resp = http_request_with_headers(
        &api_addr,
        "POST",
        "/v1/ci/webhooks/github",
        Some(&rerun_payload),
        None,
        &[
            ("X-GitHub-Event", "check_run"),
            ("X-Hub-Signature-256", &rerun_sig),
        ],
    )
    .await
    .unwrap();
    assert_eq!(rerun_resp.status, 200);
    let wh2: CiWebhookResponse = serde_json::from_slice(&rerun_resp.body).unwrap();
    assert_eq!(wh2.action, "invalidated_and_retried");

    let run1_passed = wait_for_run_terminal(&client, "kinoko-sh/kinoko-dst", "run-1").await;
    assert_eq!(
        run1_passed.status,
        CiRunStatus::Passed,
        "run1_passed failed: {:#?}",
        run1_passed.nodes
    );
    let eff_node = &run1_passed.nodes["effect:deploy-staging"];
    assert_eq!(eff_node.status, CiNodeStatus::Passed);
    assert!(eff_node.log_digest.is_some());
    let job_run_id = match &eff_node.kind {
        CiNodeKind::ImpureEffect { job_run_id, .. } => job_run_id.expect("expected JobRunId"),
        _ => panic!("expected ImpureEffect"),
    };

    // Verify the dispatched Alakir JobRun succeeded with `ALAKIR_CI_OUT_*`, `ALAKIR_CI_REV`, and `secret_env`!
    let cluster_st: alakir::api::StateResponse = client.get("/v1/state").await.unwrap();
    let job_run = cluster_st
        .state
        .jobs
        .get(&alakir_core::types::JobRunId(job_run_id))
        .expect("JobRun must exist in ClusterState.jobs");
    assert_eq!(job_run.status, alakir_core::types::JobStatus::Succeeded);
    assert_eq!(
        job_run.spec.store_path.0,
        "/nix/store/22222222222222222222222222222222-clean"
    );
    assert_eq!(
        job_run.spec.env.get("ALAKIR_CI_REV").map(String::as_str),
        Some("cafebabe00112233")
    );
    assert_eq!(
        job_run
            .spec
            .env
            .get("ALAKIR_CI_OUT_CLEAN")
            .map(String::as_str),
        Some("/nix/store/22222222222222222222222222222222-clean")
    );
    assert_eq!(
        job_run.spec.env.get("TARGET_ENV").map(String::as_str),
        Some("staging")
    );
    assert_eq!(
        job_run.spec.secret_env.get("DEPLOY_TOKEN"),
        Some(&SecretName("deploy/aws_token".into()))
    );

    // Verify effect CAS log is readable over HTTP.
    let eff_log = http_request_with_auth(
        &api_addr,
        "GET",
        "/v1/ci/runs/kinoko-sh/kinoko-dst/run-1/logs/effect%3Adeploy-staging",
        None,
        Some(&api_token),
    )
    .await
    .unwrap();
    assert_eq!(eff_log.status, 200);
    assert!(
        String::from_utf8_lossy(&eff_log.body).contains(&format!("JobRun #{job_run_id} succeeded"))
    );

    // Verify GitHub Check Runs updated to `success` for ALL targets + effect via the DO outbox!
    let mut checks_final = github.latest_by_name();
    for _ in 0..40 {
        if checks_final
            .get("alakir / effect:deploy-staging")
            .and_then(|c| c.conclusion.as_deref())
            == Some("success")
            && checks_final
                .get("alakir / checks.x86_64-linux.flaky")
                .and_then(|c| c.conclusion.as_deref())
                == Some("success")
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        checks_final = github.latest_by_name();
    }
    assert_eq!(
        checks_final["alakir / checks.x86_64-linux.flaky"]
            .conclusion
            .as_deref(),
        Some("success")
    );
    assert_eq!(
        checks_final["alakir / effect:deploy-staging"]
            .conclusion
            .as_deref(),
        Some("success")
    );

    // Verify `GET /v1/ci/repos` index lists `kinoko-sh/kinoko-dst` (zero Core Raft bloat!).
    let mut repos: Vec<CiRepoState> = client.get("/v1/ci/repos").await.unwrap();
    for _ in 0..40 {
        if repos
            .first()
            .and_then(|r| r.recent_runs.first())
            .is_some_and(|s| s.status == CiRunStatus::Passed)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        repos = client.get("/v1/ci/repos").await.unwrap();
    }
    assert_eq!(repos.len(), 1);
    assert_eq!(repos[0].repo, "kinoko-sh/kinoko-dst");
    assert_eq!(repos[0].recent_runs[0].status, CiRunStatus::Passed);

    // Terminal CI run must leave zero `ci/*` Chubby leases behind.
    let mut leases_clean = false;
    for _ in 0..40 {
        let st: StateResponse = client.get("/v1/state").await.unwrap();
        if !st
            .state
            .leases
            .keys()
            .any(|k| k.starts_with("ci/run/") || k.starts_with("ci/drv/"))
        {
            leases_clean = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        leases_clean,
        "no ci/* Chubby leases should remain after run completion"
    );

    let _ = daemon.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Mock runner that blocks `eval_flake` indefinitely to simulate a coordinator dying mid-run.
struct HangingEvalRunner;

impl NixCommandRunner for HangingEvalRunner {
    fn eval_flake<'a>(
        &'a self,
        _flake_ref: &'a str,
        _requested_attrs: &'a [String],
        _github_token: Option<&'a str>,
    ) -> BoxFuture<'a, io::Result<EvalOutput>> {
        Box::pin(async move {
            std::future::pending::<()>().await;
            unreachable!()
        })
    }

    fn realise_drv<'a>(
        &'a self,
        _req: &'a RealiseDrvRequest,
    ) -> BoxFuture<'a, io::Result<RealiseDrvResult>> {
        Box::pin(async move { unreachable!() })
    }
}

#[tokio::test]
async fn test_ci_idle_zero_s3_gets_and_chubby_lease_crash_recovery() {
    let dir = temp_dir("lease-recovery");
    let cfg = NodeConfig::init_cluster(
        &dir,
        "127.0.0.1:0".into(),
        "127.0.0.1:0".into(),
        None,
        BTreeMap::new(),
    )
    .unwrap();
    let api_token = cfg.api_token.clone();

    let eng = EngineConfig {
        raft: RaftConfig {
            heartbeat_interval: 1,
            election_timeout_min: 2,
            election_timeout_max: 4,
            max_entries_per_append: 32,
        },
        ..Default::default()
    };
    let runner_hang: Arc<dyn NixCommandRunner> = Arc::new(HangingEvalRunner);
    let daemon1 = spawn_daemon_with_ci_runner(
        &dir,
        Arc::new(MockRuntime::new()),
        Arc::new(MockWgRuntime::new()),
        eng,
        IngressConfig::default(),
        DiscoveryConfig::default(),
        CacheConfig::default(),
        runner_hang,
    )
    .await
    .unwrap();
    let client1 = ApiClient::new(daemon1.api_addr.to_string()).with_token(api_token.clone());

    // Wait for leader + self-registration, then initialize DO shards so the cluster is fully live.
    for _ in 0..80 {
        if let Ok(st) = client1.get::<StateResponse>("/v1/state").await
            && st.is_leader
            && !st.state.nodes.is_empty()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let _: serde_json::Value = client1
        .post("/v1/do/shards/init", &serde_json::json!({}))
        .await
        .unwrap();
    for _ in 0..80 {
        if let Ok(st) = client1.get::<StateResponse>("/v1/state").await
            && !st.state.do_shards.is_empty()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // 1. Idle cluster with DO shards live and 0 CI runs must issue 0 S3 GETs over 1.2s!
    {
        let _metrics_exclusive = s3_metrics_gate().write().await;
        let c0: ClusterS3CostResponse = client1.get("/v1/costs").await.unwrap();
        tokio::time::sleep(Duration::from_millis(1_200)).await;
        let c1: ClusterS3CostResponse = client1.get("/v1/costs").await.unwrap();
        assert_eq!(
            c1.cluster_total.total.gets, c0.cluster_total.total.gets,
            "idle cluster must perform 0 S3 GETs when no CI run leases are expired"
        );
        assert_eq!(
            c1.cluster_total.total.range_gets,
            c0.cluster_total.total.range_gets
        );
    }

    // 2. Start a CI run on daemon1 whose evaluator hangs, verify Chubby lease is held in Raft,
    //    then shut down daemon1 mid-run to simulate a crashed coordinator!
    let started: CiRunState = client1
        .post(
            "/v1/ci/runs",
            &StartCiRunRequest {
                repo: "kinoko-sh/lease-test".into(),
                flake_ref: "github:kinoko-sh/lease-test/deadbeef".into(),
                attrs: Vec::new(),
                effects: Vec::new(),
                git_rev: Some("deadbeef".into()),
                git_ref: Some("refs/heads/main".into()),
                trigger: Some("manual".into()),
                installation_id: None,
                no_cache: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(started.run_id, "run-1");
    // Wait briefly so the DO's durable outbox dispatches the eval JobRun before crash!
    tokio::time::sleep(Duration::from_millis(250)).await;
    let st_active: StateResponse = client1.get("/v1/state").await.unwrap();
    assert!(
        !st_active
            .state
            .leases
            .keys()
            .any(|k| k.starts_with("ci/run/")),
        "DO-orchestrated CI runs must not use run-level ci/run/* leases"
    );

    // Crash/stop daemon1 while `run-1` is still `Evaluating`.
    let _ = daemon1.shutdown().await;

    // 3. Restart node on the same data_dir with a healthy Nix runner -> `_ci/Run`'s durable DO
    //    outbox + alarms recover automatically on `DoRuntime::pump_shard` and complete `run-1`!
    let runner_ok = Arc::new(MockNixRunner::new());
    runner_ok.flaky_builds.store(1, Ordering::SeqCst); // pass on first attempt
    let daemon2 = spawn_daemon_with_ci_runner(
        &dir,
        Arc::new(MockRuntime::new()),
        Arc::new(MockWgRuntime::new()),
        eng,
        IngressConfig::default(),
        DiscoveryConfig::default(),
        CacheConfig::default(),
        runner_ok,
    )
    .await
    .unwrap();
    let client2 = ApiClient::new(daemon2.api_addr.to_string()).with_token(api_token);

    let mut recovered = None;
    for _ in 0..250 {
        if let Ok(st) = client2
            .get::<CiRunState>("/v1/ci/runs/kinoko-sh/lease-test/run-1")
            .await
            && st.status.is_terminal()
        {
            recovered = Some(st);
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let recovered = recovered.expect("DO workflow must recover and finish `run-1` after restart");
    assert_eq!(recovered.status, CiRunStatus::Passed);

    // Wait briefly for post-terminal hash lease release and verify zero `ci/*` leases remain.
    let mut lease_released = false;
    for _ in 0..40 {
        if let Ok(st) = client2.get::<StateResponse>("/v1/state").await
            && !st
                .state
                .leases
                .keys()
                .any(|k| k.starts_with("ci/run/") || k.starts_with("ci/drv/"))
        {
            lease_released = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        lease_released,
        "completed recovered CI run must release all ci/drv/* Chubby leases"
    );

    // 4. After completion, idling again produces 0 S3 GETs.
    {
        let _metrics_exclusive = s3_metrics_gate().write().await;
        let c2: ClusterS3CostResponse = client2.get("/v1/costs").await.unwrap();
        tokio::time::sleep(Duration::from_millis(1_200)).await;
        let c3: ClusterS3CostResponse = client2.get("/v1/costs").await.unwrap();
        assert_eq!(
            c3.cluster_total.total.gets, c2.cluster_total.total.gets,
            "cluster must perform 0 S3 GETs while idle after CI run completes"
        );
    }

    let _ = daemon2.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_ci_hash_level_drv_lease_dedup_and_work_stealing_e2e() {
    let _metrics_shared = s3_metrics_gate().read().await;
    let dir = temp_dir("drv-lease-steal");
    let cfg = NodeConfig::init_cluster(
        &dir,
        "127.0.0.1:0".into(),
        "127.0.0.1:0".into(),
        None,
        BTreeMap::new(),
    )
    .unwrap();
    let api_token = cfg.api_token.clone().unwrap();

    struct StealingMockNixRunner {
        a_started: Arc<tokio::sync::Notify>,
        a_started_flag: std::sync::atomic::AtomicBool,
        a_builds: AtomicUsize,
        b_builds: AtomicUsize,
        in_flight: AtomicUsize,
        max_concurrent: AtomicUsize,
    }
    impl NixCommandRunner for StealingMockNixRunner {
        fn eval_flake<'a>(
            &'a self,
            flake_ref: &'a str,
            _requested_attrs: &'a [String],
            _github_token: Option<&'a str>,
        ) -> BoxFuture<'a, io::Result<EvalOutput>> {
            Box::pin(async move {
                let drv_a = "/nix/store/1111111111111111111111111111111a-check-a.drv";
                let out_a = "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa1-check-a";
                let drv_b = "/nix/store/2222222222222222222222222222222b-check-b.drv";
                let out_b = "/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb2-check-b";

                let mut drvs = BTreeMap::new();
                drvs.insert(
                    drv_a.into(),
                    RawDerivation {
                        system: "x86_64-linux".into(),
                        input_drvs: vec![],
                        outputs: BTreeMap::from([("out".into(), out_a.into())]),
                    },
                );
                let mut targets = vec![EvaluatedTarget {
                    attr: "checks.x86_64-linux.a".into(),
                    drv_path: drv_a.into(),
                    system: "x86_64-linux".into(),
                }];
                if flake_ref.ends_with("/run2") {
                    drvs.insert(
                        drv_b.into(),
                        RawDerivation {
                            system: "x86_64-linux".into(),
                            input_drvs: vec![],
                            outputs: BTreeMap::from([("out".into(), out_b.into())]),
                        },
                    );
                    targets.push(EvaluatedTarget {
                        attr: "checks.x86_64-linux.b".into(),
                        drv_path: drv_b.into(),
                        system: "x86_64-linux".into(),
                    });
                }
                Ok(EvalOutput {
                    targets,
                    drvs,
                    effects: vec![],
                    log: b"eval steal ok\n".to_vec(),
                })
            })
        }

        fn realise_drv<'a>(
            &'a self,
            req: &'a RealiseDrvRequest,
        ) -> BoxFuture<'a, io::Result<RealiseDrvResult>> {
            Box::pin(async move {
                let cur = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                self.max_concurrent.fetch_max(cur, Ordering::SeqCst);

                if req.drv_path.contains("check-a") {
                    self.a_builds.fetch_add(1, Ordering::SeqCst);
                    self.a_started_flag.store(true, Ordering::SeqCst);
                    self.a_started.notify_waiters();
                    tokio::time::sleep(Duration::from_millis(800)).await;
                } else if req.drv_path.contains("check-b") {
                    self.b_builds.fetch_add(1, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(400)).await;
                }

                // Upload realised output to `/nix-cache` so concurrent waiting runs get a cache hit!
                for out_path in &req.output_paths {
                    MockNixRunner::push_to_cache(
                        &req.cache_url,
                        req.api_token.as_deref(),
                        out_path,
                    )
                    .await;
                }
                self.in_flight.fetch_sub(1, Ordering::SeqCst);
                Ok(RealiseDrvResult {
                    succeeded: true,
                    log: format!("built {}\n", req.drv_path).into_bytes(),
                    error: None,
                    built_outputs: req.output_paths.clone(),
                })
            })
        }
    }

    let runner = Arc::new(StealingMockNixRunner {
        a_started: Arc::new(tokio::sync::Notify::new()),
        a_started_flag: std::sync::atomic::AtomicBool::new(false),
        a_builds: AtomicUsize::new(0),
        b_builds: AtomicUsize::new(0),
        in_flight: AtomicUsize::new(0),
        max_concurrent: AtomicUsize::new(0),
    });

    let eng = EngineConfig {
        raft: RaftConfig {
            heartbeat_interval: 1,
            election_timeout_min: 2,
            election_timeout_max: 4,
            max_entries_per_append: 32,
        },
        ..Default::default()
    };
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

    for _ in 0..80 {
        if let Ok(st) = client.get::<StateResponse>("/v1/state").await
            && st.leader_ready
            && !st.state.nodes.is_empty()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // 1. Start `run-1` which builds slow `check-a` and holds `ci/drv/aaa...1`.
    let r1_init: CiRunState = client
        .post(
            "/v1/ci/runs",
            &StartCiRunRequest {
                repo: "kinoko-sh/steal".into(),
                flake_ref: "github:kinoko-sh/steal/run1".into(),
                attrs: vec![],
                effects: vec![],
                git_rev: Some("rev1".into()),
                git_ref: Some("refs/heads/main".into()),
                trigger: Some("push".into()),
                installation_id: None,
                no_cache: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(r1_init.run_id, "run-1");

    // Wait until `run-1` is actively inside `realise_drv(check-a)` holding `ci/drv/aaa...1`.
    if !runner.a_started_flag.load(Ordering::SeqCst) {
        tokio::time::timeout(Duration::from_secs(10), runner.a_started.notified())
            .await
            .expect("run-1 must start building check-a");
    }

    // 2. Start `run-2` needing BOTH `check-a` (contested!) and `check-b` (uncontested!).
    //    `run-2` must NOT block on `check-a`: it must steal `check-b` in parallel, then wake
    //    on `ci/drv/aaa...1` release and mark `check-a` as `Cached`!
    let r2_init: CiRunState = client
        .post(
            "/v1/ci/runs",
            &StartCiRunRequest {
                repo: "kinoko-sh/steal".into(),
                flake_ref: "github:kinoko-sh/steal/run2".into(),
                attrs: vec![],
                effects: vec![],
                git_rev: Some("rev2".into()),
                git_ref: Some("refs/heads/main".into()),
                trigger: Some("push".into()),
                installation_id: None,
                no_cache: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(r2_init.run_id, "run-2");

    let run1 = wait_for_run_terminal(&client, "kinoko-sh/steal", "run-1").await;
    let run2 = wait_for_run_terminal(&client, "kinoko-sh/steal", "run-2").await;
    assert_eq!(run1.status, CiRunStatus::Passed);
    assert_eq!(run2.status, CiRunStatus::Passed);

    assert_eq!(
        runner.a_builds.load(Ordering::SeqCst),
        1,
        "shared derivation check-a must build ONCE across concurrent runs!"
    );
    assert_eq!(
        runner.b_builds.load(Ordering::SeqCst),
        1,
        "independent derivation check-b must build once"
    );
    assert!(
        runner.max_concurrent.load(Ordering::SeqCst) >= 2,
        "loser run-2 must steal check-b in parallel while run-1 builds check-a (max_concurrent={})",
        runner.max_concurrent.load(Ordering::SeqCst)
    );
    let r2_a = run2
        .nodes
        .values()
        .find(|n| n.label == "checks.x86_64-linux.a")
        .unwrap();
    assert_eq!(
        r2_a.status,
        CiNodeStatus::Cached,
        "run-2 must mark contested check-a as Cached after run-1 releases ci/drv/* lease"
    );

    // Zero leaked `ci/run/*` or `ci/drv/*` leases after both runs finish!
    let mut clean_leases = false;
    for _ in 0..40 {
        if let Ok(st) = client.get::<StateResponse>("/v1/state").await
            && !st
                .state
                .leases
                .keys()
                .any(|k| k.starts_with("ci/run/") || k.starts_with("ci/drv/"))
        {
            clean_leases = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(clean_leases, "no ci/run/* or ci/drv/* leases may leak");

    let _ = daemon.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}
