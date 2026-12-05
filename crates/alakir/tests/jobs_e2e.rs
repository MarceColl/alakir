mod common;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use alakir::api::{ApiClient, UpsertCronRequest};
use alakir::cli::{wait_for_job, wait_for_rollout};
use alakir::config::NodeConfig;
use alakir::daemon::spawn_daemon;
use alakir::runtime::mock::MockRuntime;
use alakir::wg::mock::MockWgRuntime;
use alakir_core::types::{
    AllocObserved, ConcurrencyPolicy, CronName, JobSpec, JobStatus, Resources, ServiceName,
    StorePath,
};

use common::{TempDir, engine_cfg, make_spec, wait_until};

fn make_job(name: &str, store: &str, max_retries: u32) -> JobSpec {
    JobSpec {
        name: name.into(),
        store_path: StorePath(format!("/nix/store/{store}")),
        exec: vec!["bin/run".into()],
        resources: Resources::new(64, 100),
        env: BTreeMap::new(),
        secrets: Vec::new(),
        secret_env: BTreeMap::new(),
        databases: Vec::new(),
        placement: BTreeMap::new(),
        max_retries,
        capabilities: None,
        internal_ci: false,
    }
}

#[tokio::test]
async fn test_daemon_oneshot_jobs_cron_and_pre_deploy_gate() {
    let dir = TempDir::new("alakir-jobs-e2e");
    let cfg = NodeConfig::init_cluster(
        &dir.0,
        "127.0.0.1:0".into(),
        "127.0.0.1:0".into(),
        None,
        BTreeMap::new(),
    )
    .unwrap();
    let token = cfg.api_token.clone().unwrap();

    let rt = Arc::new(MockRuntime::new());
    let handle = spawn_daemon(
        &dir.0,
        rt.clone(),
        Arc::new(MockWgRuntime::new()),
        engine_cfg(),
    )
    .await
    .unwrap();
    let addr = handle.api_addr.to_string();
    let cli = ApiClient::new(&addr).with_token(Some(token.clone()));

    wait_until(&addr, &token, Duration::from_secs(3), |st| {
        st.is_leader && st.state.nodes.len() == 1
    })
    .await;

    // 1. Run a manual one-shot job -> succeeds and cleans up its transient unit!
    cli.post_json("/v1/jobs", &make_job("seed-db", "seed-ok", 2))
        .await
        .unwrap();
    wait_for_job(&cli, 1, Duration::from_secs(5)).await.unwrap();
    wait_until(&addr, &token, Duration::from_secs(3), |st| {
        st.state.allocs.is_empty()
    })
    .await;

    // 2. Invalid cron expression is rejected with 400; valid cron is stored in Raft.
    let bad_cron = cli
        .put(
            "/v1/crons/bad",
            &UpsertCronRequest {
                schedule: "not a cron".into(),
                job: make_job("bad", "bad", 1),
                concurrency: ConcurrencyPolicy::Forbid,
                paused: false,
            },
        )
        .await;
    assert!(bad_cron.is_err(), "invalid cron must return HTTP 400");

    cli.put(
        "/v1/crons/nightly-backup",
        &UpsertCronRequest {
            schedule: "@daily".into(),
            job: make_job("backup", "backup-ok", 2),
            concurrency: ConcurrencyPolicy::Forbid,
            paused: false,
        },
    )
    .await
    .unwrap();
    let st_cron = wait_until(&addr, &token, Duration::from_secs(3), |st| {
        st.state
            .crons
            .contains_key(&CronName("nightly-backup".into()))
    })
    .await;
    assert_eq!(
        st_cron.state.crons[&CronName("nightly-backup".into())].schedule,
        "@daily"
    );

    // 3. Deploy service gen 1 with a GOOD pre_deploy migration -> migration runs first, then web starts!
    let mut web_v1 = make_spec("web", "web-v1", 2, "web.local");
    web_v1.pre_deploy = Some(make_job("migrate-v1", "mig-ok", 2));
    cli.post_json("/v1/deploy", &web_v1).await.unwrap();
    wait_for_rollout(&cli, &ServiceName("web".into()), 1, Duration::from_secs(5))
        .await
        .unwrap();

    // 4. Deploy service gen 2 with a BROKEN pre_deploy migration -> fails fast and leaves gen 1 serving!
    let mut web_v2 = make_spec("web", "web-v2", 2, "web.local");
    web_v2.pre_deploy = Some(make_job("migrate-v2-bad", "broken-mig", 2));
    cli.post_json("/v1/deploy", &web_v2).await.unwrap();

    let err = wait_for_rollout(&cli, &ServiceName("web".into()), 2, Duration::from_secs(5)).await;
    assert!(err.is_err(), "broken pre_deploy must fail wait_for_rollout");
    assert!(
        err.unwrap_err().to_string().contains("pre_deploy"),
        "error should explain pre_deploy failure"
    );

    let st_after = wait_until(&addr, &token, Duration::from_secs(3), |st| {
        st.state
            .jobs
            .values()
            .any(|j| j.spec.name == "migrate-v2-bad" && matches!(j.status, JobStatus::Failed(_)))
    })
    .await;
    let healthy_gen1 = st_after
        .state
        .allocs
        .values()
        .filter(|a| a.generation == 1 && a.observed == AllocObserved::Healthy)
        .count();
    assert_eq!(
        healthy_gen1, 2,
        "gen 1 must remain 100% healthy after failed migration"
    );

    handle.shutdown().await.unwrap();
}
