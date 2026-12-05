use std::collections::BTreeMap;

use alakir_core::capabilities::{
    Capabilities, CapabilityGraph, CasOp, DoCapability, DoOp, GraphNodeKind, KnownResources,
    extract_url_host, validate_job_capabilities, validate_service_capabilities,
    validate_worker_capabilities,
};
use alakir_core::state::{ClusterState, Command, CommandOutcome};
use alakir_core::types::{
    CasDigest, DbName, DoClassSpec, JobSpec, PgSpec, Resources, SecretName, ServiceName,
    ServiceSpec, StorePath, UpdateStrategy, WorkerName, WorkerSpec,
};

fn dummy_digest(ch: char) -> CasDigest {
    CasDigest::from_hex(ch.to_string().repeat(64)).unwrap()
}

fn sample_service(name: &str, caps: Option<Capabilities>) -> ServiceSpec {
    ServiceSpec {
        name: ServiceName(name.into()),
        store_path: StorePath("/nix/store/demo".into()),
        exec: vec!["bin/demo".into()],
        replicas: 1,
        routes: Vec::new(),
        healthcheck: None,
        resources: Resources::new(128, 250),
        env: BTreeMap::new(),
        secrets: Vec::new(),
        secret_env: BTreeMap::new(),
        databases: Vec::new(),
        placement: BTreeMap::new(),
        strategy: UpdateStrategy::Rolling,
        internal_port: Some(8080),
        pre_deploy: None,
        capabilities: caps,
        internal_ci: false,
    }
}

fn sample_job(name: &str, caps: Option<Capabilities>) -> JobSpec {
    JobSpec {
        name: name.into(),
        store_path: StorePath("/nix/store/job".into()),
        exec: vec!["bin/import".into()],
        resources: Resources::new(128, 250),
        env: BTreeMap::new(),
        secrets: Vec::new(),
        secret_env: BTreeMap::new(),
        databases: Vec::new(),
        placement: BTreeMap::new(),
        max_retries: 2,
        capabilities: caps,
        internal_ci: false,
    }
}

fn sample_worker(name: &str, classes: Vec<DoClassSpec>, caps: Option<Capabilities>) -> WorkerSpec {
    WorkerSpec {
        name: WorkerName(name.into()),
        wasm_digest: dummy_digest('a'),
        wasm_len: 1024,
        assets_digest: None,
        routes: Vec::new(),
        do_classes: classes,
        env: BTreeMap::new(),
        secret_env: BTreeMap::new(),
        required_secrets: Vec::new(),
        databases: Vec::new(),
        max_fuel: None,
        max_memory_mb: None,
        reply_timeout_ms: None,
        capabilities: caps,
    }
}

#[test]
fn deny_by_default_enforces_every_primitive_and_url_rule() {
    let empty = Capabilities::default();
    assert!(!empty.allows_secret(&SecretName("API_KEY".into())));
    assert!(!empty.allows_database(&DbName("dict".into())));
    assert!(!empty.allows_do(
        Some(&WorkerName("app".into())),
        &WorkerName("app".into()),
        "user",
        DoOp::Call
    ));
    assert!(!empty.allows_service(&ServiceName("morphology".into())));
    assert!(!empty.allows_cas(CasOp::Read));
    assert!(!empty.allows_cas(CasOp::Write));
    assert!(!empty.allows_lease("billing/1"));
    assert!(empty.allows_http_url("https://api.openai.com/v1").is_err());
    assert!(
        empty
            .allows_http_url("http://morphology.alakir/parse")
            .is_err()
    );

    // Shorthand & structured DoCapability matching Nix declarations.
    let parsed = Capabilities {
        secrets: vec![SecretName("OPENAI_KEY".into())],
        databases: vec![DbName("dictionary".into())],
        dos: vec![
            DoCapability::all("user"),
            DoCapability {
                worker: None,
                class: "content-plan".into(),
                ops: vec![DoOp::Call],
            },
            DoCapability::with_worker("other", "billing", vec![DoOp::Call, DoOp::Cast]),
        ],
        services: vec![ServiceName("morphology".into())],
        cas: vec![CasOp::Read],
        leases: vec!["billing/*".into(), "singleton".into()],
        egress: vec!["api.openai.com".into(), "*.typesafe.ai".into()],
    };

    assert!(parsed.allows_secret(&SecretName("OPENAI_KEY".into())));
    assert!(!parsed.allows_secret(&SecretName("OTHER".into())));
    assert!(parsed.allows_database(&DbName("dictionary".into())));
    assert!(!parsed.allows_database(&DbName("analytics".into())));

    let self_w = WorkerName("katarineko".into());
    assert!(parsed.allows_do(Some(&self_w), &self_w, "user", DoOp::Call));
    assert!(parsed.allows_do(Some(&self_w), &self_w, "user", DoOp::Cast));
    assert!(!parsed.allows_do(
        Some(&self_w),
        &WorkerName("other".into()),
        "user",
        DoOp::Call
    ));
    assert!(parsed.allows_do(Some(&self_w), &self_w, "content-plan", DoOp::Call));
    assert!(!parsed.allows_do(Some(&self_w), &self_w, "content-plan", DoOp::Cast));
    assert!(parsed.allows_do(
        Some(&self_w),
        &WorkerName("other".into()),
        "billing",
        DoOp::Cast
    ));

    assert!(parsed.allows_cas(CasOp::Read));
    assert!(!parsed.allows_cas(CasOp::Write));
    assert!(parsed.allows_lease("billing/user-42"));
    assert!(parsed.allows_lease("singleton"));
    assert!(!parsed.allows_lease("billing"));
    assert!(!parsed.allows_lease("other/1"));

    assert!(
        parsed
            .allows_http_url("http://morphology.alakir:8080/analyze")
            .is_ok()
    );
    assert!(parsed.allows_http_url("http://secret-svc.alakir/").is_err());
    assert!(
        parsed
            .allows_http_url("https://API.OPENAI.COM/v1/chat")
            .is_ok()
    );
    assert!(parsed.allows_http_url("https://eu.typesafe.ai/run").is_ok());
    assert!(
        parsed
            .allows_http_url("https://evil-typesafe.ai/run")
            .is_err()
    );
    assert_eq!(
        extract_url_host("https://user:pass@[::1]:8443/path?x=1").as_deref(),
        Some("::1")
    );
}

#[test]
fn fail_closed_validation_and_live_capability_graph() {
    let mut state = ClusterState::new();
    state.apply_mut(&Command::SetSecret {
        name: SecretName("CLERK_KEY".into()),
        encrypted_blob: vec![1, 2, 3],
    });
    state.apply_mut(&Command::CreateDatabase {
        spec: PgSpec::new("dictionary", 1),
        url_secret: SecretName("db/dictionary/url".into()),
        password_secret: SecretName("db/dictionary/password".into()),
        now_ms: 100,
    });

    // Missing secret or database must fail closed both in validator and ClusterState::apply_mut.
    let bad_svc = sample_service(
        "morphology",
        Some(Capabilities {
            secrets: vec![SecretName("NO_SUCH_SECRET".into())],
            databases: vec![DbName("missing_db".into())],
            ..Default::default()
        }),
    );
    let errs = validate_service_capabilities(&bad_svc, &KnownResources::from_state(&state));
    assert_eq!(errs.len(), 2, "expected 2 missing cap errors: {errs:?}");
    assert_eq!(
        state.apply_mut(&Command::DeployService { spec: bad_svc }),
        CommandOutcome::Conflict
    );

    // Valid service deploys cleanly.
    let good_svc = sample_service(
        "morphology",
        Some(Capabilities {
            cas: vec![CasOp::Read],
            ..Default::default()
        }),
    );
    assert!(
        validate_service_capabilities(&good_svc, &KnownResources::from_state(&state)).is_empty()
    );
    assert_eq!(
        state.apply_mut(&Command::DeployService { spec: good_svc }),
        CommandOutcome::Ok
    );

    // Worker referencing existing secret, db, service, and its own DO/Workflow classes passes.
    let worker = sample_worker(
        "edge",
        vec![DoClassSpec::new("user"), DoClassSpec::workflow("story-gen")],
        Some(Capabilities {
            secrets: vec![SecretName("CLERK_KEY".into())],
            databases: vec![DbName("dictionary".into())],
            dos: vec![
                DoCapability::all("user"),
                DoCapability::with_worker("edge", "story-gen", vec![DoOp::Call]),
            ],
            services: vec![ServiceName("morphology".into())],
            cas: vec![CasOp::Read, CasOp::Write],
            leases: vec![String::from("story/*")],
            egress: vec![String::from("api.clerk.com")],
        }),
    );
    let mut known = KnownResources::from_state(&state);
    known.add_worker(&worker);
    assert!(validate_worker_capabilities(&worker, &known).is_empty());
    assert_eq!(
        state.apply_mut(&Command::DeployWorker {
            spec: worker,
            now_ms: 200
        }),
        CommandOutcome::Ok
    );

    // Register a JobDef and trigger it by name without re-sending its spec!
    let job = sample_job(
        "import-dict",
        Some(Capabilities {
            databases: vec![DbName("dictionary".into())],
            cas: vec![CasOp::Read],
            ..Default::default()
        }),
    );
    assert!(validate_job_capabilities(&job, &KnownResources::from_state(&state)).is_empty());
    assert_eq!(
        state.apply_mut(&Command::UpsertJobDef {
            spec: job,
            now_ms: 300
        }),
        CommandOutcome::Ok
    );
    let mut overrides = BTreeMap::new();
    overrides.insert("BATCH_SIZE".into(), "500".into());
    let run_out = state.apply_mut(&Command::RunJobByName {
        name: "import-dict".into(),
        env_override: overrides,
        now_ms: 400,
    });
    let CommandOutcome::JobRun(run_id) = run_out else {
        panic!("expected JobRun outcome, got {run_out:?}");
    };
    assert_eq!(
        state.jobs[&run_id]
            .spec
            .env
            .get("BATCH_SIZE")
            .map(String::as_str),
        Some("500")
    );
    // Running unknown job name fails closed.
    assert_eq!(
        state.apply_mut(&Command::RunJobByName {
            name: "does-not-exist".into(),
            env_override: BTreeMap::new(),
            now_ms: 401
        }),
        CommandOutcome::Conflict
    );

    // Live Capability Graph reflects every node & edge deterministically.
    let graph = CapabilityGraph::from_state(&state);
    assert!(graph.nodes.iter().any(|n| n.id == "worker:edge"));
    assert!(
        graph
            .nodes
            .iter()
            .any(|n| n.id == "do:edge/story-gen" && n.kind == GraphNodeKind::Workflow)
    );
    assert!(graph.nodes.iter().any(|n| n.id == "job:import-dict"));
    assert!(
        graph.edges.iter().any(|e| e.from == "worker:edge"
            && e.to == "db:dictionary"
            && e.capability == "database")
    );
    assert!(graph.edges.iter().any(|e| e.from == "worker:edge"
        && e.to == "service:morphology"
        && e.capability == "service"));
    assert!(graph.edges.iter().any(|e| e.from == "worker:edge"
        && e.to == "egress:api.clerk.com"
        && e.capability == "egress"));
    assert!(graph.edges.iter().any(|e| e.from == "job:import-dict"
        && e.to == "db:dictionary"
        && e.capability == "database"));
    let dot = graph.to_dot();
    assert!(dot.contains("digraph alakir_capabilities"));
    assert!(dot.contains("\"worker:edge\" -> \"service:morphology\""));
}
