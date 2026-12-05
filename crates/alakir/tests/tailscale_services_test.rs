//! Focused tests for the opt-in Tailscale Services reconciler.
//!
//! These tests never touch the real tailnet, `tailscaled`, or Tailscale credentials:
//! all policy decisions run against in-memory fakes, the OAuth exchange runs against a
//! loopback HTTP stub, and the CLI adapter runs a throwaway shell script.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use alakir::tailscale as ts;
use alakir::tailscale::{
    ApiClient, CliClient, DEFAULT_HOST_TAG, DEFAULT_OAUTH_SCOPES, DEFAULT_SERVICE_TAG, Reconciler,
    ServeConfig, ServiceInfo, ServicePut, StatusInfo, TailscaleApi, TailscaleCli, TailscaleConfig,
    create_service_put, desired_services, is_owned, loopback_ingress_addr, merge_service_put,
    parse_serve_config_json, parse_status_json, redact_secrets, service_name_for_host,
    validate_api_base,
};

fn test_config(ingress: &str) -> TailscaleConfig {
    TailscaleConfig {
        ingress: ingress.parse().expect("test ingress address"),
        service_tag: DEFAULT_SERVICE_TAG.to_string(),
        api_key: None,
        oauth_client_id: "test-client-id".to_string(),
        oauth_client_secret: "test-client-secret".to_string(),
        oauth_scopes: vec![DEFAULT_OAUTH_SCOPES.to_string()],
        self_service: None,
        owners: BTreeSet::new(),
        api_base: "https://api.tailscale.com/api/v2".to_string(),
        cli_path: "tailscale".to_string(),
        cli_timeout: Duration::from_secs(2),
        reconcile_interval: Duration::from_secs(30),
    }
}

fn hosts(list: &[&str]) -> BTreeSet<String> {
    list.iter().map(|h| h.to_string()).collect()
}

// ---------------------------------------------------------------------------
// Pure policy + parsing
// ---------------------------------------------------------------------------

#[test]
fn oauth_default_requests_services_only() {
    assert_eq!(DEFAULT_OAUTH_SCOPES, "services");
    assert!(!DEFAULT_OAUTH_SCOPES.contains("devices"));
    assert!(!DEFAULT_OAUTH_SCOPES.contains("auth_keys"));
}

#[test]
fn api_base_requires_https_except_loopback_http() {
    for ok in [
        "https://api.tailscale.com/api/v2",
        "http://localhost:1234/api/v2",
        "http://127.0.0.1:1234/api/v2",
        "http://127.1.2.3:1234",
        "http://[::1]:1234/api/v2",
    ] {
        assert!(
            validate_api_base(ok).is_ok(),
            "expected {ok} to be accepted"
        );
    }
    for bad in [
        "http://api.tailscale.com/api/v2",
        "http://10.0.0.1/api/v2",
        "http://[2001:db8::1]:1234",
        "http://user:pass@127.0.0.1:1234",
        "ftp://127.0.0.1",
        "https://",
        "not-a-url",
    ] {
        assert!(
            validate_api_base(bad).is_err(),
            "expected {bad} to be rejected"
        );
    }
}

#[test]
fn target_formats_actual_loopback_and_handles_unspecified() {
    assert_eq!(
        test_config("127.0.0.1:7480").target(),
        "http://127.0.0.1:7480"
    );
    assert_eq!(test_config("[::1]:7480").target(), "http://[::1]:7480");
    assert_eq!(
        test_config("0.0.0.0:7480").target(),
        "http://127.0.0.1:7480"
    );
    assert_eq!(test_config("[::]:7480").target(), "http://[::1]:7480");
}

#[test]
fn non_loopback_ingress_is_rejected() {
    assert!(loopback_ingress_addr("127.0.0.1:7480").is_ok());
    assert!(loopback_ingress_addr("[::1]:7480").is_ok());
    assert!(loopback_ingress_addr("0.0.0.0:7480").is_ok());
    assert!(loopback_ingress_addr("[::]:7480").is_ok());
    assert!(loopback_ingress_addr("192.0.2.1:7480").is_err());
    assert!(loopback_ingress_addr("[2001:db8::1]:7480").is_err());
}

#[test]
fn service_host_matching_is_exact_and_single_label() {
    let suffix = "example.ts.net";
    assert_eq!(
        service_name_for_host("graph.example.ts.net", suffix).as_deref(),
        Some("svc:graph")
    );
    assert_eq!(
        service_name_for_host("Graph.EXAMPLE.TS.NET.", suffix).as_deref(),
        Some("svc:graph")
    );
    assert_eq!(
        service_name_for_host("g.example.ts.net", suffix).as_deref(),
        Some("svc:g")
    );
    for rejected in [
        "a.b.example.ts.net",
        "example.ts.net",
        "graph.other.ts.net",
        "*.example.ts.net",
        "graph.example.ts.net:443",
        "graph.example.ts.net/path",
        "graph.alakir.local",
        "_graph.example.ts.net",
        "-graph.example.ts.net",
        "graph-.example.ts.net",
        "graph.example.ts.net.evil",
    ] {
        assert_eq!(
            service_name_for_host(rejected, suffix),
            None,
            "expected {rejected} to be rejected"
        );
    }
}

#[test]
fn desired_services_ignores_non_tailnet_hosts() {
    let desired = desired_services(
        &hosts(&[
            "graph.example.ts.net",
            "api.example.ts.net",
            "graph.alakir.local",
            "a.b.example.ts.net",
            "example.ts.net",
        ]),
        "example.ts.net",
    );
    assert_eq!(
        desired.keys().cloned().collect::<Vec<_>>(),
        vec!["svc:api".to_string(), "svc:graph".to_string()]
    );
    assert_eq!(desired["svc:graph"], "graph.example.ts.net");
}

#[test]
fn status_parses_suffix_tags_and_advertised_services() {
    let raw = br#"{
        "MagicDNSSuffix": "example.ts.net.",
        "Self": {
            "Tags": ["tag:alakir-access"],
            "CapMap": {
                "service-host": [
                    {"svc:graph": ["100.1.1.1", "fd7a::1"]},
                    {"svc:api": ["100.1.1.2", "fd7a::2"]}
                ]
            }
        }
    }"#;
    let status = parse_status_json(raw).expect("status parses");
    assert_eq!(status.suffix, "example.ts.net");
    assert_eq!(status.tags, vec!["tag:alakir-access"]);
    assert!(status.tagged);
    assert_eq!(status.advertised, hosts(&["svc:api", "svc:graph"]));

    // Fallback: derive the suffix from Self.DNSName when CurrentTailnet is absent.
    let fallback = br#"{"Self":{"DNSName":"dev.example.ts.net.","Tags":[]}}"#;
    let status = parse_status_json(fallback).expect("status parses");
    assert_eq!(status.suffix, "example.ts.net");
    assert!(!status.tagged);
}

#[test]
fn serve_config_parses_endpoints() {
    let raw = br#"{
        "version": "0.0.1",
        "services": {
            "svc:graph": {"endpoints": {"tcp:443": "http://127.0.0.1:7480"}},
            "svc:alakir": {"endpoints": {"tcp:443": "http://127.0.0.1:7400"}}
        }
    }"#;
    let cfg = parse_serve_config_json(raw).expect("serve config parses");
    assert_eq!(
        cfg.endpoint("svc:graph", 443),
        Some("http://127.0.0.1:7480")
    );
    assert_eq!(
        cfg.endpoint("svc:alakir", 443),
        Some("http://127.0.0.1:7400")
    );
    assert_eq!(cfg.endpoint("svc:missing", 443), None);
    assert_eq!(
        parse_serve_config_json(b"").unwrap(),
        ServeConfig::default()
    );
}

#[test]
fn create_and_merge_service_preserve_unrelated_fields() {
    let create = create_service_put("svc:graph", DEFAULT_SERVICE_TAG, 443);
    assert_eq!(create.name, "svc:graph");
    assert_eq!(create.ports, vec!["tcp:443"]);
    assert_eq!(create.tags, vec![DEFAULT_SERVICE_TAG]);
    assert!(create.comment.is_some());

    let existing = ServiceInfo {
        id: "vrf1".into(),
        name: "svc:graph".into(),
        display_name: Some("Graph".into()),
        addrs: vec!["100.1.1.1".into(), "fd7a::1".into()],
        comment: Some("manual comment".into()),
        ports: vec!["tcp:80".into()],
        tags: vec![DEFAULT_SERVICE_TAG.into(), "tag:manual".into()],
    };
    let merged = merge_service_put(&existing, DEFAULT_SERVICE_TAG, 443).expect("needs merge");
    assert_eq!(merged.display_name.as_deref(), Some("Graph"));
    assert_eq!(merged.addrs, existing.addrs);
    assert_eq!(merged.comment.as_deref(), Some("manual comment"));
    assert!(merged.ports.contains(&"tcp:80".into()));
    assert!(merged.ports.contains(&"tcp:443".into()));
    assert!(merged.tags.contains(&"tag:manual".into()));

    let complete = ServiceInfo {
        ports: vec!["tcp:443".into()],
        tags: vec![DEFAULT_SERVICE_TAG.into()],
        ..Default::default()
    };
    assert!(merge_service_put(&complete, DEFAULT_SERVICE_TAG, 443).is_none());
    assert!(is_owned(&existing, DEFAULT_SERVICE_TAG));
    assert!(!is_owned(&existing, "tag:other"));
}

#[test]
fn diagnostics_redact_credentials() {
    let text = redact_secrets(
        "id=client-123 secret=super-secret trailing",
        &["client-123", "super-secret"],
    );
    assert!(!text.contains("client-123"));
    assert!(!text.contains("super-secret"));
    assert!(text.contains("<redacted>"));
}

// ---------------------------------------------------------------------------
// Reconciler policy with in-memory fakes
// ---------------------------------------------------------------------------

#[derive(Default)]
struct FakeApi {
    services: Mutex<BTreeMap<String, ServiceInfo>>,
    listed: Mutex<Vec<ServiceInfo>>,
    puts: Mutex<Vec<(String, ServicePut)>>,
    get_errors: Mutex<BTreeSet<String>>,
}

impl FakeApi {
    fn with_service(info: ServiceInfo) -> Self {
        let api = Self::default();
        api.services.lock().unwrap().insert(info.name.clone(), info);
        api
    }

    fn puts(&self) -> Vec<(String, ServicePut)> {
        self.puts.lock().unwrap().clone()
    }
}

impl TailscaleApi for FakeApi {
    fn get_service<'a>(
        &'a self,
        service: &'a str,
    ) -> ts::BoxFut<'a, Result<Option<ServiceInfo>, ts::ApiError>> {
        Box::pin(async move {
            if self.get_errors.lock().unwrap().contains(service) {
                return Err(ts::ApiError {
                    status: Some(hyper::StatusCode::BAD_GATEWAY),
                    message: "simulated outage".into(),
                });
            }
            Ok(self.services.lock().unwrap().get(service).cloned())
        })
    }

    fn list_services<'a>(&'a self) -> ts::BoxFut<'a, Result<Vec<ServiceInfo>, ts::ApiError>> {
        Box::pin(async move { Ok(self.listed.lock().unwrap().clone()) })
    }

    fn put_service<'a>(
        &'a self,
        service: &'a str,
        put: &'a ServicePut,
    ) -> ts::BoxFut<'a, Result<ServiceInfo, ts::ApiError>> {
        Box::pin(async move {
            self.puts
                .lock()
                .unwrap()
                .push((service.to_string(), put.clone()));
            let info = ServiceInfo {
                name: put.name.clone(),
                display_name: put.display_name.clone(),
                addrs: put.addrs.clone(),
                comment: put.comment.clone(),
                ports: put.ports.clone(),
                tags: put.tags.clone(),
                ..Default::default()
            };
            self.services
                .lock()
                .unwrap()
                .insert(service.to_string(), info.clone());
            Ok(info)
        })
    }
}

#[derive(Default)]
struct FakeCli {
    suffix: Mutex<String>,
    tags: Mutex<Vec<String>>,
    advertised: Mutex<BTreeSet<String>>,
    config: Mutex<ServeConfig>,
    calls: Mutex<Vec<String>>,
}

impl FakeCli {
    fn new(suffix: &str) -> Self {
        Self {
            suffix: Mutex::new(suffix.to_string()),
            tags: Mutex::new(vec![DEFAULT_HOST_TAG.to_string()]),
            ..Default::default()
        }
    }

    fn with_endpoint(self, service: &str, target: &str) -> Self {
        self.config
            .lock()
            .unwrap()
            .services
            .entry(service.to_string())
            .or_default()
            .insert("tcp:443".to_string(), target.to_string());
        self
    }

    fn calls(&self) -> Vec<String> {
        self.calls.lock().unwrap().clone()
    }
}

impl TailscaleCli for FakeCli {
    fn status<'a>(&'a self) -> ts::BoxFut<'a, Result<StatusInfo, String>> {
        Box::pin(async move {
            let tags = self.tags.lock().unwrap().clone();
            Ok(StatusInfo {
                suffix: self.suffix.lock().unwrap().clone(),
                tagged: !tags.is_empty(),
                tags,
                advertised: self.advertised.lock().unwrap().clone(),
            })
        })
    }

    fn serve_config<'a>(&'a self) -> ts::BoxFut<'a, Result<ServeConfig, String>> {
        Box::pin(async move { Ok(self.config.lock().unwrap().clone()) })
    }

    fn set_endpoint<'a>(
        &'a self,
        service: &'a str,
        port: u16,
        target: &'a str,
    ) -> ts::BoxFut<'a, Result<(), String>> {
        Box::pin(async move {
            self.calls
                .lock()
                .unwrap()
                .push(format!("set {service} {port} {target}"));
            self.config
                .lock()
                .unwrap()
                .services
                .entry(service.to_string())
                .or_default()
                .insert(format!("tcp:{port}"), target.to_string());
            Ok(())
        })
    }

    fn advertise<'a>(&'a self, service: &'a str) -> ts::BoxFut<'a, Result<(), String>> {
        Box::pin(async move {
            self.calls
                .lock()
                .unwrap()
                .push(format!("advertise {service}"));
            self.advertised.lock().unwrap().insert(service.to_string());
            Ok(())
        })
    }

    fn drain<'a>(&'a self, service: &'a str) -> ts::BoxFut<'a, Result<(), String>> {
        Box::pin(async move {
            self.calls.lock().unwrap().push(format!("drain {service}"));
            Ok(())
        })
    }
}

fn reconciler(api: Arc<FakeApi>, cli: Arc<FakeCli>) -> Reconciler {
    Reconciler::new(test_config("127.0.0.1:7480"), api, cli)
}

#[tokio::test]
async fn creates_configures_and_advertises_new_service() {
    let api = Arc::new(FakeApi::default());
    let cli = Arc::new(FakeCli::new("example.ts.net"));
    let mut rec = reconciler(api.clone(), cli.clone());

    let report = rec.reconcile(&hosts(&["graph.example.ts.net"])).await;

    assert!(report.is_ok(), "unexpected errors: {:?}", report.errors);
    assert_eq!(report.managed, hosts(&["svc:graph"]));
    assert_eq!(report.desired, hosts(&["svc:graph"]));

    let puts = api.puts();
    assert_eq!(puts.len(), 1);
    assert_eq!(puts[0].0, "svc:graph");
    assert_eq!(puts[0].1.ports, vec!["tcp:443"]);
    assert_eq!(puts[0].1.tags, vec![DEFAULT_SERVICE_TAG]);

    let config = cli.config.lock().unwrap().clone();
    assert_eq!(
        config.endpoint("svc:graph", 443),
        Some("http://127.0.0.1:7480")
    );
    assert!(cli.advertised.lock().unwrap().contains("svc:graph"));
    assert!(cli.calls().iter().any(|c| c == "advertise svc:graph"));
    assert!(!cli.calls().iter().any(|c| c.starts_with("drain")));
}

#[tokio::test]
async fn repeated_reconcile_is_idempotent() {
    let api = Arc::new(FakeApi::default());
    let cli = Arc::new(FakeCli::new("example.ts.net"));
    let mut rec = reconciler(api.clone(), cli.clone());
    let route_hosts = hosts(&["graph.example.ts.net"]);

    rec.reconcile(&route_hosts).await;
    let puts_after_first = api.puts().len();
    let calls_after_first = cli.calls().len();

    let report = rec.reconcile(&route_hosts).await;

    assert!(report.is_ok(), "unexpected errors: {:?}", report.errors);
    assert_eq!(api.puts().len(), puts_after_first, "no extra PUT");
    assert_eq!(cli.calls().len(), calls_after_first, "no extra CLI work");
}

#[tokio::test]
async fn externally_managed_service_is_never_touched() {
    let manual = ServiceInfo {
        name: "svc:graph".into(),
        comment: Some("manual".into()),
        ports: vec!["tcp:443".into()],
        tags: vec!["tag:manual".into()],
        ..Default::default()
    };
    let api = Arc::new(FakeApi::with_service(manual.clone()));
    let cli = Arc::new(
        FakeCli::new("example.ts.net").with_endpoint("svc:graph", "http://127.0.0.1:7400"),
    );
    let mut rec = reconciler(api.clone(), cli.clone());

    let report = rec.reconcile(&hosts(&["graph.example.ts.net"])).await;

    assert!(report.is_ok());
    assert_eq!(report.skipped, hosts(&["svc:graph"]));
    assert!(report.managed.is_empty());
    assert!(api.puts().is_empty());
    assert!(
        cli.calls().is_empty(),
        "manual Serve config must not change"
    );
    assert_eq!(
        cli.config.lock().unwrap().endpoint("svc:graph", 443),
        Some("http://127.0.0.1:7400")
    );
    assert_eq!(api.services.lock().unwrap().get("svc:graph"), Some(&manual));
}

#[tokio::test]
async fn owned_service_endpoint_is_corrected_to_loopback_ingress() {
    let owned = ServiceInfo {
        name: "svc:graph".into(),
        ports: vec!["tcp:443".into()],
        tags: vec![DEFAULT_SERVICE_TAG.into()],
        ..Default::default()
    };
    let api = Arc::new(FakeApi::with_service(owned));
    let cli = Arc::new(
        FakeCli::new("example.ts.net").with_endpoint("svc:graph", "http://127.0.0.1:7400"),
    );
    let mut rec = reconciler(api, cli.clone());

    let report = rec.reconcile(&hosts(&["graph.example.ts.net"])).await;

    assert!(report.is_ok(), "{:?}", report.errors);
    assert_eq!(
        cli.config.lock().unwrap().endpoint("svc:graph", 443),
        Some("http://127.0.0.1:7480")
    );
    assert!(
        cli.calls()
            .contains(&"set svc:graph 443 http://127.0.0.1:7480".to_string())
    );
}

#[tokio::test]
async fn missing_port_and_tag_are_added_without_clobbering_metadata() {
    let existing = ServiceInfo {
        name: "svc:graph".into(),
        display_name: Some("Graph".into()),
        addrs: vec!["100.1.1.1".into(), "fd7a::1".into()],
        comment: Some("keep me".into()),
        ports: vec!["tcp:80".into()],
        tags: vec![DEFAULT_SERVICE_TAG.into(), "tag:other".into()],
        ..Default::default()
    };
    let api = Arc::new(FakeApi::with_service(existing.clone()));
    let cli = Arc::new(FakeCli::new("example.ts.net"));
    let mut rec = reconciler(api.clone(), cli);

    let report = rec.reconcile(&hosts(&["graph.example.ts.net"])).await;
    assert!(report.is_ok(), "{:?}", report.errors);

    let puts = api.puts();
    assert_eq!(puts.len(), 1);
    let put = &puts[0].1;
    assert!(put.ports.contains(&"tcp:80".into()));
    assert!(put.ports.contains(&"tcp:443".into()));
    assert!(put.tags.contains(&"tag:other".into()));
    assert_eq!(put.comment.as_deref(), Some("keep me"));
    assert_eq!(put.display_name.as_deref(), Some("Graph"));
    assert_eq!(put.addrs, existing.addrs);
}

#[tokio::test]
async fn removed_route_drains_only_owned_service() {
    let api = Arc::new(FakeApi::default());
    let cli = Arc::new(FakeCli::new("example.ts.net"));
    let mut rec = reconciler(api.clone(), cli.clone());

    rec.reconcile(&hosts(&["graph.example.ts.net", "board.example.ts.net"]))
        .await;
    assert_eq!(rec.owned(), &hosts(&["svc:board", "svc:graph"]));

    let report = rec.reconcile(&hosts(&["board.example.ts.net"])).await;

    assert!(report.is_ok(), "{:?}", report.errors);
    assert_eq!(report.drained, hosts(&["svc:graph"]));
    assert_eq!(rec.owned(), &hosts(&["svc:board"]));
    let drains: Vec<_> = cli
        .calls()
        .into_iter()
        .filter(|c| c.starts_with("drain"))
        .collect();
    assert_eq!(drains, vec!["drain svc:graph".to_string()]);
    // Service definitions are never deleted; the board stays configured.
    assert_eq!(
        cli.config.lock().unwrap().endpoint("svc:board", 443),
        Some("http://127.0.0.1:7480")
    );
    assert!(api.services.lock().unwrap().contains_key("svc:board"));
}

#[tokio::test]
async fn externally_managed_service_is_not_drained_when_route_disappears() {
    let manual = ServiceInfo {
        name: "svc:graph".into(),
        ports: vec!["tcp:443".into()],
        tags: vec!["tag:manual".into()],
        ..Default::default()
    };
    let api = Arc::new(FakeApi::with_service(manual));
    let cli = Arc::new(
        FakeCli::new("example.ts.net").with_endpoint("svc:graph", "http://127.0.0.1:7400"),
    );
    let mut rec = reconciler(api, cli.clone());

    rec.reconcile(&hosts(&["graph.example.ts.net"])).await;
    let report = rec.reconcile(&hosts(&[])).await;

    assert!(report.drained.is_empty());
    assert!(rec.owned().is_empty());
    assert!(!cli.calls().iter().any(|c| c.starts_with("drain")));
}

#[tokio::test]
async fn startup_adopts_tagged_local_service_and_drains_it_when_stale() {
    let old = ServiceInfo {
        name: "svc:old".into(),
        ports: vec!["tcp:443".into()],
        tags: vec![DEFAULT_SERVICE_TAG.into()],
        ..Default::default()
    };
    let api = Arc::new(FakeApi::default());
    api.listed.lock().unwrap().push(old);
    let cli =
        Arc::new(FakeCli::new("example.ts.net").with_endpoint("svc:old", "http://127.0.0.1:7480"));
    let mut rec = reconciler(api, cli.clone());

    let report = rec.reconcile(&hosts(&[])).await;

    assert!(report.is_ok(), "{:?}", report.errors);
    assert_eq!(report.drained, hosts(&["svc:old"]));
    assert!(cli.calls().contains(&"drain svc:old".to_string()));
}

#[tokio::test]
async fn one_service_outage_does_not_block_other_services() {
    let api = Arc::new(FakeApi::default());
    api.get_errors
        .lock()
        .unwrap()
        .insert("svc:graph".to_string());
    let cli = Arc::new(FakeCli::new("example.ts.net"));
    let mut rec = reconciler(api, cli.clone());

    let report = rec
        .reconcile(&hosts(&["graph.example.ts.net", "board.example.ts.net"]))
        .await;

    assert!(!report.is_ok());
    assert!(report.errors.iter().any(|e| e.contains("svc:graph")));
    assert_eq!(report.managed, hosts(&["svc:board"]));
    let calls = cli.calls();
    assert!(calls.contains(&"set svc:board 443 http://127.0.0.1:7480".to_string()));
    assert!(!calls.iter().any(|c| c.contains("svc:graph")));
}

#[tokio::test]
async fn untagged_node_skips_all_mutation() {
    let api = Arc::new(FakeApi::default());
    let cli = Arc::new(FakeCli::new("example.ts.net"));
    *cli.tags.lock().unwrap() = Vec::new();
    let mut rec = reconciler(api.clone(), cli.clone());

    let report = rec.reconcile(&hosts(&["graph.example.ts.net"])).await;

    assert!(report.untagged_node);
    assert!(api.puts().is_empty());
    assert!(cli.calls().is_empty());
}

#[tokio::test]
async fn alternative_node_tag_still_reconciles_for_policy_to_decide() {
    let api = Arc::new(FakeApi::default());
    let cli = Arc::new(FakeCli::new("example.ts.net"));
    *cli.tags.lock().unwrap() = vec!["tag:gateway".to_string()];
    let mut rec = reconciler(api.clone(), cli);

    let report = rec.reconcile(&hosts(&["graph.example.ts.net"])).await;

    assert!(report.is_ok(), "{:?}", report.errors);
    assert_eq!(report.managed, hosts(&["svc:graph"]));
}

// ---------------------------------------------------------------------------
// Real adapters against loopback stubs
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct Recorded {
    method: String,
    path: String,
    authorization: Option<String>,
    body: String,
}

#[tokio::test]
async fn oauth_exchange_and_service_calls_use_services_scope_only() {
    use bytes::Bytes;
    use http_body_util::{BodyExt, Full};
    use hyper::server::conn::http1;
    use hyper::service::service_fn;
    use hyper::{Request, Response, StatusCode};
    use hyper_util::rt::TokioIo;
    use tokio::net::TcpListener;

    let recorded: Arc<Mutex<Vec<Recorded>>> = Arc::new(Mutex::new(Vec::new()));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let rec = recorded.clone();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let rec = rec.clone();
            tokio::spawn(async move {
                let service = service_fn(move |req: Request<hyper::body::Incoming>| {
                    let rec = rec.clone();
                    async move {
                        let method = req.method().to_string();
                        let path = req.uri().path().to_string();
                        let authorization = req
                            .headers()
                            .get(hyper::header::AUTHORIZATION)
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_string);
                        let body = req
                            .into_body()
                            .collect()
                            .await
                            .map(|b| b.to_bytes())
                            .unwrap_or_default();
                        rec.lock().unwrap().push(Recorded {
                            method,
                            path: path.clone(),
                            authorization,
                            body: String::from_utf8_lossy(&body).to_string(),
                        });
                        let payload = if path == "/api/v2/oauth/token" {
                            r#"{"access_token":"tok_test","token_type":"Bearer","expires_in":3600}"#
                        } else if path.contains("/services/") {
                            r#"{"name":"svc:graph","ports":["tcp:443"],"tags":["tag:alakir-svc"]}"#
                        } else {
                            "{}"
                        };
                        Ok::<_, std::convert::Infallible>(
                            Response::builder()
                                .status(StatusCode::OK)
                                .header("content-type", "application/json")
                                .body(Full::new(Bytes::from(payload)))
                                .unwrap(),
                        )
                    }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });

    let mut cfg = test_config("127.0.0.1:7480");
    cfg.api_base = format!("http://{addr}/api/v2");
    let client = ApiClient::new(&cfg).expect("loopback http client");

    let info = client
        .get_service("svc:graph")
        .await
        .expect("get service")
        .expect("service exists");
    assert!(is_owned(&info, DEFAULT_SERVICE_TAG));
    client
        .get_service("svc:graph")
        .await
        .expect("second get service");

    let recorded = recorded.lock().unwrap().clone();
    let token_requests: Vec<_> = recorded
        .iter()
        .filter(|r| r.path == "/api/v2/oauth/token")
        .collect();
    assert_eq!(token_requests.len(), 1, "token must be cached");
    let token = token_requests[0];
    assert_eq!(token.method, "POST");
    assert!(
        token
            .authorization
            .as_deref()
            .unwrap_or("")
            .starts_with("Basic ")
    );
    assert!(token.body.contains("grant_type=client_credentials"));
    assert!(token.body.contains("scope=services"));
    assert!(!token.body.contains("devices"));
    assert!(!token.body.contains("auth_keys"));

    let service_gets: Vec<_> = recorded
        .iter()
        .filter(|r| r.path.contains("/tailnet/-/services/"))
        .collect();
    assert_eq!(service_gets.len(), 2);
    for get in service_gets {
        assert_eq!(get.authorization.as_deref(), Some("Bearer tok_test"));
    }
    assert!(
        !recorded
            .iter()
            .any(|r| r.path.contains("/devices") || r.path.contains("/approved")),
        "reconciler must never call device/approval endpoints"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn cli_adapter_never_receives_credentials_as_arguments() {
    use std::fs;
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!(
        "alakir-tailscale-cli-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    fs::create_dir_all(&dir).unwrap();
    let script = dir.join("tailscale");
    let calls = dir.join("calls.log");
    let body = r#"#!/bin/sh
printf '%s\n' "$*" >> "__CALLS__"
case "$1" in
  status) printf '%s' '{"MagicDNSSuffix":"example.ts.net","Self":{"Tags":["tag:alakir-access"]}}' ;;
  serve) if [ "$2" = "get-config" ]; then printf '%s' '{"version":"0.0.1","services":{}}'; fi ;;
esac
exit 0
"#
    .replace("__CALLS__", &calls.to_string_lossy());
    fs::write(&script, body).unwrap();
    fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();

    let cli = CliClient::new(script.to_string_lossy(), Duration::from_secs(5));
    let status = cli.status().await.expect("status");
    assert_eq!(status.suffix, "example.ts.net");
    assert!(status.tagged);
    cli.serve_config().await.expect("serve config");
    cli.set_endpoint("svc:graph", 443, "http://127.0.0.1:7480")
        .await
        .expect("set endpoint");
    cli.advertise("svc:graph").await.expect("advertise");
    cli.drain("svc:graph").await.expect("drain");

    let logged = fs::read_to_string(&calls).unwrap();
    assert!(logged.contains("status --json"));
    assert!(logged.contains("serve get-config --all"));
    assert!(
        logged.contains(
            "serve --service=svc:graph --https=443 --bg=true --yes http://127.0.0.1:7480"
        )
    );
    assert!(logged.contains("serve advertise svc:graph"));
    assert!(logged.contains("serve drain svc:graph"));
    for forbidden in [
        "test-client-id",
        "test-client-secret",
        "oauth",
        "TAILSCALE_OAUTH",
        "Bearer",
    ] {
        assert!(
            !logged.contains(forbidden),
            "credential material leaked into CLI args: {forbidden}"
        );
    }

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn tailscale_auth_gate_enforces_loopback_owners_and_admin_fallback() {
    use alakir::http::HttpRequest;
    use alakir::tailscale::{TailscaleAuthGate, TailscaleUser, extract_admin_logins};

    let make_req = |login: &str, loopback: bool| HttpRequest {
        method: "GET".into(),
        path: "/v1/state".into(),
        auth_token: None,
        headers: BTreeMap::from([
            ("tailscale-user-login".into(), login.into()),
            ("tailscale-user-name".into(), "Alice Example".into()),
        ]),
        body: Vec::new(),
        peer_is_loopback: loopback,
    };

    // 1. Explicit owners list allows only listed logins on loopback.
    let gate = TailscaleAuthGate::new(BTreeSet::from(["Alice@Example.com".to_string()]));
    let id = gate
        .authorize_request(&make_req("alice@example.com", true))
        .expect("explicit owner on loopback must pass");
    assert_eq!(id.login, "alice@example.com");
    assert_eq!(id.name.as_deref(), Some("Alice Example"));
    assert!(
        gate.authorize_request(&make_req("bob@example.com", true))
            .is_none(),
        "non-owner must be denied"
    );
    assert!(
        gate.authorize_request(&make_req("alice@example.com", false))
            .is_none(),
        "spoofed Tailscale-User-Login from non-loopback peer must be denied"
    );

    // 2. Empty owners list falls back to active tailnet admins (fail-closed before refresh).
    let admin_gate = TailscaleAuthGate::new(BTreeSet::new());
    assert!(
        admin_gate
            .authorize_request(&make_req("alice@example.com", true))
            .is_none(),
        "fail-closed before admin list is populated"
    );
    let admins = extract_admin_logins(&[
        TailscaleUser {
            login_name: "alice@example.com".into(),
            role: "owner".into(),
            status: "active".into(),
            user_type: "member".into(),
            ..Default::default()
        },
        TailscaleUser {
            login_name: "ops@example.com".into(),
            role: "network-admin".into(),
            status: "active".into(),
            user_type: "member".into(),
            ..Default::default()
        },
        TailscaleUser {
            login_name: "dev@example.com".into(),
            role: "member".into(),
            status: "active".into(),
            user_type: "member".into(),
            ..Default::default()
        },
        TailscaleUser {
            login_name: "old-admin@example.com".into(),
            role: "admin".into(),
            status: "suspended".into(),
            user_type: "member".into(),
            ..Default::default()
        },
    ]);
    admin_gate.set_admins(admins);
    assert!(
        admin_gate
            .authorize_request(&make_req("alice@example.com", true))
            .is_some()
    );
    assert!(
        admin_gate
            .authorize_request(&make_req("ops@example.com", true))
            .is_some()
    );
    assert!(
        admin_gate
            .authorize_request(&make_req("dev@example.com", true))
            .is_none()
    );
    assert!(
        admin_gate
            .authorize_request(&make_req("old-admin@example.com", true))
            .is_none()
    );
}

#[tokio::test]
async fn reconciler_serves_self_service_and_never_drains_it() {
    let api = Arc::new(FakeApi::default());
    let cli = Arc::new(FakeCli::new("example.ts.net"));
    let mut cfg = test_config("127.0.0.1:7480");
    cfg.self_service =
        Some(ts::SelfServiceTarget::new("alakir", "127.0.0.1:7400".parse().unwrap()).unwrap());
    let mut r = Reconciler::new(cfg, api.clone(), cli.clone());

    let rep1 = r.reconcile(&hosts(&["graph.example.ts.net"])).await;
    assert!(rep1.is_ok(), "unexpected errors: {:?}", rep1.errors);
    assert!(rep1.configured.contains("svc:alakir"));
    assert!(rep1.configured.contains("svc:graph"));
    assert!(rep1.advertised.contains("svc:alakir"));
    assert!(rep1.advertised.contains("svc:graph"));

    let calls = cli.calls();
    assert!(
        calls
            .iter()
            .any(|c| c == "set svc:alakir 443 http://127.0.0.1:7400")
    );
    assert!(
        calls
            .iter()
            .any(|c| c == "set svc:graph 443 http://127.0.0.1:7480")
    );

    // Removing workload routes drains svc:graph but keeps svc:alakir served.
    let rep2 = r.reconcile(&hosts(&[])).await;
    assert!(rep2.is_ok(), "unexpected errors: {:?}", rep2.errors);
    assert!(rep2.drained.contains("svc:graph"));
    assert!(!rep2.drained.contains("svc:alakir"));
}

#[tokio::test]
async fn api_key_lists_tailnet_admins_directly_without_oauth() {
    use bytes::Bytes;
    use http_body_util::Full;
    use hyper::server::conn::http1;
    use hyper::service::service_fn;
    use hyper_util::rt::TokioIo;
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let seen_auth: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let seen_auth_srv = seen_auth.clone();

    tokio::spawn(async move {
        if let Ok((stream, _)) = listener.accept().await {
            let svc = service_fn(move |req: hyper::Request<hyper::body::Incoming>| {
                let auth_slot = seen_auth_srv.clone();
                async move {
                    if let Some(v) = req.headers().get(hyper::header::AUTHORIZATION) {
                        *auth_slot.lock().unwrap() = v.to_str().ok().map(str::to_string);
                    }
                    let body = serde_json::json!({
                        "users": [
                            { "loginName": "alice@example.com", "role": "owner", "status": "active", "type": "member" },
                            { "loginName": "guest@example.com", "role": "member", "status": "active", "type": "member" }
                        ]
                    })
                    .to_string();
                    Ok::<_, std::convert::Infallible>(
                        hyper::Response::builder()
                            .status(200)
                            .header(hyper::header::CONTENT_TYPE, "application/json")
                            .body(Full::new(Bytes::from(body)))
                            .unwrap(),
                    )
                }
            });
            let _ = http1::Builder::new()
                .serve_connection(TokioIo::new(stream), svc)
                .await;
        }
    });

    let mut cfg = test_config("127.0.0.1:7480");
    cfg.api_base = format!("http://{addr}");
    cfg.api_key = Some("tskey-api-test-123".into());
    cfg.oauth_client_id.clear();
    cfg.oauth_client_secret.clear();

    let admins = ts::fetch_admin_logins(&cfg).await.expect("list admins");
    assert_eq!(admins, BTreeSet::from(["alice@example.com".to_string()]));
    assert_eq!(
        seen_auth.lock().unwrap().as_deref(),
        Some("Bearer tskey-api-test-123")
    );
}

#[test]
fn validate_tailscale_api_key_rejects_auth_and_oauth_keys() {
    assert!(ts::validate_tailscale_api_key("tskey-api-k12345CNTRL-abcdef").is_ok());

    let auth_err = ts::validate_tailscale_api_key("tskey-auth-k12345CNTRL-abcdef").unwrap_err();
    assert!(
        auth_err.contains("auth key") && auth_err.contains("tskey-api-"),
        "unexpected error: {auth_err}"
    );

    let tsnet_auth_err = ts::validate_tailscale_api_key("tsnet_auth_abc123").unwrap_err();
    assert!(
        tsnet_auth_err.contains("auth key"),
        "unexpected error: {tsnet_auth_err}"
    );

    let client_err = ts::validate_tailscale_api_key("tskey-client-k12345-abcdef").unwrap_err();
    assert!(
        client_err.contains("OAuth"),
        "unexpected error: {client_err}"
    );

    assert!(ts::validate_tailscale_api_key("not-a-tailscale-key").is_err());
    assert!(ts::validate_tailscale_api_key("tskey-api-has space").is_err());
}
