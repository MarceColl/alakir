use std::collections::BTreeMap;
use std::io;
use std::net::TcpListener as StdTcpListener;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use alakir::cli::{JoinOpts, join_cluster};
use alakir::config::NodeConfig;
use alakir::daemon::{StateResponse, spawn_daemon_with_ingress};
use alakir::http::http_request;
use alakir::ingress::IngressConfig;
use alakir::ingress::tls::SelfSignedIssuer;
use alakir::runtime::{BoxFuture, UnitRuntime, UnitState};
use alakir::wg::mock::MockWgRuntime;
use alakir_core::engine::EngineConfig;
use alakir_core::raft::RaftConfig;
use alakir_core::schedule::ReconcileConfig;
use alakir_core::types::{
    Alloc, AllocId, AllocObserved, Domain, HealthCheck, NodeRole, Resources, Route, SecretName,
    ServiceName, ServiceSpec, StorePath, UpdateStrategy,
};
use rustls::pki_types::{CertificateDer, ServerName};
use rustls::{ClientConfig, RootCertStore};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio_rustls::TlsConnector;

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "alakir-ingress-e2e-{}-{}-{}",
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

/// Real local HTTP backend runtime: binds an actual TCP server on `127.0.0.1:<alloc.port>`
/// and responds with `<store_tag> proto=<x-forwarded-proto>`.
#[derive(Default)]
struct RealHttpBackendRuntime {
    running: Mutex<BTreeMap<AllocId, watch::Sender<bool>>>,
}

impl UnitRuntime for RealHttpBackendRuntime {
    fn list_units(&self) -> BoxFuture<'_, io::Result<BTreeMap<AllocId, UnitState>>> {
        Box::pin(async move {
            let guard = self.running.lock().unwrap();
            Ok(guard
                .keys()
                .map(|&id| (id, UnitState::Active))
                .collect())
        })
    }

    fn start_unit<'a>(
        &'a self,
        alloc: &'a Alloc,
        _secrets: &'a BTreeMap<SecretName, Vec<u8>>,
        _bind_host: &'a str,
    ) -> BoxFuture<'a, io::Result<()>> {
        Box::pin(async move {
            let listener = TcpListener::bind(("127.0.0.1", alloc.port)).await?;
            let (stop_tx, mut stop_rx) = watch::channel(false);
            let tag = alloc
                .spec
                .store_path
                .0
                .rsplit('/')
                .next()
                .unwrap_or("app")
                .to_string();

            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = stop_rx.changed() => break,
                        accepted = listener.accept() => {
                            let Ok((mut sock, _)) = accepted else { continue };
                            let tag = tag.clone();
                            tokio::spawn(async move {
                                let mut buf = [0u8; 2048];
                                let n = sock.read(&mut buf).await.unwrap_or(0);
                                let req_txt = String::from_utf8_lossy(&buf[..n]);
                                let proto = req_txt
                                    .lines()
                                    .find_map(|l| {
                                        let (k, v) = l.split_once(':')?;
                                        k.eq_ignore_ascii_case("x-forwarded-proto")
                                            .then(|| v.trim().to_string())
                                    })
                                    .unwrap_or_else(|| "none".into());
                                let body = format!("{tag} proto={proto}");
                                let resp = format!(
                                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                                    body.len(),
                                    body
                                );
                                let _ = sock.write_all(resp.as_bytes()).await;
                            });
                        }
                    }
                }
            });

            self.running.lock().unwrap().insert(alloc.id, stop_tx);
            Ok(())
        })
    }

    fn stop_unit(&self, id: AllocId) -> BoxFuture<'_, io::Result<()>> {
        Box::pin(async move {
            if let Some(tx) = self.running.lock().unwrap().remove(&id) {
                let _ = tx.send(true);
            }
            Ok(())
        })
    }

    fn probe_unit<'a>(
        &'a self,
        alloc: &'a Alloc,
        _bind_host: &'a str,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            alakir::runtime::health::probe_health(
                "127.0.0.1",
                alloc.port,
                alloc.spec.healthcheck.as_ref(),
                Duration::from_secs(1),
            )
            .await
        })
    }

    fn read_logs(&self, _id: AllocId, _lines: usize) -> BoxFuture<'_, io::Result<String>> {
        Box::pin(async move { Ok(String::new()) })
    }
}

fn free_local_addr() -> String {
    let l = StdTcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap().to_string()
}

fn engine_cfg() -> EngineConfig {
    EngineConfig {
        raft: RaftConfig {
            heartbeat_interval: 2,
            election_timeout_min: 6,
            election_timeout_max: 12,
            max_entries_per_append: 32,
        },
        reconcile: ReconcileConfig {
            drain_grace_ms: 200,
            port_min: 35_000,
            port_max: 45_000,
            max_unhealthy_retries: 2,
        },
        node_timeout_ms: 3_000,
        snapshot_interval: 16,
    }
}

fn ingress_cfg() -> IngressConfig {
    IngressConfig {
        http_addr: Some("127.0.0.1:0".into()),
        https_addr: Some("127.0.0.1:0".into()),
        redirect_https: true,
        backend_host_override: Some("127.0.0.1".into()),
        cert_issuer: Some(Arc::new(SelfSignedIssuer)),
    }
}

fn app_spec(store: &str) -> ServiceSpec {
    let mut placement = BTreeMap::new();
    placement.insert("backend".into(), "true".into());
    ServiceSpec {
        name: ServiceName("app".into()),
        store_path: StorePath(format!("/nix/store/{store}")),
        exec: vec!["bin/app".into()],
        replicas: 2,
        routes: vec![Route {
            host: Domain("app.alakir.test".into()),
            path_prefix: "/".into(),
        }],
        healthcheck: Some(HealthCheck::HttpGet {
            path: "/healthz".into(),
        }),
        resources: Resources::new(128, 100),
        env: BTreeMap::new(),
        secrets: Vec::new(),
        placement,
        strategy: UpdateStrategy::Rolling,
    }
}

async fn wait_until<F>(addr: &str, timeout: Duration, mut pred: F) -> StateResponse
where
    F: FnMut(&StateResponse) -> bool,
{
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Ok(resp) = http_request(addr, "GET", "/v1/state", None).await
            && resp.status == 200
            && let Ok(st) = serde_json::from_slice::<StateResponse>(&resp.body)
            && pred(&st)
        {
            return st;
        }
        assert!(tokio::time::Instant::now() < deadline, "timed out on {addr}");
        tokio::time::sleep(Duration::from_millis(60)).await;
    }
}

async fn https_get(addr: std::net::SocketAddr, host: &str, path: &str, cert_pem: &[u8]) -> String {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let mut roots = RootCertStore::empty();
    let mut reader = std::io::BufReader::new(cert_pem);
    let certs: Vec<CertificateDer<'static>> =
        rustls_pemfile::certs(&mut reader).collect::<Result<_, _>>().unwrap();
    for c in certs {
        roots.add(c).unwrap();
    }
    let client_cfg = Arc::new(
        ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth(),
    );
    let connector = TlsConnector::from(client_cfg);
    let tcp = TcpStream::connect(addr).await.unwrap();
    let sni = ServerName::try_from(host.to_string()).unwrap();
    let mut tls = connector.connect(sni, tcp).await.unwrap();
    let req = format!("GET {path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n");
    tls.write_all(req.as_bytes()).await.unwrap();
    let mut resp = Vec::new();
    tls.read_to_end(&mut resp).await.unwrap();
    String::from_utf8_lossy(&resp).into_owned()
}

#[tokio::test]
async fn test_multinode_https_ingress_raft_certs_and_rolling_cutover() {
    // 1. Boot Voter 1 (labeled backend=true), Voter 2, and stateless Worker 3 — all with HTTP + HTTPS ingress!
    let d1 = TempDir::new("v1");
    let mut labels1 = BTreeMap::new();
    labels1.insert("backend".into(), "true".into());
    let cfg1 = NodeConfig::init_cluster(
        &d1.0,
        "127.0.0.1:0".into(),
        free_local_addr(),
        None,
        labels1,
    )
    .unwrap();
    let token = cfg1.join_token.clone().unwrap();

    let h1 = spawn_daemon_with_ingress(
        &d1.0,
        Arc::new(RealHttpBackendRuntime::default()),
        Arc::new(MockWgRuntime::new()),
        engine_cfg(),
        ingress_cfg(),
    )
    .await
    .unwrap();
    let api1 = h1.api_addr.to_string();
    wait_until(&api1, Duration::from_secs(5), |st| {
        st.is_leader && st.state.nodes.len() == 1
    })
    .await;

    let d2 = TempDir::new("v2");
    join_cluster(JoinOpts {
        leader_api: api1.clone(),
        token: token.clone(),
        role: NodeRole::Voter,
        data_dir: d2.0.clone(),
        api_addr: "127.0.0.1:0".into(),
        peer_addr: free_local_addr(),
        binary_cache: None,
        labels: BTreeMap::new(),
    })
    .await
    .unwrap();
    let h2 = spawn_daemon_with_ingress(
        &d2.0,
        Arc::new(RealHttpBackendRuntime::default()),
        Arc::new(MockWgRuntime::new()),
        engine_cfg(),
        ingress_cfg(),
    )
    .await
    .unwrap();
    let api2 = h2.api_addr.to_string();
    wait_until(&api2, Duration::from_secs(6), |st| st.state.nodes.len() == 2).await;

    let d3 = TempDir::new("w3");
    join_cluster(JoinOpts {
        leader_api: api1.clone(),
        token,
        role: NodeRole::Worker,
        data_dir: d3.0.clone(),
        api_addr: "127.0.0.1:0".into(),
        peer_addr: free_local_addr(),
        binary_cache: None,
        labels: BTreeMap::new(),
    })
    .await
    .unwrap();
    let h3 = spawn_daemon_with_ingress(
        &d3.0,
        Arc::new(RealHttpBackendRuntime::default()),
        Arc::new(MockWgRuntime::new()),
        engine_cfg(),
        ingress_cfg(),
    )
    .await
    .unwrap();
    let api3 = h3.api_addr.to_string();
    wait_until(&api3, Duration::from_secs(6), |st| st.state.nodes.len() == 3).await;

    // 2. Deploy v1 (`app.alakir.test`) and wait until WORKER 3 has BOTH the healthy routes
    //    AND the Raft-replicated TLS certificate issued by the leader!
    let body_v1 = serde_json::to_vec(&app_spec("v1-app")).unwrap();
    let r = http_request(&api3, "POST", "/v1/deploy", Some(&body_v1))
        .await
        .unwrap();
    assert_eq!(r.status, 200);

    let st_w3 = wait_until(&api3, Duration::from_secs(8), |st| {
        st.state.allocs.len() == 2
            && st
                .state
                .allocs
                .values()
                .all(|a| a.generation == 1 && a.observed == AllocObserved::Healthy)
            && st
                .state
                .certs
                .contains_key(&Domain("app.alakir.test".into()))
    })
    .await;

    let cert_pem = st_w3.state.certs[&Domain("app.alakir.test".into())]
        .cert_pem
        .clone();

    // 3. Hit WORKER 3's HTTPS ingress with real TLS + SNI -> proxied to healthy v1 backend!
    let w3_https = h3.ingress_https_addr.unwrap();
    let resp_v1 = https_get(w3_https, "app.alakir.test", "/hello", &cert_pem).await;
    assert!(
        resp_v1.starts_with("HTTP/1.1 200 OK") && resp_v1.ends_with("v1-app proto=https"),
        "unexpected HTTPS v1 response: {resp_v1:?}"
    );

    // 4. Hit WORKER 3's HTTP ingress -> verifies 308 redirect to HTTPS!
    let w3_http = h3.ingress_http_addr.unwrap();
    let mut raw_http = TcpStream::connect(w3_http).await.unwrap();
    raw_http
        .write_all(b"GET /hello HTTP/1.1\r\nHost: app.alakir.test\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut http_buf = Vec::new();
    raw_http.read_to_end(&mut http_buf).await.unwrap();
    let http_txt = String::from_utf8_lossy(&http_buf);
    assert!(
        http_txt.starts_with("HTTP/1.1 308")
            && http_txt.contains("location: https://app.alakir.test/hello"),
        "expected 308 redirect, got: {http_txt:?}"
    );

    // 5. Rolling deploy to v2 -> Worker 3 HTTPS seamlessly shifts to v2 backend!
    let body_v2 = serde_json::to_vec(&app_spec("v2-app")).unwrap();
    let r = http_request(&api3, "POST", "/v1/deploy", Some(&body_v2))
        .await
        .unwrap();
    assert_eq!(r.status, 200);

    wait_until(&api3, Duration::from_secs(8), |st| {
        st.state.allocs.len() == 2
            && st
                .state
                .allocs
                .values()
                .all(|a| a.generation == 2 && a.observed == AllocObserved::Healthy)
    })
    .await;

    let resp_v2 = https_get(w3_https, "app.alakir.test", "/hello", &cert_pem).await;
    assert!(
        resp_v2.starts_with("HTTP/1.1 200 OK") && resp_v2.ends_with("v2-app proto=https"),
        "unexpected HTTPS v2 response: {resp_v2:?}"
    );

    h3.shutdown().await.unwrap();
    h2.shutdown().await.unwrap();
    h1.shutdown().await.unwrap();
}
