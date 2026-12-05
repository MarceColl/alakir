mod common;

use std::collections::BTreeMap;
use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use alakir::api::ApiClient;
use alakir::cli::{JoinOpts, join_cluster};
use alakir::config::NodeConfig;
use alakir::daemon::spawn_daemon_with_ingress;
use alakir::ingress::IngressConfig;
use alakir::ingress::tls::SelfSignedIssuer;
use alakir::runtime::{BoxFuture, UnitRuntime, UnitState};
use alakir::wg::mock::MockWgRuntime;
use alakir_core::engine::EngineConfig;
use alakir_core::types::{
    Alloc, AllocId, AllocObserved, Domain, HealthCheck, NodeRole, SecretName, ServiceSpec,
};
use common::{TempDir, free_local_addr, make_spec, wait_until};
use rustls::pki_types::{CertificateDer, ServerName};
use rustls::{ClientConfig, RootCertStore};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio_rustls::TlsConnector;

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
            Ok(guard.keys().map(|&id| (id, UnitState::Active)).collect())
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

fn ingress_engine_cfg() -> EngineConfig {
    let mut cfg = common::engine_cfg();
    cfg.reconcile.drain_grace_ms = 200;
    cfg.reconcile.port_min = 35_000;
    cfg.reconcile.port_max = 45_000;
    cfg.node_timeout_ms = 3_000;
    cfg
}

fn ingress_cfg() -> IngressConfig {
    IngressConfig {
        http_addr: Some("127.0.0.1:0".into()),
        https_addr: Some("127.0.0.1:0".into()),
        redirect_https: true,
        backend_host_override: Some("127.0.0.1".into()),
        cert_issuer: Some(Arc::new(SelfSignedIssuer)),
        temporal_addr: None,
        tailscale: None,
    }
}

fn app_spec(store: &str) -> ServiceSpec {
    let mut spec = make_spec("app", store, 2, "app.alakir.test");
    spec.exec = vec!["bin/app".into()];
    spec.healthcheck = Some(HealthCheck::HttpGet {
        path: "/healthz".into(),
    });
    spec.placement.insert("backend".into(), "true".into());
    spec
}

async fn https_get(addr: std::net::SocketAddr, host: &str, path: &str, cert_pem: &[u8]) -> String {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let mut roots = RootCertStore::empty();
    let mut reader = std::io::BufReader::new(cert_pem);
    let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut reader)
        .collect::<Result<_, _>>()
        .unwrap();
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
    let api_token = cfg1.api_token.clone().unwrap();

    let h1 = spawn_daemon_with_ingress(
        &d1.0,
        Arc::new(RealHttpBackendRuntime::default()),
        Arc::new(MockWgRuntime::new()),
        ingress_engine_cfg(),
        ingress_cfg(),
    )
    .await
    .unwrap();
    let api1 = h1.api_addr.to_string();
    wait_until(&api1, &api_token, Duration::from_secs(5), |st| {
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
        ingress_engine_cfg(),
        ingress_cfg(),
    )
    .await
    .unwrap();
    let api2 = h2.api_addr.to_string();
    wait_until(&api2, &api_token, Duration::from_secs(6), |st| {
        st.state.nodes.len() == 2
    })
    .await;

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
        ingress_engine_cfg(),
        ingress_cfg(),
    )
    .await
    .unwrap();
    let api3 = h3.api_addr.to_string();
    wait_until(&api3, &api_token, Duration::from_secs(6), |st| {
        st.state.nodes.len() == 3
    })
    .await;

    // 2. Deploy v1 (`app.alakir.test`) and wait until WORKER 3 has BOTH the healthy routes
    //    AND the Raft-replicated TLS certificate issued by the leader!
    let cli3 = ApiClient::new(&api3).with_token(Some(api_token.clone()));
    cli3.post_json("/v1/deploy", &app_spec("v1-app"))
        .await
        .unwrap();

    let st_w3 = wait_until(&api3, &api_token, Duration::from_secs(8), |st| {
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
    cli3.post_json("/v1/deploy", &app_spec("v2-app"))
        .await
        .unwrap();

    wait_until(&api3, &api_token, Duration::from_secs(8), |st| {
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
