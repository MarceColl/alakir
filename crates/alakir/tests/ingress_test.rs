use std::collections::BTreeMap;
use std::sync::Arc;

use alakir::ingress::router::{IngressSnapshot, domains_needing_cert, normalize_host};
use alakir::ingress::tls::{
    CertIssuer, ClusterCertResolver, DEFAULT_RENEW_BEFORE_MS, SelfSignedIssuer,
    build_ingress_tls_config,
};
use alakir_core::state::{ClusterState, Command};
use alakir_core::types::{
    AllocDesired, AllocId, AllocObserved, Domain, NodeId, NodeRole, Resources, Route, ServiceName,
    ServiceSpec, StorePath, UpdateStrategy,
};
use rustls::pki_types::{CertificateDer, ServerName};
use rustls::{ClientConfig, ClientConnection, RootCertStore, ServerConnection};
use tokio::sync::mpsc;

fn make_state_with_routes() -> ClusterState {
    let mut s = ClusterState::new();
    s = s.apply(&Command::AddNode {
        id: NodeId(1),
        role: NodeRole::Voter,
        wg_pubkey: "p1".into(),
        control_addr: "127.0.0.1:7401".into(),
        labels: BTreeMap::new(),
        capacity: Resources::new(4096, 4000),
    });

    let spec_root = ServiceSpec {
        name: ServiceName("web".into()),
        store_path: StorePath("/nix/store/web".into()),
        exec: vec!["bin/web".into()],
        replicas: 1,
        routes: vec![Route {
            host: Domain("app.example.com".into()),
            path_prefix: "/".into(),
        }],
        healthcheck: None,
        resources: Resources::new(128, 100),
        env: BTreeMap::new(),
        secrets: vec![],
        secret_env: BTreeMap::new(),
        databases: Vec::new(),
        placement: BTreeMap::new(),
        strategy: UpdateStrategy::Rolling,
        internal_port: None,
        pre_deploy: None,
        capabilities: None,
        internal_ci: false,
    };
    let spec_api = ServiceSpec {
        name: ServiceName("api".into()),
        store_path: StorePath("/nix/store/api".into()),
        exec: vec!["bin/api".into()],
        replicas: 2,
        routes: vec![Route {
            host: Domain("app.example.com".into()),
            path_prefix: "/api".into(),
        }],
        healthcheck: None,
        resources: Resources::new(128, 100),
        env: BTreeMap::new(),
        secrets: vec![],
        secret_env: BTreeMap::new(),
        databases: Vec::new(),
        placement: BTreeMap::new(),
        strategy: UpdateStrategy::Rolling,
        internal_port: None,
        pre_deploy: None,
        capabilities: None,
        internal_ci: false,
    };

    s = s.apply(&Command::DeployService {
        spec: spec_root.clone(),
    });
    s = s.apply(&Command::DeployService {
        spec: spec_api.clone(),
    });

    // Alloc 1 = web (:20000), Alloc 2 & 3 = api (:20001, :20002).
    s = s.apply(&Command::CreateAlloc {
        id: AllocId(1),
        service: ServiceName("web".into()),
        generation: 1,
        node_id: NodeId(1),
        port: 20000,
        spec: spec_root,
    });
    s = s.apply(&Command::CreateAlloc {
        id: AllocId(2),
        service: ServiceName("api".into()),
        generation: 1,
        node_id: NodeId(1),
        port: 20001,
        spec: spec_api.clone(),
    });
    s = s.apply(&Command::CreateAlloc {
        id: AllocId(3),
        service: ServiceName("api".into()),
        generation: 1,
        node_id: NodeId(1),
        port: 20002,
        spec: spec_api,
    });

    for id in [1u64, 2, 3] {
        s = s.apply(&Command::ReportAlloc {
            id: AllocId(id),
            observed: AllocObserved::Healthy,
        });
    }
    s = s.apply(&Command::SetAcmeChallenge {
        token: "tok123".into(),
        key_auth: "tok123.thumbprint".into(),
    });
    s
}

#[test]
fn test_router_longest_prefix_round_robin_and_drain() {
    assert_eq!(normalize_host("App.Example.COM:443"), "app.example.com");
    assert_eq!(normalize_host("[::1]:8080"), "::1");

    let mut state = make_state_with_routes();
    let snap = IngressSnapshot::from_state(&state);

    // Longest prefix: `/api/users` -> api (port 20001/20002), NOT `/` (20000).
    let b1 = snap
        .match_backend("APP.EXAMPLE.COM:443", "/api/users")
        .unwrap();
    let b2 = snap.match_backend("app.example.com", "/api").unwrap();
    assert_ne!(b1.port, b2.port, "should round-robin between api backends");
    assert!([20001, 20002].contains(&b1.port));
    assert!([20001, 20002].contains(&b2.port));

    // Path boundary: `/api2` must NOT match `/api`; falls back to `/` (web :20000).
    let b_fallback = snap.match_backend("app.example.com", "/api2").unwrap();
    assert_eq!(b_fallback.port, 20000);

    // Unknown host -> None.
    assert!(snap.match_backend("other.example.com", "/").is_none());

    // ACME challenge lookup.
    assert_eq!(snap.acme_challenge("tok123"), Some("tok123.thumbprint"));

    // Draining alloc 2 immediately removes it from routing snapshot!
    state = state.apply(&Command::SetAllocDesired {
        id: AllocId(2),
        desired: AllocDesired::Drain { since_ms: 100 },
    });
    let snap2 = IngressSnapshot::from_state(&state);
    for _ in 0..4 {
        assert_eq!(
            snap2
                .match_backend("app.example.com", "/api/x")
                .unwrap()
                .port,
            20002
        );
    }
}

#[tokio::test]
async fn test_dynamic_sni_cert_resolver_and_renewal_detection() {
    let mut state = make_state_with_routes();
    let now_ms = 1_000_000u64;

    // Domain needs cert initially.
    let need = domains_needing_cert(&state, now_ms, DEFAULT_RENEW_BEFORE_MS);
    assert_eq!(need, vec![Domain("app.example.com".into())]);

    // Issue cert via SelfSignedIssuer and commit to ClusterState.
    let (tx, _rx) = mpsc::channel(4);
    let cert = SelfSignedIssuer
        .issue(&Domain("app.example.com".into()), now_ms, tx)
        .await
        .unwrap();
    let cert_pem_copy = cert.cert_pem.clone();
    state = state.apply(&Command::SetCert { cert });

    // No longer needs renewal now; WILL need renewal 70 days later (within 30-day window).
    assert!(domains_needing_cert(&state, now_ms, DEFAULT_RENEW_BEFORE_MS).is_empty());
    let seventy_days_ms = 70 * 24 * 60 * 60 * 1000;
    assert_eq!(
        domains_needing_cert(&state, now_ms + seventy_days_ms, DEFAULT_RENEW_BEFORE_MS),
        vec![Domain("app.example.com".into())]
    );

    // Sync resolver dynamically from ClusterState and verify live TLS SNI handshake!
    let resolver = Arc::new(ClusterCertResolver::new());
    let server_cfg = build_ingress_tls_config(resolver.clone());
    assert!(!resolver.has_cert("app.example.com"));

    resolver.sync_from_state(&state.certs, None);
    assert!(resolver.has_cert("app.example.com"));

    // Trust the self-signed cert on the client side and drive an in-memory TLS handshake.
    let mut roots = RootCertStore::empty();
    let mut reader = std::io::BufReader::new(cert_pem_copy.as_slice());
    let parsed: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut reader)
        .collect::<Result<_, _>>()
        .unwrap();
    for c in parsed {
        roots.add(c).unwrap();
    }
    let client_cfg = Arc::new(
        ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth(),
    );
    let sni = ServerName::try_from("app.example.com".to_string()).unwrap();
    let mut client = ClientConnection::new(client_cfg, sni).unwrap();
    let mut server = ServerConnection::new(server_cfg).unwrap();

    let mut c2s = Vec::new();
    let mut s2c = Vec::new();
    for _ in 0..16 {
        c2s.clear();
        let _ = client.write_tls(&mut c2s);
        if !c2s.is_empty() {
            let mut slice = c2s.as_slice();
            server.read_tls(&mut slice).unwrap();
            server.process_new_packets().unwrap();
        }
        s2c.clear();
        let _ = server.write_tls(&mut s2c);
        if !s2c.is_empty() {
            let mut slice = s2c.as_slice();
            client.read_tls(&mut slice).unwrap();
            client.process_new_packets().unwrap();
        }
        if !client.is_handshaking() && !server.is_handshaking() {
            break;
        }
    }
    assert!(!client.is_handshaking() && !server.is_handshaking());
}
