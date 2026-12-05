use std::collections::BTreeMap;
use std::time::Duration;

use alakir::runtime::health::probe_health;
use alakir::runtime::mock::MockRuntime;
use alakir::runtime::nix::NixCache;
use alakir::runtime::{UnitRuntime, UnitState, parse_unit_name, unit_name};
use alakir_core::types::{
    Alloc, AllocDesired, AllocId, AllocObserved, HealthCheck, NodeId, Resources, SecretName,
    ServiceName, ServiceSpec, StorePath, UpdateStrategy,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

#[test]
fn test_unit_name_roundtrip() {
    assert_eq!(unit_name(AllocId(42)), "alakir-42.service");
    assert_eq!(parse_unit_name("alakir-42.service"), Some(AllocId(42)));
    assert_eq!(parse_unit_name("sshd.service"), None);
    assert_eq!(parse_unit_name("alakir-abc.service"), None);
}

#[test]
fn test_nix_gcroot_pin_and_unpin() {
    let base = std::env::temp_dir().join(format!(
        "alakir-nix-test-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let fake_store = base.join("fake-store-path");
    std::fs::create_dir_all(&fake_store).unwrap();

    let cache = NixCache::new(None, base.join("gcroots"));
    cache.pin_gcroot(AllocId(7), &fake_store).unwrap();
    let link = cache.gcroot_path(AllocId(7));
    assert_eq!(std::fs::read_link(&link).unwrap(), fake_store);

    // Re-pinning atomically replaces symlink.
    cache.pin_gcroot(AllocId(7), &fake_store).unwrap();
    assert_eq!(std::fs::read_link(&link).unwrap(), fake_store);

    // Unpinning removes symlink and is idempotent.
    cache.unpin_gcroot(AllocId(7)).unwrap();
    assert!(!link.exists());
    cache.unpin_gcroot(AllocId(7)).unwrap();

    let _ = std::fs::remove_dir_all(&base);
}

#[tokio::test]
async fn test_health_probes_tcp_and_http() {
    // 1. TCP probe succeeds on open listener.
    let tcp_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tcp_port = tcp_listener.local_addr().unwrap().port();
    let accept_task = tokio::spawn(async move {
        let _ = tcp_listener.accept().await;
    });
    assert!(
        probe_health(
            "127.0.0.1",
            tcp_port,
            Some(&HealthCheck::Tcp),
            Duration::from_secs(1)
        )
        .await
        .is_ok()
    );
    let _ = accept_task.await;

    // 2. HTTP 200 succeeds; HTTP 503 fails.
    for (status_line, expect_ok) in [
        ("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok", true),
        (
            "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n",
            false,
        ),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let resp = status_line.to_string();
        let srv = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 256];
            let _ = sock.read(&mut buf).await;
            let _ = sock.write_all(resp.as_bytes()).await;
        });
        let res = probe_health(
            "127.0.0.1",
            port,
            Some(&HealthCheck::HttpGet {
                path: "/healthz".into(),
            }),
            Duration::from_secs(1),
        )
        .await;
        assert_eq!(res.is_ok(), expect_ok, "probe result={res:?}");
        let _ = srv.await;
    }

    // 3. None healthcheck always succeeds.
    assert!(
        probe_health("127.0.0.1", 1, None, Duration::from_millis(50))
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn test_mock_runtime_lifecycle() {
    let rt = MockRuntime::new();
    let alloc = Alloc {
        id: AllocId(1),
        kind: alakir_core::types::AllocKind::Service,
        service: ServiceName("api".into()),
        generation: 1,
        node_id: NodeId(1),
        port: 20000,
        spec: ServiceSpec {
            name: ServiceName("api".into()),
            store_path: StorePath("/nix/store/good-app".into()),
            exec: vec!["bin/app".into()],
            replicas: 1,
            routes: vec![],
            healthcheck: None,
            resources: Resources::new(256, 250),
            env: BTreeMap::new(),
            secrets: vec![SecretName("db_pass".into())],
            secret_env: BTreeMap::new(),
            databases: Vec::new(),
            placement: BTreeMap::new(),
            strategy: UpdateStrategy::Rolling,
            internal_port: None,
            pre_deploy: None,
            capabilities: None,
            internal_ci: false,
        },
        secret_versions: BTreeMap::new(),
        desired: AllocDesired::Run,
        observed: AllocObserved::Unknown,
    };
    let mut secrets = BTreeMap::new();
    secrets.insert(SecretName("db_pass".into()), b"s3cr3t".to_vec());

    rt.start_unit(&alloc, &secrets, "127.0.0.1").await.unwrap();
    let listed = rt.list_units().await.unwrap();
    assert_eq!(listed.get(&AllocId(1)), Some(&UnitState::Active));
    assert!(rt.read_logs(AllocId(1), 10).await.unwrap().contains("api"));

    rt.stop_unit(AllocId(1)).await.unwrap();
    assert!(rt.list_units().await.unwrap().is_empty());
}
