mod common;

use std::collections::BTreeMap;
use std::net::Ipv4Addr;
use std::sync::Arc;
use std::time::Duration;

use alakir::api::ApiClient;
use alakir::config::NodeConfig;
use alakir::daemon::spawn_daemon_full;
use alakir::discovery::{DiscoveryConfig, DiscoverySnapshot, handle_dns_packet};
use alakir::ingress::IngressConfig;
use alakir::runtime::mock::MockRuntime;
use alakir::wg::mock::MockWgRuntime;
use alakir_core::diff::{derive_service_map, service_vip};
use alakir_core::state::{ClusterState, Command};
use alakir_core::types::{
    AllocDesired, AllocId, AllocObserved, NodeId, NodeRole, NodeStatus, Resources, ServiceName,
    ServiceSpec, StorePath, UpdateStrategy,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, UdpSocket};

use common::{TempDir, engine_cfg, make_spec, wait_until};

fn build_dns_query(id: u16, name: &str, qtype: u16) -> Vec<u8> {
    let mut pkt = Vec::new();
    pkt.extend_from_slice(&id.to_be_bytes());
    pkt.extend_from_slice(&[0x01, 0x00]); // RD=1
    pkt.extend_from_slice(&1u16.to_be_bytes()); // QDCOUNT=1
    pkt.extend_from_slice(&0u16.to_be_bytes());
    pkt.extend_from_slice(&0u16.to_be_bytes());
    pkt.extend_from_slice(&0u16.to_be_bytes());
    for label in name.trim_end_matches('.').split('.') {
        pkt.push(label.len() as u8);
        pkt.extend_from_slice(label.as_bytes());
    }
    pkt.push(0);
    pkt.extend_from_slice(&qtype.to_be_bytes());
    pkt.extend_from_slice(&1u16.to_be_bytes()); // IN
    pkt
}

#[test]
fn test_service_vip_deterministic_and_healthy_only() {
    let api = ServiceName("api".into());
    let db = ServiceName("postgres".into());
    let v1 = service_vip(&api);
    let v2 = service_vip(&api);
    assert_eq!(v1, v2);
    assert_eq!(v1.0[0], 10);
    assert_eq!(v1.0[1], 101);
    assert!((1..=254).contains(&v1.0[2]) && (1..=254).contains(&v1.0[3]));
    assert_ne!(v1, service_vip(&db));

    let mut s = ClusterState::new();
    s = s.apply(&Command::AddNode {
        id: NodeId(1),
        role: NodeRole::Voter,
        wg_pubkey: "k1".into(),
        control_addr: "127.0.0.1:7401".into(),
        labels: BTreeMap::new(),
        capacity: Resources::new(4096, 4000),
    });
    let mut spec = make_spec("postgres", "pg-16", 1, "pg.local");
    spec.internal_port = Some(5432);
    s = s.apply(&Command::DeployService { spec: spec.clone() });
    s = s.apply(&Command::CreateAlloc {
        id: AllocId(1),
        service: db.clone(),
        generation: 1,
        node_id: NodeId(1),
        port: 20000,
        spec,
    });

    // Not healthy yet -> VIP exists with 0 backends.
    let map = derive_service_map(&s);
    assert_eq!(map[&db].port, 5432);
    assert!(map[&db].backends.is_empty());

    // Healthy -> backend routable.
    s = s.apply(&Command::ReportAlloc {
        id: AllocId(1),
        observed: AllocObserved::Healthy,
    });
    assert_eq!(derive_service_map(&s)[&db].backends.len(), 1);

    // Draining alloc or Down node -> immediately excluded!
    let s_drain = s.apply(&Command::SetAllocDesired {
        id: AllocId(1),
        desired: AllocDesired::Drain { since_ms: 100 },
    });
    assert!(derive_service_map(&s_drain)[&db].backends.is_empty());

    let s_down = s.apply(&Command::SetNodeStatus {
        id: NodeId(1),
        status: NodeStatus::Down,
    });
    assert!(derive_service_map(&s_down)[&db].backends.is_empty());

    // Pure DNS wire handler: A returns VIP, AAAA returns NODATA, unknown returns NXDOMAIN.
    let snap = DiscoverySnapshot::from_state(&s);
    let a_resp = handle_dns_packet(&build_dns_query(0x1234, "postgres.alakir", 1), &snap).unwrap();
    assert_eq!(&a_resp[0..2], &0x1234u16.to_be_bytes());
    assert_eq!(a_resp[3] & 0x0F, 0); // NOERROR
    assert_eq!(u16::from_be_bytes([a_resp[6], a_resp[7]]), 1); // ANCOUNT=1
    assert_eq!(&a_resp[a_resp.len() - 4..], &service_vip(&db).0);

    let aaaa_resp =
        handle_dns_packet(&build_dns_query(0x5678, "postgres.alakir", 28), &snap).unwrap();
    assert_eq!(aaaa_resp[3] & 0x0F, 0); // NOERROR
    assert_eq!(u16::from_be_bytes([aaaa_resp[6], aaaa_resp[7]]), 0); // NODATA

    let nx_resp = handle_dns_packet(&build_dns_query(0x9999, "missing.alakir", 1), &snap).unwrap();
    assert_eq!(nx_resp[3] & 0x0F, 3); // NXDOMAIN
}

#[tokio::test]
async fn test_live_udp_dns_and_l4_vip_tcp_forwarding() {
    let dir = TempDir::new("alakir-disc-e2e");
    let cfg = NodeConfig::init_cluster(
        &dir.0,
        "127.0.0.1:0".into(),
        "127.0.0.1:0".into(),
        None,
        BTreeMap::new(),
    )
    .unwrap();
    let token = cfg.api_token.clone().unwrap();

    // Bind two real TCP echo backends on consecutive ports matching our test scheduler port range.
    let mut base_port = 41_200u16;
    let (l1, l2) = loop {
        if let Ok(a) = TcpListener::bind(("127.0.0.1", base_port)).await
            && let Ok(b) = TcpListener::bind(("127.0.0.1", base_port + 1)).await
        {
            break (a, b);
        }
        base_port += 2;
    };
    for (listener, tag) in [(l1, "backend-A"), (l2, "backend-B")] {
        tokio::spawn(async move {
            while let Ok((mut s, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut buf = [0u8; 64];
                    if let Ok(n) = s.read(&mut buf).await
                        && n > 0
                    {
                        let reply = format!("{tag}:{}", String::from_utf8_lossy(&buf[..n]));
                        let _ = s.write_all(reply.as_bytes()).await;
                    }
                });
            }
        });
    }

    let mut ecfg = engine_cfg();
    ecfg.reconcile.port_min = base_port;
    ecfg.reconcile.port_max = base_port + 10;

    let disc_cfg = DiscoveryConfig {
        dns_addr: Some("127.0.0.1:0".into()),
        enable_vip_forwarder: true,
        vip_bind_override: Some(Ipv4Addr::LOCALHOST),
        backend_host_override: Some("127.0.0.1".into()),
    };

    let handle = spawn_daemon_full(
        &dir.0,
        Arc::new(MockRuntime::new()),
        Arc::new(MockWgRuntime::new()),
        ecfg,
        IngressConfig::default(),
        disc_cfg,
    )
    .await
    .unwrap();

    let api_addr = handle.api_addr.to_string();
    let cli = ApiClient::new(&api_addr).with_token(Some(token.clone()));

    wait_until(&api_addr, &token, Duration::from_secs(3), |st| {
        st.is_leader && st.state.nodes.len() == 1
    })
    .await;

    let spec = ServiceSpec {
        name: ServiceName("redis".into()),
        store_path: StorePath("/nix/store/redis-7".into()),
        exec: vec!["bin/redis-server".into()],
        replicas: 2,
        routes: vec![],
        healthcheck: Some(alakir_core::types::HealthCheck::Tcp),
        resources: Resources::new(128, 100),
        env: BTreeMap::new(),
        secrets: vec![],
        secret_env: BTreeMap::new(),
        databases: Vec::new(),
        placement: BTreeMap::new(),
        strategy: UpdateStrategy::Rolling,
        internal_port: Some(6379),
        pre_deploy: None,
        capabilities: None,
        internal_ci: false,
    };
    cli.post_json("/v1/deploy", &spec).await.unwrap();

    let st = wait_until(&api_addr, &token, Duration::from_secs(5), |st| {
        st.service_endpoints
            .get(&ServiceName("redis".into()))
            .is_some_and(|ep| ep.backends.len() == 2)
    })
    .await;
    let expected_vip = st.service_endpoints[&ServiceName("redis".into())].vip;

    // 1. Live UDP DNS query for `redis.alakir` -> returns exact deterministic VIP!
    let dns_addr = handle.discovery.dns_addr.unwrap();
    let sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    sock.send_to(&build_dns_query(0xCAFE, "redis.alakir", 1), dns_addr)
        .await
        .unwrap();
    let mut rbuf = [0u8; 512];
    let (n, _) = tokio::time::timeout(Duration::from_secs(2), sock.recv_from(&mut rbuf))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&rbuf[0..2], &0xCAFEu16.to_be_bytes());
    assert_eq!(rbuf[3] & 0x0F, 0);
    assert_eq!(&rbuf[n - 4..n], &expected_vip.0);

    // 2. Live L4 TCP VIP proxy round-robins across BOTH backends!
    let vip_addr = loop {
        if let Some(&addr) = handle
            .discovery
            .bound_vips
            .lock()
            .unwrap()
            .get(&ServiceName("redis".into()))
        {
            break addr;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };

    let mut seen = std::collections::BTreeSet::new();
    for _ in 0..4 {
        let mut s = TcpStream::connect(vip_addr).await.unwrap();
        s.write_all(b"PING").await.unwrap();
        let mut out = [0u8; 64];
        let n = s.read(&mut out).await.unwrap();
        seen.insert(String::from_utf8_lossy(&out[..n]).into_owned());
    }
    assert!(seen.contains("backend-A:PING"), "seen={seen:?}");
    assert!(seen.contains("backend-B:PING"), "seen={seen:?}");

    handle.shutdown().await.unwrap();
}
