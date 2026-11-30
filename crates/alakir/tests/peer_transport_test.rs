use std::collections::BTreeMap;
use std::time::Duration;

use alakir::peer::{PeerFrame, PeerTransport};
use alakir::tls::{ClusterCa, build_mtls_client_config, build_mtls_server_config};
use alakir_core::types::{NodeId, NodeReport};
use tokio::sync::{mpsc, watch};

#[tokio::test]
async fn test_mtls_peer_transport_roundtrip() {
    let ca = ClusterCa::generate().unwrap();
    let cert1 = ca.issue_node_cert(NodeId(1)).unwrap();
    let cert2 = ca.issue_node_cert(NodeId(2)).unwrap();

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (in1_tx, mut in1_rx) = mpsc::channel(16);
    let (in2_tx, mut in2_rx) = mpsc::channel(16);

    let (mut t1, addr1) = PeerTransport::bind(
        "127.0.0.1:0",
        build_mtls_server_config(&ca.cert_pem, &cert1).unwrap(),
        build_mtls_client_config(&ca.cert_pem, &cert1).unwrap(),
        in1_tx,
        shutdown_rx.clone(),
    )
    .await
    .unwrap();

    let (mut t2, addr2) = PeerTransport::bind(
        "127.0.0.1:0",
        build_mtls_server_config(&ca.cert_pem, &cert2).unwrap(),
        build_mtls_client_config(&ca.cert_pem, &cert2).unwrap(),
        in2_tx,
        shutdown_rx,
    )
    .await
    .unwrap();

    t1.upsert_peer(NodeId(2), addr2.to_string());
    t2.upsert_peer(NodeId(1), addr1.to_string());

    t1.send(
        NodeId(2),
        &PeerFrame::Heartbeat {
            report: NodeReport {
                node_id: NodeId(1),
                allocs: BTreeMap::new(),
            },
        },
    );
    t2.send(
        NodeId(1),
        &PeerFrame::Heartbeat {
            report: NodeReport {
                node_id: NodeId(2),
                allocs: BTreeMap::new(),
            },
        },
    );

    let f2 = tokio::time::timeout(Duration::from_secs(2), in2_rx.recv())
        .await
        .unwrap()
        .unwrap();
    let f1 = tokio::time::timeout(Duration::from_secs(2), in1_rx.recv())
        .await
        .unwrap()
        .unwrap();

    assert!(matches!(
        f2,
        PeerFrame::Heartbeat { report } if report.node_id == NodeId(1)
    ));
    assert!(matches!(
        f1,
        PeerFrame::Heartbeat { report } if report.node_id == NodeId(2)
    ));

    let _ = shutdown_tx.send(true);
}
