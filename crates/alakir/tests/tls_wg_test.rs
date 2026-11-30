use alakir::tls::{
    ClusterCa, PEER_SERVER_NAME, build_mtls_client_config, build_mtls_server_config,
    generate_join_token,
};
use alakir::wg::mock::MockWgRuntime;
use alakir::wg::{WgKeypair, WgRuntime, wg_endpoint_from_control};
use alakir_core::diff::WgPeer;
use alakir_core::types::{NodeId, WgIp};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use rustls::pki_types::ServerName;
use rustls::{ClientConnection, ServerConnection};

fn drive_handshake(client: &mut ClientConnection, server: &mut ServerConnection) -> Result<(), rustls::Error> {
    let mut c2s = Vec::new();
    let mut s2c = Vec::new();
    for _ in 0..16 {
        c2s.clear();
        let _ = client.write_tls(&mut c2s);
        if !c2s.is_empty() {
            let mut slice = c2s.as_slice();
            server.read_tls(&mut slice).unwrap();
            server.process_new_packets()?;
        }

        s2c.clear();
        let _ = server.write_tls(&mut s2c);
        if !s2c.is_empty() {
            let mut slice = s2c.as_slice();
            client.read_tls(&mut slice).unwrap();
            client.process_new_packets()?;
        }

        if !client.is_handshaking() && !server.is_handshaking() {
            return Ok(());
        }
    }
    panic!("TLS handshake did not complete");
}

#[test]
fn test_mtls_accepts_same_ca_and_rejects_foreign_ca() {
    let ca_a = ClusterCa::generate().unwrap();
    let node1 = ca_a.issue_node_cert(NodeId(1)).unwrap();
    let node2 = ca_a.issue_node_cert(NodeId(2)).unwrap();

    let server_cfg = build_mtls_server_config(&ca_a.cert_pem, &node1).unwrap();
    let client_cfg = build_mtls_client_config(&ca_a.cert_pem, &node2).unwrap();

    // 1. Same Cluster CA -> handshake succeeds!
    let sni = ServerName::try_from(PEER_SERVER_NAME.to_string()).unwrap();
    let mut client = ClientConnection::new(client_cfg, sni.clone()).unwrap();
    let mut server = ServerConnection::new(server_cfg.clone()).unwrap();
    drive_handshake(&mut client, &mut server).expect("same-CA mTLS handshake must succeed");

    // 2. Foreign CA -> server MUST reject client cert!
    let ca_b = ClusterCa::generate().unwrap();
    let rogue = ca_b.issue_node_cert(NodeId(99)).unwrap();
    // Rogue trusts CA A's server cert, but presents a client cert signed by CA B.
    let rogue_client_cfg = build_mtls_client_config(&ca_a.cert_pem, &rogue).unwrap();
    let mut rogue_client = ClientConnection::new(rogue_client_cfg, sni).unwrap();
    let mut server2 = ServerConnection::new(server_cfg).unwrap();
    assert!(
        drive_handshake(&mut rogue_client, &mut server2).is_err(),
        "mTLS server must reject client signed by foreign CA"
    );
}

#[test]
fn test_wg_keypair_and_mock_runtime() {
    let k1 = WgKeypair::generate().unwrap();
    let k2 = WgKeypair::generate().unwrap();
    assert_ne!(k1.pubkey_b64, k2.pubkey_b64);
    assert_eq!(STANDARD.decode(&k1.privkey_b64).unwrap().len(), 32);
    assert_eq!(STANDARD.decode(&k1.pubkey_b64).unwrap().len(), 32);

    let tok1 = generate_join_token().unwrap();
    let tok2 = generate_join_token().unwrap();
    assert_eq!(tok1.len(), 64);
    assert_ne!(tok1, tok2);

    assert_eq!(
        wg_endpoint_from_control("198.51.100.1:7401", 51820),
        "198.51.100.1:51820"
    );

    let wg = MockWgRuntime::new();
    wg.ensure_interface(WgIp([10, 100, 0, 1]), 51820, &k1.privkey_b64)
        .unwrap();
    let peer = WgPeer {
        node_id: NodeId(2),
        pubkey: k2.pubkey_b64.clone(),
        wg_ip: WgIp([10, 100, 0, 2]),
        endpoint: "198.51.100.2:7401".into(),
    };
    wg.upsert_peer(&peer).unwrap();
    assert_eq!(wg.list_peers().unwrap().len(), 1);
    wg.remove_peer(&k2.pubkey_b64).unwrap();
    assert!(wg.list_peers().unwrap().is_empty());
}
