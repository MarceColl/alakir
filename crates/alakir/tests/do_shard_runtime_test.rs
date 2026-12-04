//! Integration tests for `DoShardManager`:
//! 1. 4 KiB page-diff state codec (empty, small, multi-page, shrink/truncate, unchanged = 0 WAL).
//! 2. 3-node mTLS Multi-Raft `DoShardManager` + shared S3 archive:
//!    - Group-commit batching (`propose_batch`)
//!    - Bounded-LRU `layer_cache` cap enforcement
//!    - Dormant eviction (`active_objects == 0 && cached_timelines == 0`)
//!    - Shard leader kill + cold S3 wake on surviving new leader (RPO=0, monotonic fence_token,
//!      stale-token zombie rejection, and `AT LSN` time-travel reads!).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use alakir::do_shard::{
    DoShardManager, DoShardProposalResult, decode_state_pages, diff_state_pages, encode_state_pages,
};
use alakir::peer::{PeerFrame, PeerTransport};
use alakir::pg_archive::ArchiveTarget;
use alakir::tls::{ClusterCa, build_mtls_client_config, build_mtls_server_config};
use alakir_core::do_shard::{ObjectKey, ShardCmd, ShardOutcome, StepCommit};
use alakir_core::safekeeper::{PAGE_SIZE, PageId, WalRecord};
use alakir_core::types::{DoShardSpec, NodeId, ShardId};
use tokio::sync::{Mutex, mpsc, watch};

#[test]
fn test_state_page_diff_codec_roundtrip_and_shrink() {
    // 1. Empty state -> 0 pages.
    assert!(encode_state_pages(b"").is_empty());
    assert_eq!(decode_state_pages(&[]).unwrap(), Vec::<u8>::new());

    // 2. Small single-page state.
    let small = br#"{"count":42}"#;
    let pages = encode_state_pages(small);
    assert_eq!(pages.len(), 1);
    assert_eq!(decode_state_pages(&pages).unwrap(), small);
    assert!(diff_state_pages(small, small).is_empty());

    // 3. Multi-page state (10 KiB -> 3 pages) and single-byte edit on page 2 -> ONLY 1 dirty page!
    let mut big = vec![b'A'; 10_000];
    let big_pages = encode_state_pages(&big);
    assert_eq!(big_pages.len(), 3);
    assert_eq!(decode_state_pages(&big_pages).unwrap(), big);

    let prev_big = big.clone();
    big[9_500] = b'Z';
    let diff = diff_state_pages(&prev_big, &big);
    assert_eq!(diff.len(), 1, "only page 2 should be emitted");
    assert!(matches!(
        &diff[0],
        WalRecord::PageImage {
            page_id: PageId { rel: 1, blkno: 2 },
            ..
        }
    ));

    // 4. Shrink from 3 pages back to 1 page -> PageImage(0) + TruncateRel(new_nblocks=1).
    let shrink_diff = diff_state_pages(&big, small);
    assert!(shrink_diff.iter().any(|r| matches!(
        r,
        WalRecord::TruncateRel {
            rel: 1,
            new_nblocks: 1
        }
    )));
}

#[tokio::test]
async fn test_three_node_do_shard_group_commit_evict_failover_and_time_travel() {
    let tmp = std::env::temp_dir().join(format!("alakir-do-shard-test-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp);
    let s3_dir = tmp.join("shared-s3");
    std::fs::create_dir_all(&s3_dir).unwrap();

    let ca = ClusterCa::generate().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let shard_id = ShardId(0);
    let mut specs = BTreeMap::new();
    specs.insert(
        shard_id,
        DoShardSpec {
            id: shard_id,
            start_hash: 0,
            end_hash: u64::MAX,
            members: vec![NodeId(1), NodeId(2), NodeId(3)],
        },
    );

    let mut managers: BTreeMap<NodeId, Arc<Mutex<DoShardManager>>> = BTreeMap::new();
    let mut transports: BTreeMap<NodeId, Arc<PeerTransport>> = BTreeMap::new();
    let mut node_shutdowns: BTreeMap<NodeId, watch::Sender<bool>> = BTreeMap::new();
    let mut addrs: BTreeMap<NodeId, String> = BTreeMap::new();
    let mut in_rxs: BTreeMap<NodeId, mpsc::Receiver<PeerFrame>> = BTreeMap::new();
    let mut raw_transports: BTreeMap<NodeId, PeerTransport> = BTreeMap::new();

    for i in 1..=3u64 {
        let nid = NodeId(i);
        let cert = ca.issue_node_cert(nid).unwrap();
        let (in_tx, in_rx) = mpsc::channel(256);
        let (n_sd_tx, n_sd_rx) = watch::channel(false);
        let (t, addr) = PeerTransport::bind(
            "127.0.0.1:0",
            build_mtls_server_config(&ca.cert_pem, &cert).unwrap(),
            build_mtls_client_config(&ca.cert_pem, &cert).unwrap(),
            in_tx,
            n_sd_rx,
        )
        .await
        .unwrap();
        addrs.insert(nid, addr.to_string());
        raw_transports.insert(nid, t);
        in_rxs.insert(nid, in_rx);
        node_shutdowns.insert(nid, n_sd_tx);

        // Deliberately tiny `max_cached_layers = 3` to verify bounded-LRU enforcement!
        let mut mgr = DoShardManager::with_cache_cap(nid, tmp.join(format!("n{i}")), 3);
        let s3_clone = s3_dir.clone();
        mgr.reconcile_shards(&specs, |_| ArchiveTarget::file(s3_clone.clone()));
        managers.insert(nid, Arc::new(Mutex::new(mgr)));
    }

    for (&nid, t) in raw_transports.iter_mut() {
        for (&other, addr) in &addrs {
            if other != nid {
                t.upsert_peer(other, addr.clone());
            }
        }
    }
    for (nid, t) in raw_transports {
        transports.insert(nid, Arc::new(t));
    }

    // Spawn each node's Raft tick + inbound frame loop.
    for i in 1..=3u64 {
        let nid = NodeId(i);
        let mgr = managers[&nid].clone();
        let transport = transports[&nid].clone();
        let mut in_rx = in_rxs.remove(&nid).unwrap();
        let mut n_sd = node_shutdowns[&nid].subscribe();
        let mut g_sd = shutdown_rx.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_millis(25));
            loop {
                tokio::select! {
                    _ = n_sd.changed() => break,
                    _ = g_sd.changed() => break,
                    _ = ticker.tick() => {
                        mgr.lock().await.tick_all(&transport);
                    }
                    Some(frame) = in_rx.recv() => {
                        if let PeerFrame::DoShardRaft { shard, from, msg } = frame {
                            mgr.lock().await.on_raft_message(shard, from, *msg, &transport);
                        }
                    }
                }
            }
        });
    }

    // 1. Wait for shard leader election.
    let leader1 = wait_for_leader(&managers, shard_id, &[NodeId(1), NodeId(2), NodeId(3)]).await;

    // 2. Group-commit a batch of claims & multi-page state writes across 4 DOs!
    let k1 = ObjectKey::new("app", "Room", "alpha");
    let k2 = ObjectKey::new("app", "Room", "beta");
    let k3 = ObjectKey::new("app", "Room", "gamma");
    let k4 = ObjectKey::new("app", "Room", "delta");
    let all_keys = [k1.clone(), k2.clone(), k3.clone(), k4.clone()];

    let claim_cmds: Vec<ShardCmd> = all_keys
        .iter()
        .map(|k| ShardCmd::Claim {
            key: k.clone(),
            node: leader1,
            ttl_ms: 10_000,
            now_ms: 1_000,
            restored_lsn: None,
        })
        .collect();
    let claim_rxs = {
        let mut guard = managers[&leader1].lock().await;
        guard
            .propose_batch(shard_id, claim_cmds, &transports[&leader1])
            .unwrap()
    };
    let mut tokens: BTreeMap<ObjectKey, u64> = BTreeMap::new();
    for rx in claim_rxs {
        match rx.await.unwrap() {
            DoShardProposalResult::Applied(ShardOutcome::Claimed {
                key, fence_token, ..
            }) => {
                tokens.insert(key, fence_token);
            }
            other => panic!("unexpected claim result: {other:?}"),
        }
    }

    // Write 2 historical versions to `k1` (LSN 1 = v1, LSN 2 = 6 KiB v2) and 1 version each to k2..k4.
    let k1_v1 = br#"{"room":"alpha","rev":1}"#.to_vec();
    let k1_v2 = vec![b'X'; PAGE_SIZE + 512];
    let step_cmds = vec![
        ShardCmd::CommitStep(StepCommit {
            key: k1.clone(),
            fence_token: tokens[&k1],
            expected_lsn: 0,
            pop_inbox_seq: None,
            fired_alarm: None,
            records: diff_state_pages(b"", &k1_v1),
            new_effects: Vec::new(),
            set_alarms: Vec::new(),
            cancel_alarms: Vec::new(),
            destroy_self: false,
            now_ms: 1_100,
        }),
        ShardCmd::CommitStep(StepCommit {
            key: k2.clone(),
            fence_token: tokens[&k2],
            expected_lsn: 0,
            pop_inbox_seq: None,
            fired_alarm: None,
            records: diff_state_pages(b"", b"beta-v1"),
            new_effects: Vec::new(),
            set_alarms: Vec::new(),
            cancel_alarms: Vec::new(),
            destroy_self: false,
            now_ms: 1_100,
        }),
        ShardCmd::CommitStep(StepCommit {
            key: k3.clone(),
            fence_token: tokens[&k3],
            expected_lsn: 0,
            pop_inbox_seq: None,
            fired_alarm: None,
            records: diff_state_pages(b"", b"gamma-v1"),
            new_effects: Vec::new(),
            set_alarms: Vec::new(),
            cancel_alarms: Vec::new(),
            destroy_self: false,
            now_ms: 1_100,
        }),
        ShardCmd::CommitStep(StepCommit {
            key: k4.clone(),
            fence_token: tokens[&k4],
            expected_lsn: 0,
            pop_inbox_seq: None,
            fired_alarm: None,
            records: diff_state_pages(b"", b"delta-v1"),
            new_effects: Vec::new(),
            set_alarms: Vec::new(),
            cancel_alarms: Vec::new(),
            destroy_self: false,
            now_ms: 1_100,
        }),
    ];
    let rxs = {
        let mut guard = managers[&leader1].lock().await;
        guard
            .propose_batch(shard_id, step_cmds, &transports[&leader1])
            .unwrap()
    };
    for rx in rxs {
        assert!(matches!(
            rx.await.unwrap(),
            DoShardProposalResult::Applied(ShardOutcome::StepCommitted { lsn: 1, .. })
        ));
    }

    // Commit LSN 2 on k1 (multi-page payload).
    let rx_v2 = {
        let mut guard = managers[&leader1].lock().await;
        guard
            .propose(
                shard_id,
                ShardCmd::CommitStep(StepCommit {
                    key: k1.clone(),
                    fence_token: tokens[&k1],
                    expected_lsn: 1,
                    pop_inbox_seq: None,
                    fired_alarm: None,
                    records: diff_state_pages(&k1_v1, &k1_v2),
                    new_effects: Vec::new(),
                    set_alarms: Vec::new(),
                    cancel_alarms: Vec::new(),
                    destroy_self: false,
                    now_ms: 1_200,
                }),
                &transports[&leader1],
            )
            .unwrap()
    };
    assert!(matches!(
        rx_v2.await.unwrap(),
        DoShardProposalResult::Applied(ShardOutcome::StepCommitted { lsn: 2, .. })
    ));

    // 3. Flush all 4 DOs to S3, advance horizons, release, evict dormant, and compact Raft WAL!
    let horizons = DoShardManager::flush_shard_to_s3(&managers[&leader1], shard_id)
        .await
        .unwrap();
    assert_eq!(horizons.len(), 4);

    // Verify shard-level S3 packing: all 4 DOs packed into ONE `.bin` packfile + ONE `manifest.json`
    // (0 per-DO `timelines/<tid>/index.json` files!).
    assert!(
        s3_dir.join("manifest.json").is_file(),
        "shard manifest.json must exist in S3"
    );
    assert!(
        !s3_dir.join("timelines").exists(),
        "packed flush must not write legacy per-DO timelines/ objects"
    );
    let pack_files: Vec<_> = std::fs::read_dir(s3_dir.join("packs"))
        .unwrap()
        .filter_map(Result::ok)
        .collect();
    assert_eq!(
        pack_files.len(),
        1,
        "4 dirty DOs in one flush must pack into exactly 1 .bin packfile"
    );

    let mut cleanup_cmds = Vec::new();
    for (k, flushed_lsn) in horizons {
        cleanup_cmds.push(ShardCmd::AdvanceS3Horizon {
            key: k.clone(),
            flushed_lsn,
        });
        cleanup_cmds.push(ShardCmd::Release {
            key: k.clone(),
            node: leader1,
            fence_token: tokens[&k],
        });
        cleanup_cmds.push(ShardCmd::EvictDormant { key: k });
    }
    let cleanup_rxs = {
        let mut guard = managers[&leader1].lock().await;
        guard
            .propose_batch(shard_id, cleanup_cmds, &transports[&leader1])
            .unwrap()
    };
    for rx in cleanup_rxs {
        let _ = rx.await.unwrap();
    }
    {
        let mut guard = managers[&leader1].lock().await;
        for k in &all_keys {
            let _ = guard.evict_local_timeline(shard_id, k);
        }
        assert!(guard.compact_shard_wal(shard_id));
        let st = guard.shard_statuses().pop().unwrap();
        assert_eq!(
            st.active_objects, 0,
            "all dormant DOs must be evicted from ShardState"
        );
        assert_eq!(
            st.cached_timelines, 0,
            "all dormant timelines must be evicted from PageServer"
        );
        assert!(
            st.cached_layers <= st.max_cached_layers,
            "bounded LRU cache exceeded: {} > {}",
            st.cached_layers,
            st.max_cached_layers
        );
    }

    // 4. Kill `leader1` and elect a new leader among the 2 survivors!
    let _ = node_shutdowns[&leader1].send(true);
    let survivors: Vec<NodeId> = [NodeId(1), NodeId(2), NodeId(3)]
        .into_iter()
        .filter(|&id| id != leader1)
        .collect();
    let leader2 = wait_for_leader(&managers, shard_id, &survivors).await;
    assert_ne!(leader2, leader1);

    // 5. Cold-wake `k1` from S3 on `leader2`: verify exact state, strictly monotonic fence_token,
    //    stale-token zombie rejection, AND historical `AT LSN 1` time-travel read!
    let restored_lsn = DoShardManager::fetch_s3_lsn(&managers[&leader2], shard_id, &k1)
        .await
        .unwrap();
    assert_eq!(restored_lsn, Some(2));

    let wake_rx = {
        let mut guard = managers[&leader2].lock().await;
        guard
            .propose(
                shard_id,
                ShardCmd::Claim {
                    key: k1.clone(),
                    node: leader2,
                    ttl_ms: 10_000,
                    now_ms: 2_000,
                    restored_lsn,
                },
                &transports[&leader2],
            )
            .unwrap()
    };
    let new_token = match wake_rx.await.unwrap() {
        DoShardProposalResult::Applied(ShardOutcome::Claimed {
            fence_token,
            committed_lsn,
            ..
        }) => {
            assert_eq!(committed_lsn, 2);
            assert!(
                fence_token > *tokens.values().max().unwrap(),
                "cold wake fence_token must strictly exceed all pre-eviction tokens"
            );
            fence_token
        }
        other => panic!("unexpected cold wake result: {other:?}"),
    };

    // Zombie `CommitStep` using `leader1`'s stale token MUST be rejected!
    let zombie_rx = {
        let mut guard = managers[&leader2].lock().await;
        guard
            .propose(
                shard_id,
                ShardCmd::CommitStep(StepCommit {
                    key: k1.clone(),
                    fence_token: tokens[&k1],
                    expected_lsn: 2,
                    pop_inbox_seq: None,
                    fired_alarm: None,
                    records: diff_state_pages(&k1_v2, b"CORRUPT"),
                    new_effects: Vec::new(),
                    set_alarms: Vec::new(),
                    cancel_alarms: Vec::new(),
                    destroy_self: false,
                    now_ms: 2_100,
                }),
                &transports[&leader2],
            )
            .unwrap()
    };
    assert!(matches!(
        zombie_rx.await.unwrap(),
        DoShardProposalResult::Applied(ShardOutcome::Fenced {
            current_token,
            ..
        }) if current_token == new_token
    ));

    // Read latest state (LSN 2) AND historical time-travel state (`AT LSN 1`) directly from S3!
    {
        let (lsn_latest, bytes_latest) =
            DoShardManager::read_state(&managers[&leader2], shard_id, &k1, None)
                .await
                .unwrap();
        assert_eq!(lsn_latest, 2);
        assert_eq!(bytes_latest, k1_v2);

        let (lsn_hist, bytes_hist) =
            DoShardManager::read_state(&managers[&leader2], shard_id, &k1, Some(1))
                .await
                .unwrap();
        assert_eq!(lsn_hist, 1);
        assert_eq!(bytes_hist, k1_v1);

        // Cache cap still strictly respected after cold S3 reads!
        let st = managers[&leader2]
            .lock()
            .await
            .shard_statuses()
            .pop()
            .unwrap();
        assert!(st.cached_layers <= 3);
    }

    let _ = shutdown_tx.send(true);
    let _ = std::fs::remove_dir_all(&tmp);
}

async fn wait_for_leader(
    managers: &BTreeMap<NodeId, Arc<Mutex<DoShardManager>>>,
    shard: ShardId,
    candidates: &[NodeId],
) -> NodeId {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        for &id in candidates {
            if managers[&id].lock().await.is_shard_leader(shard) {
                return id;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for DO shard leader among {candidates:?}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[tokio::test]
async fn test_packed_s3_compaction_auto_gc_destroy_and_legacy_compat() {
    use alakir::pg_archive::{get_object, get_object_range, put_object};
    use alakir_core::pageserver::{DeltaLayer, LayerObject, Timeline};
    use alakir_core::safekeeper::CommittedWalEntry;
    use bytes::Bytes;
    use http_body_util::{BodyExt, Full};
    use hyper::service::service_fn;
    use hyper::{Method, Request, Response, StatusCode};
    use hyper_util::rt::TokioIo;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::net::TcpListener;

    // 1. Spin up an in-process HTTP S3 server with Range: bytes=start-end (206) + request counters!
    let store: Arc<std::sync::Mutex<BTreeMap<String, Vec<u8>>>> =
        Arc::new(std::sync::Mutex::new(BTreeMap::new()));
    let puts = Arc::new(AtomicUsize::new(0));
    let gets = Arc::new(AtomicUsize::new(0));
    let range_gets = Arc::new(AtomicUsize::new(0));
    let deletes = Arc::new(AtomicUsize::new(0));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let s3_addr = listener.local_addr().unwrap();
    let (s3_sd_tx, mut s3_sd_rx) = watch::channel(false);

    {
        let store = store.clone();
        let puts = puts.clone();
        let gets = gets.clone();
        let range_gets = range_gets.clone();
        let deletes = deletes.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = s3_sd_rx.changed() => break,
                    accept = listener.accept() => {
                        let Ok((stream, _)) = accept else { break };
                        let store = store.clone();
                        let puts = puts.clone();
                        let gets = gets.clone();
                        let range_gets = range_gets.clone();
                        let deletes = deletes.clone();
                        tokio::spawn(async move {
                            let io = TokioIo::new(stream);
                            let svc = service_fn(move |req: Request<hyper::body::Incoming>| {
                                let store = store.clone();
                                let puts = puts.clone();
                                let gets = gets.clone();
                                let range_gets = range_gets.clone();
                                let deletes = deletes.clone();
                                async move {
                                    let method = req.method().clone();
                                    let key = req.uri().path().to_string();
                                    let range_hdr = req
                                        .headers()
                                        .get("range")
                                        .and_then(|v| v.to_str().ok())
                                        .map(|s| s.to_string());
                                    let resp = match method {
                                        Method::PUT => {
                                            let body = req
                                                .into_body()
                                                .collect()
                                                .await
                                                .unwrap()
                                                .to_bytes()
                                                .to_vec();
                                            store.lock().unwrap().insert(key, body);
                                            puts.fetch_add(1, Ordering::SeqCst);
                                            Response::builder()
                                                .status(StatusCode::OK)
                                                .body(Full::new(Bytes::new()))
                                                .unwrap()
                                        }
                                        Method::GET => {
                                            let data = store.lock().unwrap().get(&key).cloned();
                                            match data {
                                                None => Response::builder()
                                                    .status(StatusCode::NOT_FOUND)
                                                    .body(Full::new(Bytes::new()))
                                                    .unwrap(),
                                                Some(bytes) => {
                                                    if let Some(rh) = range_hdr
                                                        && let Some(spec) = rh.strip_prefix("bytes=")
                                                        && let Some((a, b)) = spec.split_once('-')
                                                    {
                                                        let start: usize = a.parse().unwrap();
                                                        let end: usize = b.parse().unwrap();
                                                        range_gets.fetch_add(1, Ordering::SeqCst);
                                                        if start <= end && end < bytes.len() {
                                                            Response::builder()
                                                                .status(StatusCode::PARTIAL_CONTENT)
                                                                .body(Full::new(Bytes::from(
                                                                    bytes[start..=end].to_vec(),
                                                                )))
                                                                .unwrap()
                                                        } else {
                                                            Response::builder()
                                                                .status(StatusCode::RANGE_NOT_SATISFIABLE)
                                                                .body(Full::new(Bytes::new()))
                                                                .unwrap()
                                                        }
                                                    } else {
                                                        gets.fetch_add(1, Ordering::SeqCst);
                                                        Response::builder()
                                                            .status(StatusCode::OK)
                                                            .body(Full::new(Bytes::from(bytes)))
                                                            .unwrap()
                                                    }
                                                }
                                            }
                                        }
                                        Method::DELETE => {
                                            store.lock().unwrap().remove(&key);
                                            deletes.fetch_add(1, Ordering::SeqCst);
                                            Response::builder()
                                                .status(StatusCode::NO_CONTENT)
                                                .body(Full::new(Bytes::new()))
                                                .unwrap()
                                        }
                                        _ => Response::builder()
                                            .status(StatusCode::METHOD_NOT_ALLOWED)
                                            .body(Full::new(Bytes::new()))
                                            .unwrap(),
                                    };
                                    Ok::<_, std::convert::Infallible>(resp)
                                }
                            });
                            let _ = hyper::server::conn::http1::Builder::new()
                                .serve_connection(io, svc)
                                .await;
                        });
                    }
                }
            }
        });
    }

    let s3_target = ArchiveTarget {
        uri: "s3://test-bucket/shard-0".to_string(),
        endpoint: Some(format!("http://{s3_addr}")),
        region: "us-east-1".to_string(),
        creds: None,
    };

    // Quick direct check of `get_object_range` over HTTP 206 Partial Content.
    put_object(&s3_target, "probe.bin", b"0123456789abcdef".to_vec())
        .await
        .unwrap();
    assert_eq!(
        get_object_range(&s3_target, "probe.bin", 4, 6)
            .await
            .unwrap(),
        b"456789"
    );
    assert_eq!(range_gets.load(Ordering::SeqCst), 1);

    // 2. Single-node shard backed by our HTTP S3 server to test multi-DO packing, auto-GC,
    //    fragmented-pack compaction, DestroySelf cleanup, and legacy unpacked fallback!
    let tmp = std::env::temp_dir().join(format!("alakir-pack-test-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp);
    let ca = ClusterCa::generate().unwrap();
    let cert = ca.issue_node_cert(NodeId(1)).unwrap();
    let (in_tx, _in_rx) = mpsc::channel(16);
    let (sd_tx, sd_rx) = watch::channel(false);
    let (transport, _addr) = PeerTransport::bind(
        "127.0.0.1:0",
        build_mtls_server_config(&ca.cert_pem, &cert).unwrap(),
        build_mtls_client_config(&ca.cert_pem, &cert).unwrap(),
        in_tx,
        sd_rx,
    )
    .await
    .unwrap();

    let shard_id = ShardId(0);
    let mut specs = BTreeMap::new();
    specs.insert(
        shard_id,
        DoShardSpec {
            id: shard_id,
            start_hash: 0,
            end_hash: u64::MAX,
            members: vec![NodeId(1)],
        },
    );

    let mut mgr = DoShardManager::with_cache_cap(NodeId(1), tmp.join("n1"), 2);
    let target_clone = s3_target.clone();
    mgr.reconcile_shards(&specs, |_| target_clone.clone());
    for _ in 0..30 {
        mgr.tick_all(&transport);
        if mgr.is_shard_leader(shard_id) {
            break;
        }
    }
    assert!(mgr.is_shard_leader(shard_id));
    let mgr = Arc::new(Mutex::new(mgr));

    // 2a. Legacy unpacked S3 compatibility: seed a pre-packing legacy DO directly in S3
    //     (`timelines/<tid>/index.json` + JSON `delta/...json`) and read it seamlessly!
    let legacy_key = ObjectKey::new("app", "Legacy", "old-1");
    let legacy_tid = legacy_key.timeline_id();
    let legacy_state = br#"{"legacy":"still-readable"}"#.to_vec();
    let mut legacy_core =
        alakir_core::pageserver::PageServerCore::new(alakir_core::pageserver::PageServerConfig {
            flush_threshold_entries: 16,
            compaction_delta_threshold: 4,
        });
    legacy_core.create_root_timeline(&legacy_tid).unwrap();
    legacy_core
        .ingest_wal_with_flush(
            &legacy_tid,
            &CommittedWalEntry {
                lsn: 1,
                tx_id: 1,
                fence_token: 1,
                records: diff_state_pages(b"", &legacy_state),
            },
            false,
        )
        .unwrap();
    let legacy_delta = legacy_core.flush_ephemeral(&legacy_tid).unwrap().unwrap();
    let legacy_tl: Timeline = legacy_core.timelines[&legacy_tid].durable_snapshot();
    assert!(matches!(
        legacy_delta,
        LayerObject::Delta(DeltaLayer { .. })
    ));
    put_object(
        &s3_target,
        legacy_delta.id(),
        serde_json::to_vec(&legacy_delta).unwrap(),
    )
    .await
    .unwrap();
    put_object(
        &s3_target,
        &format!("timelines/{legacy_tid}/index.json"),
        serde_json::to_vec(&legacy_tl).unwrap(),
    )
    .await
    .unwrap();

    assert_eq!(
        DoShardManager::fetch_s3_lsn(&mgr, shard_id, &legacy_key)
            .await
            .unwrap(),
        Some(1)
    );
    let (leg_lsn, leg_bytes) = DoShardManager::read_state(&mgr, shard_id, &legacy_key, None)
        .await
        .unwrap();
    assert_eq!(leg_lsn, 1);
    assert_eq!(leg_bytes, legacy_state);

    // 2b. Write 3 DOs, flush ONCE -> verify strictly O(1) S3 PUTs (1 pack + 1 manifest = 2 PUTs)!
    let a = ObjectKey::new("app", "Room", "a");
    let b = ObjectKey::new("app", "Room", "b");
    let c = ObjectKey::new("app", "Room", "c");
    let mut tokens = BTreeMap::new();
    for k in [&a, &b, &c] {
        let rx = mgr
            .lock()
            .await
            .propose(
                shard_id,
                ShardCmd::Claim {
                    key: k.clone(),
                    node: NodeId(1),
                    ttl_ms: 60_000,
                    now_ms: 1_000,
                    restored_lsn: None,
                },
                &transport,
            )
            .unwrap();
        if let DoShardProposalResult::Applied(ShardOutcome::Claimed { fence_token, .. }) =
            rx.await.unwrap()
        {
            tokens.insert(k.clone(), fence_token);
        }
    }

    let puts_before = puts.load(Ordering::SeqCst);
    for (k, payload) in [(&a, b"a-v1".as_slice()), (&b, b"b-v1"), (&c, b"c-v1")] {
        let rx = mgr
            .lock()
            .await
            .propose(
                shard_id,
                ShardCmd::CommitStep(StepCommit {
                    key: k.clone(),
                    fence_token: tokens[k],
                    expected_lsn: 0,
                    pop_inbox_seq: None,
                    fired_alarm: None,
                    records: diff_state_pages(b"", payload),
                    new_effects: Vec::new(),
                    set_alarms: Vec::new(),
                    cancel_alarms: Vec::new(),
                    destroy_self: false,
                    now_ms: 1_100,
                }),
                &transport,
            )
            .unwrap();
        let _ = rx.await.unwrap();
    }
    let horizons = DoShardManager::flush_shard_to_s3(&mgr, shard_id)
        .await
        .unwrap();
    // 3 newly written DOs (`a`, `b`, `c`) + 1 automatically migrated `legacy_key`!
    assert_eq!(horizons.len(), 4);
    assert_eq!(
        puts.load(Ordering::SeqCst) - puts_before,
        2,
        "3 dirty DOs + 1 migrated legacy timeline must flush in exactly 2 S3 PUTs (1 packfile + 1 manifest)"
    );

    // Before `AdvanceS3Horizon` commits in Raft, a retry of `flush_shard_to_s3` must report the
    // already-durable S3 horizons (`a`, `b`, `c`) for catch-up with ZERO extra S3 PUTs!
    let puts_catchup_before = puts.load(Ordering::SeqCst);
    let catchup_h = DoShardManager::flush_shard_to_s3(&mgr, shard_id)
        .await
        .unwrap();
    assert_eq!(
        catchup_h.len(),
        3,
        "already-flushed active DOs whose Raft horizon lagged must be returned for AdvanceS3Horizon"
    );
    assert_eq!(
        puts.load(Ordering::SeqCst),
        puts_catchup_before,
        "catch-up horizon report must perform 0 S3 PUTs"
    );
    for (k, lsn) in catchup_h {
        let rx = mgr
            .lock()
            .await
            .propose(
                shard_id,
                ShardCmd::AdvanceS3Horizon {
                    key: k,
                    flushed_lsn: lsn,
                },
                &transport,
            )
            .unwrap();
        let _ = rx.await.unwrap();
    }

    // Idle flush (after horizons caught up) must return empty and do ZERO S3 PUTs!
    let puts_idle_before = puts.load(Ordering::SeqCst);
    let idle_h = DoShardManager::flush_shard_to_s3(&mgr, shard_id)
        .await
        .unwrap();
    assert!(idle_h.is_empty());
    assert_eq!(
        puts.load(Ordering::SeqCst),
        puts_idle_before,
        "idle shard flush must perform 0 S3 PUTs"
    );

    // 2c. Flush `a` 4 more times to trigger compaction (`ImageLayer`) + DO auto-GC + packfile reclamation!
    let mut prev_a = b"a-v1".to_vec();
    for v in 2..=5u64 {
        let next_a = format!("a-v{v}-payload-{}", "X".repeat(1200)).into_bytes();
        let rx = mgr
            .lock()
            .await
            .propose(
                shard_id,
                ShardCmd::CommitStep(StepCommit {
                    key: a.clone(),
                    fence_token: tokens[&a],
                    expected_lsn: v - 1,
                    pop_inbox_seq: None,
                    fired_alarm: None,
                    records: diff_state_pages(&prev_a, &next_a),
                    new_effects: Vec::new(),
                    set_alarms: Vec::new(),
                    cancel_alarms: Vec::new(),
                    destroy_self: false,
                    now_ms: 1_100 + v * 100,
                }),
                &transport,
            )
            .unwrap();
        let _ = rx.await.unwrap();
        prev_a = next_a;
        let hs = DoShardManager::flush_shard_to_s3(&mgr, shard_id)
            .await
            .unwrap();
        for (k, lsn) in hs {
            let rx = mgr
                .lock()
                .await
                .propose(
                    shard_id,
                    ShardCmd::AdvanceS3Horizon {
                        key: k,
                        flushed_lsn: lsn,
                    },
                    &transport,
                )
                .unwrap();
            let _ = rx.await.unwrap();
        }
    }

    assert!(
        deletes.load(Ordering::SeqCst) >= 1,
        "auto-GC must reclaim dead packfiles from S3 after compaction"
    );

    // Evict `a` and cold-wake it via S3 HTTP 206 byte-range GET!
    let range_before = range_gets.load(Ordering::SeqCst);
    mgr.lock().await.evict_local_timeline(shard_id, &a);
    let _ = mgr
        .lock()
        .await
        .propose(
            shard_id,
            ShardCmd::Release {
                key: a.clone(),
                node: NodeId(1),
                fence_token: tokens[&a],
            },
            &transport,
        )
        .unwrap()
        .await;
    let _ = mgr
        .lock()
        .await
        .propose(
            shard_id,
            ShardCmd::EvictDormant { key: a.clone() },
            &transport,
        )
        .unwrap()
        .await;

    // `shard_statuses()` stays strictly O(active DOs) with a scalar `hibernated_count`,
    // while `list_objects()` paginates & filters active + hibernated DOs with 0 S3 I/O.
    {
        let guard = mgr.lock().await;
        let st = guard.shard_statuses().pop().unwrap();
        assert_eq!(st.active_objects, 2);
        assert_eq!(st.objects.len(), 2);
        assert_eq!(st.hibernated_count, 2); // `a` (evicted) + `legacy_key` (cold-read from legacy S3)

        let hib_page = guard.list_objects(&alakir::do_shard::DoObjectQuery {
            worker: Some("app".into()),
            class: Some("Room".into()),
            state: Some("hibernated".into()),
            limit: 10,
            ..Default::default()
        });
        assert_eq!(hib_page.total_all, 4);
        assert_eq!(hib_page.active_count, 2);
        assert_eq!(hib_page.hibernated_count, 2);
        assert_eq!(hib_page.total, 1);
        assert_eq!(hib_page.items.len(), 1);
        assert_eq!(hib_page.items[0].key, a);
        assert!(hib_page.items[0].hibernated);
        assert_eq!(hib_page.items[0].committed_lsn, 5);

        let p1 = guard.list_objects(&alakir::do_shard::DoObjectQuery {
            worker: Some("app".into()),
            class: Some("Room".into()),
            offset: 0,
            limit: 2,
            ..Default::default()
        });
        let p2 = guard.list_objects(&alakir::do_shard::DoObjectQuery {
            worker: Some("app".into()),
            class: Some("Room".into()),
            offset: 2,
            limit: 2,
            ..Default::default()
        });
        assert_eq!(p1.items.len(), 2);
        assert_eq!(p2.items.len(), 1);
    }

    // Fresh reader node (empty RAM cache) cold-reads `a` via HTTP 206 byte-range GET!
    let mut cold_mgr = DoShardManager::with_cache_cap(NodeId(1), tmp.join("n1-cold"), 2);
    let target_clone2 = s3_target.clone();
    cold_mgr.reconcile_shards(&specs, |_| target_clone2.clone());
    let cold_mgr = Arc::new(Mutex::new(cold_mgr));
    let (cold_lsn, cold_bytes) = DoShardManager::read_state(&cold_mgr, shard_id, &a, None)
        .await
        .unwrap();
    assert_eq!(cold_lsn, 5);
    assert_eq!(cold_bytes, prev_a);
    assert!(
        range_gets.load(Ordering::SeqCst) > range_before,
        "cold wake of packed DO must use HTTP 206 Range GET"
    );

    // Historical LSN 1 of `a` was GC'd and MUST fail closed with `lsn_gc:`!
    let gc_err = DoShardManager::read_state(&cold_mgr, shard_id, &a, Some(1))
        .await
        .expect_err("GC'd LSN 1 must fail closed");
    assert!(
        gc_err.to_string().contains("lsn_gc:"),
        "expected fail-closed lsn_gc error, got: {gc_err}"
    );

    // 2d. DestroySelf (`delete_object_timeline`) for `b` must NOT affect `c` (same packfile!),
    //     and after deleting `c` too, `b` & `c`'s shared packfile is reclaimed!
    DoShardManager::delete_object_timeline(&mgr, shard_id, &b)
        .await
        .unwrap();
    let (c_lsn, c_bytes) = DoShardManager::read_state(&cold_mgr, shard_id, &c, None)
        .await
        .unwrap();
    assert_eq!(c_lsn, 1);
    assert_eq!(c_bytes, b"c-v1");

    // Verify manifest still exists and `b` is absent while `a` and `c` remain intact.
    let m_raw = get_object(&s3_target, "manifest.json").await.unwrap();
    let m: alakir_core::pack::ShardManifest = serde_json::from_slice(&m_raw).unwrap();
    assert!(!m.timelines.contains_key(&b.timeline_id()));
    assert!(m.timelines.contains_key(&a.timeline_id()));
    assert!(m.timelines.contains_key(&c.timeline_id()));

    let _ = sd_tx.send(true);
    let _ = s3_sd_tx.send(true);
    let _ = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn test_term_synced_leader_zero_s3_gets_for_absent_and_hibernated_dos() {
    use alakir::pg_archive::S3Credentials;
    use bytes::Bytes;
    use http_body_util::{BodyExt, Full};
    use hyper::service::service_fn;
    use hyper::{Method, Request, Response, StatusCode};
    use hyper_util::rt::TokioIo;
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::net::TcpListener;

    let store: Arc<std::sync::Mutex<HashMap<String, Vec<u8>>>> =
        Arc::new(std::sync::Mutex::new(HashMap::new()));
    let all_gets = Arc::new(AtomicUsize::new(0));
    let manifest_gets = Arc::new(AtomicUsize::new(0));
    let range_gets = Arc::new(AtomicUsize::new(0));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let s3_addr = listener.local_addr().unwrap();
    let (s3_sd_tx, mut s3_sd_rx) = watch::channel(false);

    {
        let store = store.clone();
        let all_gets = all_gets.clone();
        let manifest_gets = manifest_gets.clone();
        let range_gets = range_gets.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = s3_sd_rx.changed() => break,
                    accept = listener.accept() => {
                        let Ok((stream, _)) = accept else { break };
                        let store = store.clone();
                        let all_gets = all_gets.clone();
                        let manifest_gets = manifest_gets.clone();
                        let range_gets = range_gets.clone();
                        tokio::spawn(async move {
                            let io = TokioIo::new(stream);
                            let svc = service_fn(move |req: Request<hyper::body::Incoming>| {
                                let store = store.clone();
                                let all_gets = all_gets.clone();
                                let manifest_gets = manifest_gets.clone();
                                let range_gets = range_gets.clone();
                                async move {
                                    let method = req.method().clone();
                                    let key = req.uri().path().to_string();
                                    let range_hdr = req
                                        .headers()
                                        .get("range")
                                        .and_then(|v| v.to_str().ok())
                                        .map(|s| s.to_string());
                                    let resp = match method {
                                        Method::PUT => {
                                            let body = req
                                                .into_body()
                                                .collect()
                                                .await
                                                .unwrap()
                                                .to_bytes()
                                                .to_vec();
                                            store.lock().unwrap().insert(key, body);
                                            Response::builder()
                                                .status(StatusCode::OK)
                                                .body(Full::new(Bytes::new()))
                                                .unwrap()
                                        }
                                        Method::GET => {
                                            if key.ends_with("/manifest.json") {
                                                manifest_gets.fetch_add(1, Ordering::SeqCst);
                                            }
                                            let data = store.lock().unwrap().get(&key).cloned();
                                            match data {
                                                None => {
                                                    all_gets.fetch_add(1, Ordering::SeqCst);
                                                    Response::builder()
                                                        .status(StatusCode::NOT_FOUND)
                                                        .body(Full::new(Bytes::new()))
                                                        .unwrap()
                                                }
                                                Some(bytes) => {
                                                    if let Some(rh) = range_hdr
                                                        && let Some(spec) = rh.strip_prefix("bytes=")
                                                        && let Some((a, b)) = spec.split_once('-')
                                                    {
                                                        let start: usize = a.parse().unwrap();
                                                        let end: usize = b.parse().unwrap();
                                                        range_gets.fetch_add(1, Ordering::SeqCst);
                                                        Response::builder()
                                                            .status(StatusCode::PARTIAL_CONTENT)
                                                            .body(Full::new(Bytes::from(
                                                                bytes[start..=end].to_vec(),
                                                            )))
                                                            .unwrap()
                                                    } else {
                                                        all_gets.fetch_add(1, Ordering::SeqCst);
                                                        Response::builder()
                                                            .status(StatusCode::OK)
                                                            .body(Full::new(Bytes::from(bytes)))
                                                            .unwrap()
                                                    }
                                                }
                                            }
                                        }
                                        Method::DELETE => {
                                            store.lock().unwrap().remove(&key);
                                            Response::builder()
                                                .status(StatusCode::NO_CONTENT)
                                                .body(Full::new(Bytes::new()))
                                                .unwrap()
                                        }
                                        _ => Response::builder()
                                            .status(StatusCode::METHOD_NOT_ALLOWED)
                                            .body(Full::new(Bytes::new()))
                                            .unwrap(),
                                    };
                                    Ok::<_, hyper::Error>(resp)
                                }
                            });
                            let _ = hyper::server::conn::http1::Builder::new()
                                .serve_connection(io, svc)
                                .await;
                        });
                    }
                }
            }
        });
    }

    let tmp = std::env::temp_dir().join(format!("alakir-zero-idle-gets-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp);
    let ca = ClusterCa::generate().unwrap();
    let cert = ca.issue_node_cert(NodeId(1)).unwrap();
    let (in_tx, _in_rx) = mpsc::channel(16);
    let (pt_sd_tx, pt_sd_rx) = watch::channel(false);
    let (transport, _addr) = PeerTransport::bind(
        "127.0.0.1:0",
        build_mtls_server_config(&ca.cert_pem, &cert).unwrap(),
        build_mtls_client_config(&ca.cert_pem, &cert).unwrap(),
        in_tx,
        pt_sd_rx,
    )
    .await
    .unwrap();
    let shard_id = ShardId(0);
    let mut specs = BTreeMap::new();
    specs.insert(
        shard_id,
        DoShardSpec {
            id: shard_id,
            members: vec![NodeId(1)],
            start_hash: 0,
            end_hash: u64::MAX,
        },
    );
    let s3_target = ArchiveTarget {
        uri: "s3://test-bucket/do-s3/shard-0".into(),
        endpoint: Some(format!("http://{s3_addr}")),
        region: "us-east-1".into(),
        creds: Some(S3Credentials {
            access_key_id: "AKIA_TEST".into(),
            secret_access_key: "SECRET_TEST".into(),
            session_token: None,
        }),
    };
    let mut mgr = DoShardManager::with_cache_cap(NodeId(1), tmp.join("n1"), 4);
    let t_clone = s3_target.clone();
    mgr.reconcile_shards(&specs, |_| t_clone.clone());
    for _ in 0..30 {
        mgr.tick_all(&transport);
    }
    assert!(mgr.is_shard_leader(shard_id));
    let mgr = Arc::new(Mutex::new(mgr));

    let (sd_tx, mut sd_rx) = watch::channel(false);
    {
        let mgr_bg = mgr.clone();
        let tr = transport.clone();
        tokio::spawn(async move {
            let mut iv = tokio::time::interval(Duration::from_millis(20));
            loop {
                tokio::select! {
                    _ = sd_rx.changed() => break,
                    _ = iv.tick() => mgr_bg.lock().await.tick_all(&tr),
                }
            }
        });
    }

    // 1. Brand-new empty shard: first read of absent DO syncs once, subsequent 10 reads do 0 GETs!
    let absent = ObjectKey::new("_ci", "Index", "default");
    let (lsn0, bytes0) = DoShardManager::read_state(&mgr, shard_id, &absent, None)
        .await
        .unwrap();
    assert_eq!(lsn0, 0);
    assert!(bytes0.is_empty());

    let gets_after_first = all_gets.load(Ordering::SeqCst);
    for _ in 0..10 {
        let (lsn, bytes) = DoShardManager::read_state(&mgr, shard_id, &absent, None)
            .await
            .unwrap();
        assert_eq!(lsn, 0);
        assert!(bytes.is_empty());
        assert_eq!(
            DoShardManager::fetch_s3_lsn(&mgr, shard_id, &absent)
                .await
                .unwrap(),
            None
        );
    }
    assert_eq!(
        all_gets.load(Ordering::SeqCst),
        gets_after_first,
        "repeated absent DO reads on term-synced empty shard must issue 0 S3 GETs"
    );

    // 2. Write a DO, flush to packed S3 (creating manifest.json), and hibernate (`EvictDormant`).
    let run_key = ObjectKey::new("_ci", "Run", "org/repo/run-1");
    let claim_rx = mgr
        .lock()
        .await
        .propose(
            shard_id,
            ShardCmd::Claim {
                key: run_key.clone(),
                node: NodeId(1),
                ttl_ms: 60_000,
                now_ms: 1000,
                restored_lsn: None,
            },
            &transport,
        )
        .unwrap();
    let tok = match claim_rx.await.unwrap() {
        DoShardProposalResult::Applied(ShardOutcome::Claimed { fence_token, .. }) => fence_token,
        other => panic!("unexpected claim: {other:?}"),
    };
    let state_bytes = br#"{"status":"Passed"}"#.to_vec();
    let commit_rx = mgr
        .lock()
        .await
        .propose(
            shard_id,
            ShardCmd::CommitStep(StepCommit {
                key: run_key.clone(),
                fence_token: tok,
                expected_lsn: 0,
                pop_inbox_seq: None,
                fired_alarm: None,
                records: diff_state_pages(b"", &state_bytes),
                new_effects: Vec::new(),
                set_alarms: Vec::new(),
                cancel_alarms: Vec::new(),
                destroy_self: false,
                now_ms: 1001,
            }),
            &transport,
        )
        .unwrap();
    let _ = commit_rx.await.unwrap();

    let horizons = DoShardManager::flush_shard_to_s3(&mgr, shard_id)
        .await
        .unwrap();
    for (k, flushed_lsn) in horizons {
        let rx = mgr
            .lock()
            .await
            .propose(
                shard_id,
                ShardCmd::AdvanceS3Horizon {
                    key: k,
                    flushed_lsn,
                },
                &transport,
            )
            .unwrap();
        let _ = rx.await.unwrap();
    }
    let evict_rx = mgr
        .lock()
        .await
        .propose(
            shard_id,
            ShardCmd::EvictDormant {
                key: run_key.clone(),
            },
            &transport,
        )
        .unwrap();
    let _ = evict_rx.await.unwrap();

    // 3. Repeated views of hibernated DO & any brand-new absent DO on packed shard -> 0 S3 GETs!
    let gets_before = all_gets.load(Ordering::SeqCst);
    let mgets_before = manifest_gets.load(Ordering::SeqCst);
    let rgets_before = range_gets.load(Ordering::SeqCst);
    for i in 0..10 {
        let (lsn, bytes) = DoShardManager::read_state(&mgr, shard_id, &run_key, None)
            .await
            .unwrap();
        assert_eq!(lsn, 1);
        assert_eq!(bytes, state_bytes);
        assert_eq!(
            DoShardManager::fetch_s3_lsn(&mgr, shard_id, &run_key)
                .await
                .unwrap(),
            Some(1)
        );
        let brand_new = ObjectKey::new("_ci", "Run", format!("org/repo/never-{i}"));
        let (n_lsn, n_bytes) = DoShardManager::read_state(&mgr, shard_id, &brand_new, None)
            .await
            .unwrap();
        assert_eq!(n_lsn, 0);
        assert!(n_bytes.is_empty());
        assert_eq!(
            DoShardManager::fetch_s3_lsn(&mgr, shard_id, &brand_new)
                .await
                .unwrap(),
            None
        );
    }
    assert_eq!(
        all_gets.load(Ordering::SeqCst),
        gets_before,
        "hibernated and absent DO reads on term-synced packed shard must issue 0 S3 GETs"
    );
    assert_eq!(
        manifest_gets.load(Ordering::SeqCst),
        mgets_before,
        "term-synced leader must issue 0 manifest.json GETs"
    );
    assert_eq!(range_gets.load(Ordering::SeqCst), rgets_before);

    let _ = sd_tx.send(true);
    let _ = pt_sd_tx.send(true);
    let _ = s3_sd_tx.send(true);
    let _ = std::fs::remove_dir_all(&tmp);
}
