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
