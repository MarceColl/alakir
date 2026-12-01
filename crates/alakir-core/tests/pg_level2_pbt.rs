//! Chaos property-based tests for Managed Postgres Level 2 (Mini-Neon):
//! 1. Multi-Raft Safekeeper: zombie compute fencing, RPO=0 under crashes/partitions, log compaction.
//! 2. LSM PageServer: `GetPage@LSN` bit-for-bit equivalence vs oracle across multi-level O(1) CoW
//!    branching, historical PITR reads, delta flushes, image compaction, and branch-safe GC.
//! 3. End-to-end separated compute + Safekeeper + S3 PageServer under full compute disk wipes.

use std::collections::{BTreeMap, BTreeSet};

use alakir_core::pageserver::{LayerObject, PageServerConfig, PageServerCore, PageServerError};
use alakir_core::raft::{
    HardState, LogEntry, MembershipConfig, PersistEffect, RaftConfig, RaftEffect, RaftEvent,
    RaftMsg, Snapshot,
};
use alakir_core::safekeeper::{
    CommittedWalEntry, Lsn, PAGE_SIZE, PageId, SafekeeperCmd, SafekeeperGroup, SafekeeperPersisted,
    WalEntry, WalHorizon, WalRecord,
};
use alakir_core::types::NodeId;

struct Rng(u64);
impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_add(0x9E37_79B9_7F4A_7C15))
    }
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn gen_range(&mut self, upper: usize) -> usize {
        if upper == 0 {
            0
        } else {
            (self.next_u64() as usize) % upper
        }
    }
    fn chance(&mut self, pct: usize) -> bool {
        self.gen_range(100) < pct
    }
}

#[derive(Clone, Default)]
struct PersistedDisk {
    hard_state: HardState,
    snapshot: Option<Snapshot<WalHorizon>>,
    entries: Vec<LogEntry<SafekeeperCmd>>,
}

impl PersistedDisk {
    fn apply(&mut self, eff: &PersistEffect<SafekeeperCmd, WalHorizon>) {
        match eff {
            PersistEffect::HardState(hs) => self.hard_state = hs.clone(),
            PersistEffect::TruncateEntriesFrom(idx) => {
                self.entries.retain(|e| e.index < *idx);
            }
            PersistEffect::Entries(es) => {
                for e in es {
                    self.entries.retain(|old| old.index != e.index);
                    self.entries.push(e.clone());
                }
                self.entries.sort_by_key(|e| e.index);
            }
            PersistEffect::Snapshot(s) => {
                self.entries.retain(|e| e.index > s.last_included_index);
                self.snapshot = Some(s.clone());
            }
        }
    }
}

fn apply_wal_to_oracle(state: &mut BTreeMap<PageId, Vec<u8>>, entry: &CommittedWalEntry) {
    for rec in &entry.records {
        match rec {
            WalRecord::PageImage { page_id, data } => {
                let mut page = vec![0u8; PAGE_SIZE];
                let n = data.len().min(PAGE_SIZE);
                page[..n].copy_from_slice(&data[..n]);
                state.insert(*page_id, page);
            }
            WalRecord::PageDelta {
                page_id,
                offset,
                patch,
            } => {
                let page = state
                    .entry(*page_id)
                    .or_insert_with(|| vec![0u8; PAGE_SIZE]);
                let start = *offset as usize;
                if start < PAGE_SIZE {
                    let end = (start + patch.len()).min(PAGE_SIZE);
                    page[start..end].copy_from_slice(&patch[..end - start]);
                }
            }
            WalRecord::TruncateRel { rel, new_nblocks } => {
                state.retain(|pid, _| !(pid.rel == *rel && pid.blkno >= *new_nblocks));
            }
            WalRecord::EpochMarker { .. } => {}
        }
    }
    // Normalize: remove all-zero pages so oracle matches PageServer's zero-page semantics.
    state.retain(|_, p| p.iter().any(|&b| b != 0));
}

#[test]
fn pbt_pageserver_lsm_branching_compaction_and_gc() {
    for seed in 1..=100u64 {
        let mut rng = Rng::new(seed);
        let cfg = PageServerConfig {
            flush_threshold_entries: 3 + rng.gen_range(5),
            compaction_delta_threshold: 2 + rng.gen_range(3),
        };
        let mut ps = PageServerCore::new(cfg);
        ps.create_root_timeline("main").unwrap();

        // Simulated S3 object store (layer_id -> LayerObject).
        let mut s3: BTreeMap<String, LayerObject> = BTreeMap::new();

        // Oracle: exact materialized page state at every (timeline_id, lsn).
        let mut oracle: BTreeMap<String, BTreeMap<Lsn, BTreeMap<PageId, Vec<u8>>>> =
            BTreeMap::new();
        oracle
            .entry("main".into())
            .or_default()
            .insert(0, BTreeMap::new());
        let mut live_timelines: Vec<String> = vec!["main".into()];
        let mut next_branch_num = 1u64;
        let mut next_tx_id = 1u64;
        // Track minimum readable LSN per timeline (starts at fork_lsn, advances only when GC runs).
        let mut min_readable_lsn: BTreeMap<String, Lsn> = BTreeMap::new();
        min_readable_lsn.insert("main".into(), 0);

        let all_pages: Vec<PageId> = (1..=3)
            .flat_map(|rel| (0..4).map(move |blkno| PageId::new(rel, blkno)))
            .collect();

        for _step in 0..85 {
            let op = rng.gen_range(100);
            if op < 55 {
                // Ingest a random WAL entry on a random live timeline.
                let tl_id = live_timelines[rng.gen_range(live_timelines.len())].clone();
                let cur_lsn = ps.timelines[&tl_id].last_record_lsn;
                let new_lsn = cur_lsn + 1;
                let nrecs = 1 + rng.gen_range(3);
                let mut records = Vec::with_capacity(nrecs);
                for _ in 0..nrecs {
                    let kind = rng.gen_range(100);
                    if kind < 45 {
                        let pid = all_pages[rng.gen_range(all_pages.len())];
                        let offset = (rng.gen_range(64) * 32) as u16;
                        let len = 1 + rng.gen_range(24);
                        let fill = (rng.next_u64() & 0xff) as u8;
                        records.push(WalRecord::PageDelta {
                            page_id: pid,
                            offset,
                            patch: vec![fill; len],
                        });
                    } else if kind < 85 {
                        let pid = all_pages[rng.gen_range(all_pages.len())];
                        let mut data = vec![0u8; 64 + rng.gen_range(128)];
                        for b in &mut data {
                            *b = (rng.next_u64() & 0xff) as u8;
                        }
                        records.push(WalRecord::PageImage { page_id: pid, data });
                    } else {
                        let rel = 1 + rng.gen_range(3) as u32;
                        let new_nblocks = rng.gen_range(4) as u32;
                        records.push(WalRecord::TruncateRel { rel, new_nblocks });
                    }
                }
                let entry = CommittedWalEntry {
                    lsn: new_lsn,
                    fence_token: 1,
                    tx_id: next_tx_id,
                    records,
                };
                next_tx_id += 1;

                if let Some(layer) = ps.ingest_wal(&tl_id, &entry).unwrap() {
                    s3.insert(layer.id().to_string(), layer);
                }

                let prev_state = oracle[&tl_id][&cur_lsn].clone();
                let mut next_state = prev_state;
                apply_wal_to_oracle(&mut next_state, &entry);
                oracle.get_mut(&tl_id).unwrap().insert(new_lsn, next_state);
            } else if op < 70 && live_timelines.len() < 7 {
                // O(1) CoW branch from a random live timeline at latest OR historical readable LSN!
                let parent_id = live_timelines[rng.gen_range(live_timelines.len())].clone();
                let parent_max = ps.timelines[&parent_id].last_record_lsn;
                let parent_min = min_readable_lsn[&parent_id];
                let fork_lsn = if parent_max > parent_min && rng.chance(50) {
                    parent_min + rng.gen_range((parent_max - parent_min + 1) as usize) as u64
                } else {
                    parent_max
                };
                let child_id = format!("br_{next_branch_num}");
                next_branch_num += 1;
                let chosen = ps
                    .branch_timeline(&child_id, &parent_id, Some(fork_lsn))
                    .unwrap();
                assert_eq!(chosen, fork_lsn);
                let forked_state = oracle[&parent_id][&fork_lsn].clone();
                oracle
                    .entry(child_id.clone())
                    .or_default()
                    .insert(fork_lsn, forked_state);
                min_readable_lsn.insert(child_id.clone(), fork_lsn);
                live_timelines.push(child_id);
            } else if op < 80 {
                // Force-flush ephemeral + compact a random timeline into an ImageLayer.
                let tl_id = live_timelines[rng.gen_range(live_timelines.len())].clone();
                if let Some(delta) = ps.flush_ephemeral(&tl_id).unwrap() {
                    s3.insert(delta.id().to_string(), delta);
                }
                if let Some(img) = ps.compact_timeline(&tl_id, |id| s3.get(id)).unwrap() {
                    s3.insert(img.id().to_string(), img);
                }
            } else if op < 92 {
                // Run reachability GC with random PITR horizons and delete returned objects from S3!
                let mut horizons = BTreeMap::new();
                for tl_id in &live_timelines {
                    let tl = &ps.timelines[tl_id];
                    let lo = min_readable_lsn[tl_id];
                    let hi = tl.disk_consistent_lsn.max(lo);
                    let h = if hi > lo {
                        lo + rng.gen_range((hi - lo + 1) as usize) as u64
                    } else {
                        hi
                    };
                    horizons.insert(tl_id.clone(), h);
                    min_readable_lsn.insert(tl_id.clone(), h.max(lo));
                }
                let deleted = ps.run_gc(&horizons);
                for obj_id in deleted {
                    assert!(
                        s3.remove(&obj_id).is_some(),
                        "seed {seed}: GC returned non-existent S3 object {obj_id}"
                    );
                }
            } else if live_timelines.len() > 2 {
                // Try deleting a non-main timeline (must reject if it has children, succeed if leaf).
                let idx = 1 + rng.gen_range(live_timelines.len() - 1);
                let target = live_timelines[idx].clone();
                let has_children = ps
                    .timelines
                    .values()
                    .any(|t| t.parent.as_deref() == Some(target.as_str()));
                match ps.delete_timeline(&target) {
                    Ok(owned) => {
                        assert!(!has_children, "seed {seed}: deleted parent with children!");
                        for id in owned {
                            s3.remove(&id);
                        }
                        live_timelines.remove(idx);
                        oracle.remove(&target);
                        min_readable_lsn.remove(&target);
                    }
                    Err(PageServerError::TimelineHasChildren(_)) => {
                        assert!(has_children, "seed {seed}: leaf delete wrongly rejected");
                    }
                    Err(e) => panic!("unexpected delete_timeline error: {e}"),
                }
            }

            // Verify EVERY active timeline at BOTH latest LSN and a random readable PITR LSN!
            for tl_id in &live_timelines {
                let tl = &ps.timelines[tl_id];
                let latest = tl.last_record_lsn;
                let min_r = min_readable_lsn[tl_id];
                let check_lsns = if latest > min_r {
                    vec![
                        latest,
                        min_r + rng.gen_range((latest - min_r) as usize) as u64,
                    ]
                } else {
                    vec![latest]
                };
                for check_lsn in check_lsns {
                    let expected_map = &oracle[tl_id][&check_lsn];
                    for &pid in &all_pages {
                        let got = ps
                            .get_page_at_lsn(tl_id, pid, check_lsn, |id| s3.get(id))
                            .unwrap_or_else(|e| {
                                panic!(
                                    "seed {seed}: GetPage@LSN failed on {tl_id}@{check_lsn} {pid:?}: {e}"
                                )
                            });
                        let exp = expected_map
                            .get(&pid)
                            .cloned()
                            .unwrap_or_else(|| vec![0u8; PAGE_SIZE]);
                        assert_eq!(
                            got, exp,
                            "seed {seed}: page mismatch on {tl_id}@{check_lsn} {pid:?}"
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn pbt_safekeeper_multiraft_fencing_rpo0_and_e2e_disk_wipe() {
    for seed in 1..=60u64 {
        let mut rng = Rng::new(seed);
        let voters: BTreeSet<NodeId> = [NodeId(1), NodeId(2), NodeId(3)].into_iter().collect();
        let raft_cfg = RaftConfig {
            heartbeat_interval: 2,
            election_timeout_min: 6,
            election_timeout_max: 12,
            max_entries_per_append: 32,
        };

        let mut nodes: BTreeMap<NodeId, SafekeeperGroup> = voters
            .iter()
            .map(|&id| {
                (
                    id,
                    SafekeeperGroup::new("main", id, voters.clone(), raft_cfg, seed * 31 + id.0),
                )
            })
            .collect();
        let mut disks: BTreeMap<NodeId, PersistedDisk> = voters
            .iter()
            .map(|&id| (id, PersistedDisk::default()))
            .collect();
        let mut crashed: BTreeSet<NodeId> = BTreeSet::new();
        let mut in_flight: Vec<(NodeId, NodeId, RaftMsg<SafekeeperCmd, WalHorizon>)> = Vec::new();
        let mut partitioned_node: Option<NodeId> = None;

        // Shared S3 + PageServer consuming committed WAL from whichever Safekeeper leads!
        let mut ps = PageServerCore::new(PageServerConfig {
            flush_threshold_entries: 4,
            compaction_delta_threshold: 2,
        });
        ps.create_root_timeline("main").unwrap();
        let mut s3: BTreeMap<String, LayerObject> = BTreeMap::new();

        // Reference oracle tracking EVERY committed WAL entry and page state.
        let mut committed_log: BTreeMap<Lsn, CommittedWalEntry> = BTreeMap::new();
        let mut oracle_pages: BTreeMap<PageId, Vec<u8>> = BTreeMap::new();
        let mut highest_accepted_token = 1u64;
        let mut current_compute_token = 1u64;
        let mut next_tx_id = 1u64;
        let mut acked_tx_ids: BTreeSet<u64> = BTreeSet::new();
        let mut fenced_zombie_rejections = 0usize;

        let handle_effects = |node_id: NodeId,
                              out_effs: Vec<RaftEffect<SafekeeperCmd, WalHorizon>>,
                              disks: &mut BTreeMap<NodeId, PersistedDisk>,
                              in_flight: &mut Vec<(
            NodeId,
            NodeId,
            RaftMsg<SafekeeperCmd, WalHorizon>,
        )>| {
            for eff in out_effs {
                match eff {
                    RaftEffect::Persist(p) => disks.get_mut(&node_id).unwrap().apply(&p),
                    RaftEffect::Send { to, msg } => in_flight.push((node_id, to, msg)),
                    _ => {}
                }
            }
        };

        for tick in 0..260 {
            // 1. Fault injection during chaos phase; heal everything for final 60 ticks.
            if tick == 200 {
                partitioned_node = None;
                for id in std::mem::take(&mut crashed) {
                    let d = &disks[&id];
                    nodes.insert(
                        id,
                        SafekeeperGroup::from_persisted(
                            "main",
                            0,
                            id,
                            raft_cfg,
                            MembershipConfig::new(voters.clone()),
                            SafekeeperPersisted {
                                hard_state: d.hard_state.clone(),
                                snapshot: d.snapshot.clone(),
                                entries: d.entries.clone(),
                            },
                            seed * 97 + id.0 + tick as u64,
                        ),
                    );
                }
            } else if tick < 200 {
                // Occasional minority crash/restart (at most 1 node crashed so quorum remains viable).
                if rng.chance(4) && crashed.is_empty() {
                    let victim = NodeId(1 + rng.gen_range(3) as u64);
                    crashed.insert(victim);
                } else if rng.chance(15) && !crashed.is_empty() {
                    let rev = *crashed.iter().next().unwrap();
                    crashed.remove(&rev);
                    let d = &disks[&rev];
                    nodes.insert(
                        rev,
                        SafekeeperGroup::from_persisted(
                            "main",
                            0,
                            rev,
                            raft_cfg,
                            MembershipConfig::new(voters.clone()),
                            SafekeeperPersisted {
                                hard_state: d.hard_state.clone(),
                                snapshot: d.snapshot.clone(),
                                entries: d.entries.clone(),
                            },
                            seed * 97 + rev.0 + tick as u64,
                        ),
                    );
                }
                if rng.chance(5) {
                    partitioned_node = if partitioned_node.is_some() {
                        None
                    } else {
                        Some(NodeId(1 + rng.gen_range(3) as u64))
                    };
                }
                // Occasional stateless compute failover (allocating strictly monotonic Chubby fence_token!).
                if rng.chance(8) {
                    current_compute_token += 1;
                }
            }

            // 2. Tick all live Safekeeper nodes.
            for &id in &voters {
                if crashed.contains(&id) {
                    continue;
                }
                let out = nodes.get_mut(&id).unwrap().step(RaftEvent::Tick);
                handle_effects(id, out.effects, &mut disks, &mut in_flight);
                for c in out.newly_committed {
                    if let Some(prev) = committed_log.get(&c.lsn) {
                        assert_eq!(
                            prev, &c,
                            "seed {seed}: Safekeeper prefix divergence at LSN {}",
                            c.lsn
                        );
                    } else {
                        assert!(
                            c.fence_token >= highest_accepted_token,
                            "seed {seed}: zombie token {} committed after {}",
                            c.fence_token,
                            highest_accepted_token
                        );
                        highest_accepted_token = c.fence_token;
                        apply_wal_to_oracle(&mut oracle_pages, &c);
                        acked_tx_ids.insert(c.tx_id);
                        committed_log.insert(c.lsn, c);
                    }
                }
                fenced_zombie_rejections += out.fenced_rejections.len();
            }

            // 3. Deliver messages (with occasional drops/partitions during chaos phase).
            let batch = std::mem::take(&mut in_flight);
            for (from, to, msg) in batch {
                if crashed.contains(&to) {
                    continue;
                }
                if let Some(p) = partitioned_node
                    && (from == p || to == p)
                {
                    continue;
                }
                if tick < 200 && rng.chance(5) {
                    continue;
                }
                let out = nodes
                    .get_mut(&to)
                    .unwrap()
                    .step(RaftEvent::Message { from, msg });
                handle_effects(to, out.effects, &mut disks, &mut in_flight);
                for c in out.newly_committed {
                    if let Some(prev) = committed_log.get(&c.lsn) {
                        assert_eq!(
                            prev, &c,
                            "seed {seed}: Safekeeper prefix divergence at LSN {}",
                            c.lsn
                        );
                    } else {
                        assert!(
                            c.fence_token >= highest_accepted_token,
                            "seed {seed}: zombie token {} committed after {}",
                            c.fence_token,
                            highest_accepted_token
                        );
                        highest_accepted_token = c.fence_token;
                        apply_wal_to_oracle(&mut oracle_pages, &c);
                        acked_tx_ids.insert(c.tx_id);
                        committed_log.insert(c.lsn, c);
                    }
                }
                fenced_zombie_rejections += out.fenced_rejections.len();
            }

            // 4. Propose fresh WAL or zombie-compute WAL on the current Safekeeper leader!
            let leader = voters
                .iter()
                .copied()
                .find(|id| !crashed.contains(id) && nodes[id].is_leader());
            if let Some(lid) = leader {
                if tick < 210 && rng.chance(45) {
                    let is_zombie = current_compute_token > 1 && rng.chance(30);
                    let tok = if is_zombie {
                        1 + rng.gen_range((current_compute_token - 1) as usize) as u64
                    } else {
                        current_compute_token
                    };
                    let pid = PageId::new(1, rng.gen_range(4) as u32);
                    let off = (rng.gen_range(32) * 16) as u16;
                    let val = (rng.next_u64() & 0xff) as u8;
                    let entry = WalEntry {
                        fence_token: tok,
                        tx_id: next_tx_id,
                        expected_lsn: None,
                        records: vec![WalRecord::PageDelta {
                            page_id: pid,
                            offset: off,
                            patch: vec![val; 8],
                        }],
                    };
                    next_tx_id += 1;
                    let out = nodes.get_mut(&lid).unwrap().propose_wal(entry).unwrap();
                    handle_effects(lid, out.effects, &mut disks, &mut in_flight);
                    fenced_zombie_rejections += out.fenced_rejections.len();
                }

                // 5. Stream committed WAL from Safekeeper leader -> PageServer -> S3 -> CompactLog!
                let ps_lsn = ps.timelines["main"].last_record_lsn;
                let tail = nodes[&lid].wal_since(ps_lsn);
                for c in tail {
                    if let Some(layer) = ps.ingest_wal("main", &c).unwrap() {
                        s3.insert(layer.id().to_string(), layer);
                    }
                }
                if tick % 15 == 0 {
                    if let Some(delta) = ps.flush_ephemeral("main").unwrap() {
                        s3.insert(delta.id().to_string(), delta);
                    }
                    if ps.timelines["main"].deltas_since_last_image() >= 2
                        && let Some(img) = ps.compact_timeline("main", |id| s3.get(id)).unwrap()
                    {
                        s3.insert(img.id().to_string(), img);
                    }
                    let dcl = ps.timelines["main"].disk_consistent_lsn;
                    if dcl > nodes[&lid].horizon.flushed_to_s3_lsn {
                        let out = nodes
                            .get_mut(&lid)
                            .unwrap()
                            .propose_s3_horizon(dcl)
                            .unwrap();
                        handle_effects(lid, out.effects, &mut disks, &mut in_flight);
                    }
                    if let Some(effs) = nodes.get_mut(&lid).unwrap().compact_flushed() {
                        handle_effects(lid, effs, &mut disks, &mut in_flight);
                    }
                }
            }
        }

        // Final drain: stream any remaining committed WAL from leader -> PageServer and verify
        // a brand-new stateless compute with an EMPTY local cache reads 100% of committed pages!
        let leader = voters
            .iter()
            .copied()
            .find(|id| nodes[id].is_leader())
            .expect("healed Safekeeper cluster must have a leader");
        let ps_lsn = ps.timelines["main"].last_record_lsn;
        for c in nodes[&leader].wal_since(ps_lsn) {
            if let Some(layer) = ps.ingest_wal("main", &c).unwrap() {
                s3.insert(layer.id().to_string(), layer);
            }
        }
        let max_lsn = committed_log.keys().next_back().copied().unwrap_or(0);
        assert_eq!(
            ps.timelines["main"].last_record_lsn, max_lsn,
            "seed {seed}: RPO loss — PageServer missed committed WAL tail!"
        );

        // Fresh stateless compute disk-wipe verification: read every page at `max_lsn` via GetPage@LSN.
        for blkno in 0..4u32 {
            let pid = PageId::new(1, blkno);
            let got = ps
                .get_page_at_lsn("main", pid, max_lsn, |id| s3.get(id))
                .unwrap();
            let exp = oracle_pages
                .get(&pid)
                .cloned()
                .unwrap_or_else(|| vec![0u8; PAGE_SIZE]);
            assert_eq!(
                got, exp,
                "seed {seed}: RPO=0 page mismatch after Safekeeper chaos & compute disk wipe on {pid:?}"
            );
        }
        assert!(
            max_lsn > 0,
            "seed {seed}: expected at least one committed WAL entry"
        );
        let _ = (acked_tx_ids, fenced_zombie_rejections);
    }
}

#[test]
fn test_pageserver_rejects_wal_gap_and_heals_via_s3_merge() {
    let mut leader_ps = PageServerCore::new(PageServerConfig {
        flush_threshold_entries: 2,
        compaction_delta_threshold: 2,
    });
    leader_ps.create_root_timeline("main").unwrap();
    let mut s3: BTreeMap<String, LayerObject> = BTreeMap::new();

    let p1 = PageId::new(1, 0);
    let p2 = PageId::new(2, 0);
    for lsn in 1..=5u64 {
        let pid = if lsn <= 2 { p1 } else { p2 };
        let mut data = vec![0u8; PAGE_SIZE];
        data[0] = lsn as u8;
        let entry = CommittedWalEntry {
            lsn,
            fence_token: 1,
            tx_id: lsn,
            records: vec![WalRecord::PageImage { page_id: pid, data }],
        };
        if let Some(layer) = leader_ps.ingest_wal("main", &entry).unwrap() {
            s3.insert(layer.id().to_string(), layer);
        }
    }
    if let Some(layer) = leader_ps.flush_ephemeral("main").unwrap() {
        s3.insert(layer.id().to_string(), layer);
    }
    let s3_snap = leader_ps.timelines["main"].durable_snapshot();
    assert_eq!(s3_snap.disk_consistent_lsn, 5);

    // Simulate a restarted follower whose Safekeeper compacted at LSN 5 and replays LSN 6:
    let mut follower_ps = PageServerCore::new(PageServerConfig::default());
    follower_ps.create_root_timeline("main").unwrap();
    let mut data6 = vec![0u8; PAGE_SIZE];
    data6[0] = 66;
    let entry6 = CommittedWalEntry {
        lsn: 6,
        fence_token: 1,
        tx_id: 6,
        records: vec![WalRecord::PageImage {
            page_id: p2,
            data: data6,
        }],
    };
    assert_eq!(
        follower_ps.ingest_wal_with_flush("main", &entry6, false),
        Err(PageServerError::MissingWalGap {
            timeline: "main".into(),
            expected: 1,
            got: 6,
        }),
        "PageServer MUST reject WAL gaps instead of silently dropping compacted S3 history!"
    );

    // Merge leader's S3 timeline index -> now LSN 6 ingests gaplessly and p1 (from LSN 2!) is intact!
    assert!(follower_ps.merge_s3_timeline(s3_snap));
    assert!(
        follower_ps
            .ingest_wal_with_flush("main", &entry6, false)
            .is_ok()
    );
    let got_p1 = follower_ps
        .get_page_at_lsn("main", p1, 6, |id| s3.get(id))
        .unwrap();
    assert_eq!(
        got_p1[0], 2,
        "pre-compaction page p1 must be intact via S3!"
    );
    let got_p2 = follower_ps
        .get_page_at_lsn("main", p2, 6, |id| s3.get(id))
        .unwrap();
    assert_eq!(got_p2[0], 66, "post-compaction WAL page p2 must be intact!");
}

#[test]
fn test_safekeeper_concurrent_identical_tx_id_resolves_by_raft_index() {
    let voters: BTreeSet<NodeId> = [NodeId(1), NodeId(2), NodeId(3)].into_iter().collect();
    let cfg = RaftConfig {
        heartbeat_interval: 1,
        election_timeout_min: 3,
        election_timeout_max: 6,
        max_entries_per_append: 32,
    };
    let mut nodes: BTreeMap<NodeId, SafekeeperGroup> = voters
        .iter()
        .map(|&id| {
            (
                id,
                SafekeeperGroup::new("main", id, voters.clone(), cfg, id.0),
            )
        })
        .collect();
    let mut net: Vec<(NodeId, NodeId, RaftMsg<SafekeeperCmd, WalHorizon>)> = Vec::new();

    // Elect a leader and commit its initial noop.
    let mut leader = None;
    for _ in 0..30 {
        for &id in &voters {
            let out = nodes.get_mut(&id).unwrap().step(RaftEvent::Tick);
            for eff in out.effects {
                if let RaftEffect::Send { to, msg } = eff {
                    net.push((id, to, msg));
                }
            }
        }
        while let Some((from, to, msg)) = net.pop() {
            let out = nodes
                .get_mut(&to)
                .unwrap()
                .step(RaftEvent::Message { from, msg });
            for eff in out.effects {
                if let RaftEffect::Send { to: nxt, msg: m } = eff {
                    net.push((to, nxt, m));
                }
            }
        }
        if let Some((&id, _)) = nodes
            .iter()
            .find(|(_, g)| g.is_leader() && g.can_serve_linearizable_read())
        {
            leader = Some(id);
            break;
        }
    }
    let lid = leader.expect("leader elected");

    // Two different restarted computes concurrently propose `tx_id = 1` with `expected_lsn = Some(0)`!
    let e1 = WalEntry {
        fence_token: 1,
        tx_id: 1,
        expected_lsn: Some(0),
        records: vec![WalRecord::PageDelta {
            page_id: PageId::new(1, 0),
            offset: 0,
            patch: vec![0xAA],
        }],
    };
    let e2 = WalEntry {
        fence_token: 1,
        tx_id: 1,
        expected_lsn: Some(0),
        records: vec![WalRecord::PageDelta {
            page_id: PageId::new(1, 0),
            offset: 0,
            patch: vec![0xBB],
        }],
    };
    let out1 = nodes.get_mut(&lid).unwrap().propose_wal(e1).unwrap();
    let out2 = nodes.get_mut(&lid).unwrap().propose_wal(e2).unwrap();
    let idx1 = out1.proposed_raft_index.expect("idx1 assigned");
    let idx2 = out2.proposed_raft_index.expect("idx2 assigned");
    assert_ne!(
        idx1, idx2,
        "concurrent proposals with same tx_id must have distinct Raft indices"
    );

    for eff in out1.effects.into_iter().chain(out2.effects) {
        if let RaftEffect::Send { to, msg } = eff {
            net.push((lid, to, msg));
        }
    }

    let mut committed_indices = Vec::new();
    let mut conflict_indices = Vec::new();
    while let Some((from, to, msg)) = net.pop() {
        let out = nodes
            .get_mut(&to)
            .unwrap()
            .step(RaftEvent::Message { from, msg });
        if to == lid {
            committed_indices.extend(out.committed_raft_indices);
            conflict_indices.extend(out.lsn_conflicts.iter().map(|c| c.raft_index));
        }
        for eff in out.effects {
            if let RaftEffect::Send { to: nxt, msg: m } = eff {
                net.push((to, nxt, m));
            }
        }
    }
    assert_eq!(
        committed_indices,
        vec![idx1],
        "first proposal must commit at idx1"
    );
    assert_eq!(
        conflict_indices,
        vec![idx2],
        "second proposal must conflict at idx2 (never steal idx1's ack!)"
    );
}
