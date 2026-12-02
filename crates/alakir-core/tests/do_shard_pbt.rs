//! Chaos property-based tests for Alakir's Elm-Wasm Durable Object Storage Shards:
//! 1. Single-writer ownership, strictly monotonic fencing across `EvictDormant`, zombie rejection,
//!    RPO=0 across crashes/partitions/WAL compaction, and bit-for-bit S3 PageServer equivalence.
//! 2. Atomic `CommitStep` (inbox + state pages + outbox + alarms), `DeliverEffect` idempotency,
//!    cross-shard `SendDo` dedup, and non-clobbering alarm rescheduling.
//! 3. Contiguous `[start_hash, end_hash]` shard coverage, balanced RF=3 reconciliation, and
//!    locality-first + spillover `pick_do_owner` placement.

use std::collections::{BTreeMap, BTreeSet};

use alakir_core::do_shard::{
    DEFAULT_DO_SHARD_RF, DEFAULT_DO_SHARDS, EffectKind, ObjectKey, ShardCmd, ShardGroup,
    ShardOutcome, ShardPersisted, ShardState, StepCommit, fnv1a64_key, initial_shard_ranges,
    pick_do_owner, shard_for_key,
};
use alakir_core::pageserver::{LayerObject, PageServerConfig, PageServerCore};
use alakir_core::raft::{
    HardState, LogEntry, MembershipConfig, PersistEffect, RaftConfig, RaftEffect, RaftEvent,
    RaftMsg, Snapshot,
};
use alakir_core::safekeeper::{CommittedWalEntry, Lsn, PAGE_SIZE, PageId, WalRecord};
use alakir_core::schedule::{ReconcileConfig, reconcile};
use alakir_core::state::{ClusterState, Command};
use alakir_core::types::{
    BlobRef, CasDigest, MAX_KV_VALUE_BYTES, MAX_SECRET_BYTES, NodeId, NodeRole, NodeStatus,
    Resources, SecretName, ShardId, WorkerName, WorkerSpec,
};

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
    snapshot: Option<Snapshot<ShardState>>,
    entries: Vec<LogEntry<ShardCmd>>,
}

impl PersistedDisk {
    fn apply(&mut self, eff: &PersistEffect<ShardCmd, ShardState>) {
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

struct NetMsg {
    deliver_at: u64,
    from: NodeId,
    to: NodeId,
    msg: RaftMsg<ShardCmd, ShardState>,
}

fn shard_raft_cfg() -> RaftConfig {
    RaftConfig {
        heartbeat_interval: 2,
        election_timeout_min: 6,
        election_timeout_max: 12,
        max_entries_per_append: 64,
    }
}

struct SimCluster {
    voters: BTreeSet<NodeId>,
    nodes: BTreeMap<NodeId, ShardGroup>,
    disks: BTreeMap<NodeId, PersistedDisk>,
    down: BTreeSet<NodeId>,
    partitioned: BTreeSet<NodeId>,
    net: Vec<NetMsg>,
    tick: u64,
    rng: Rng,
    /// Authoritative S3 PageServer + immutable layer store shared across the shard.
    ps: PageServerCore,
    s3_layers: BTreeMap<String, LayerObject>,
    /// Durable S3 `committed_lsn` per object (for cold wake after `EvictDormant`).
    s3_lsn: BTreeMap<ObjectKey, Lsn>,
    /// Ground-truth oracle: `(ObjectKey, PageId) -> 4 KiB page` for every committed WAL entry.
    oracle_pages: BTreeMap<ObjectKey, BTreeMap<PageId, Vec<u8>>>,
    oracle_lsn: BTreeMap<ObjectKey, Lsn>,
    max_fence_by_key: BTreeMap<ObjectKey, u64>,
    max_shard_fence_seq: u64,
    outcomes_by_idx: BTreeMap<u64, ShardOutcome>,
}

impl SimCluster {
    fn new(seed: u64) -> Self {
        let voters: BTreeSet<NodeId> = [NodeId(1), NodeId(2), NodeId(3)].into_iter().collect();
        let mut nodes = BTreeMap::new();
        let mut disks = BTreeMap::new();
        for &id in &voters {
            nodes.insert(
                id,
                ShardGroup::new(
                    ShardId(0),
                    id,
                    voters.clone(),
                    shard_raft_cfg(),
                    seed.wrapping_mul(31) ^ id.0,
                ),
            );
            disks.insert(id, PersistedDisk::default());
        }
        Self {
            voters,
            nodes,
            disks,
            down: BTreeSet::new(),
            partitioned: BTreeSet::new(),
            net: Vec::new(),
            tick: 0,
            rng: Rng::new(seed),
            ps: PageServerCore::new(PageServerConfig {
                flush_threshold_entries: 4,
                compaction_delta_threshold: 3,
            }),
            s3_layers: BTreeMap::new(),
            s3_lsn: BTreeMap::new(),
            oracle_pages: BTreeMap::new(),
            oracle_lsn: BTreeMap::new(),
            max_fence_by_key: BTreeMap::new(),
            max_shard_fence_seq: 0,
            outcomes_by_idx: BTreeMap::new(),
        }
    }

    fn leader(&self) -> Option<NodeId> {
        self.nodes
            .iter()
            .filter(|(id, g)| !self.down.contains(id) && g.is_leader())
            .max_by_key(|(_, g)| g.raft.current_term())
            .map(|(id, _)| *id)
    }

    fn handle_step(&mut self, from: NodeId, out: alakir_core::do_shard::ShardStepOut) {
        for eff in out.effects {
            match eff {
                RaftEffect::Persist(p) => {
                    self.disks.get_mut(&from).unwrap().apply(&p);
                }
                RaftEffect::Send { to, msg } => {
                    if self.partitioned.contains(&from) != self.partitioned.contains(&to) {
                        continue;
                    }
                    if self.rng.chance(5) {
                        continue; // random packet drop
                    }
                    let delay = 1 + (self.rng.gen_range(3) as u64);
                    self.net.push(NetMsg {
                        deliver_at: self.tick + delay,
                        from,
                        to,
                        msg: msg.clone(),
                    });
                    if self.rng.chance(4) {
                        // occasional duplicate
                        self.net.push(NetMsg {
                            deliver_at: self.tick + delay + 1,
                            from,
                            to,
                            msg,
                        });
                    }
                }
                _ => {}
            }
        }
        for (idx, outcome) in out.outcomes {
            // Every node applying the same Raft log index MUST produce the identical outcome!
            if let Some(prev) = self.outcomes_by_idx.get(&idx) {
                assert_eq!(
                    prev, &outcome,
                    "state-machine divergence at raft_index={idx}"
                );
            } else {
                self.outcomes_by_idx.insert(idx, outcome.clone());
                if let ShardOutcome::Claimed {
                    key, fence_token, ..
                } = &outcome
                {
                    let prev_key_fence = self.max_fence_by_key.get(key).copied().unwrap_or(0);
                    assert!(
                        *fence_token >= prev_key_fence,
                        "per-key fence token regressed for {key}: {fence_token} < {prev_key_fence}"
                    );
                    self.max_fence_by_key.insert(key.clone(), *fence_token);
                    self.max_shard_fence_seq = self.max_shard_fence_seq.max(*fence_token);
                }
            }
        }
        for (key, wal) in out.newly_committed_wal {
            let tid = key.timeline_id();
            if !self.ps.timelines.contains_key(&tid) {
                let _ = self.ps.create_root_timeline(&tid);
            }
            if let Ok(Some(layer)) = self.ps.ingest_wal(&tid, &wal) {
                let id = layer.id().to_string();
                self.s3_layers.insert(id, layer);
            }
            // Update oracle idempotently (every replica applies the same committed LSN).
            let cur = self.oracle_lsn.get(&key).copied().unwrap_or(0);
            if wal.lsn > cur {
                assert_eq!(wal.lsn, cur + 1, "non-contiguous committed LSN for {key}");
                self.oracle_lsn.insert(key.clone(), wal.lsn);
                apply_wal_oracle(self.oracle_pages.entry(key).or_default(), &wal);
            }
        }
    }

    fn step_tick(&mut self) {
        self.tick += 1;
        let ids: Vec<NodeId> = self.voters.iter().copied().collect();
        for id in ids {
            if self.down.contains(&id) {
                continue;
            }
            let out = self.nodes.get_mut(&id).unwrap().step(RaftEvent::Tick);
            self.handle_step(id, out);
        }
        let mut due = Vec::new();
        let mut rest = Vec::new();
        for m in self.net.drain(..) {
            if m.deliver_at <= self.tick {
                due.push(m);
            } else {
                rest.push(m);
            }
        }
        self.net = rest;
        for m in due {
            if self.down.contains(&m.to) {
                continue;
            }
            let out = self.nodes.get_mut(&m.to).unwrap().step(RaftEvent::Message {
                from: m.from,
                msg: m.msg,
            });
            self.handle_step(m.to, out);
        }
    }

    fn propose_and_wait(&mut self, cmd: ShardCmd, max_ticks: u64) -> Option<ShardOutcome> {
        let lid = self.leader()?;
        let out = self.nodes.get_mut(&lid).unwrap().propose(cmd).ok()?;
        let idx = out.proposed_raft_index?;
        self.handle_step(lid, out);
        for _ in 0..max_ticks {
            if let Some(outcome) = self.outcomes_by_idx.get(&idx).cloned() {
                return Some(outcome);
            }
            self.step_tick();
        }
        self.outcomes_by_idx.get(&idx).cloned()
    }

    fn crash(&mut self, id: NodeId) {
        self.down.insert(id);
    }

    fn restart(&mut self, id: NodeId) {
        if !self.down.remove(&id) {
            return;
        }
        let d = self.disks.get(&id).unwrap().clone();
        let restored = ShardGroup::from_persisted(
            ShardId(0),
            id,
            shard_raft_cfg(),
            MembershipConfig::new(self.voters.clone()),
            ShardPersisted {
                hard_state: d.hard_state,
                snapshot: d.snapshot,
                entries: d.entries,
            },
            self.rng.next_u64(),
        );
        self.nodes.insert(id, restored);
    }

    fn flush_to_s3(&mut self, key: &ObjectKey) {
        let tid = key.timeline_id();
        if let Ok(Some(layer)) = self.ps.flush_ephemeral(&tid) {
            self.s3_layers.insert(layer.id().to_string(), layer);
        }
        if let Some(tl) = self.ps.timelines.get(&tid) {
            let dcl = tl.disk_consistent_lsn;
            if dcl > 0 {
                self.s3_lsn.insert(key.clone(), dcl);
                let _ = self.propose_and_wait(
                    ShardCmd::AdvanceS3Horizon {
                        key: key.clone(),
                        flushed_lsn: dcl,
                    },
                    25,
                );
            }
        }
    }

    fn compact_all(&mut self) {
        let ids: Vec<NodeId> = self.voters.iter().copied().collect();
        for id in ids {
            if self.down.contains(&id) {
                continue;
            }
            if let Some(effects) = self.nodes.get_mut(&id).unwrap().compact_flushed() {
                for eff in effects {
                    if let RaftEffect::Persist(p) = eff {
                        self.disks.get_mut(&id).unwrap().apply(&p);
                    }
                }
            }
        }
    }

    fn assert_single_writer_invariant(&self, now_ms: u64) {
        // Across all up nodes at the same applied state, every object has at most 1 active owner,
        // and any two nodes that reached the same `last_applied_raft_index` agree identically.
        let mut by_idx: BTreeMap<u64, &ShardState> = BTreeMap::new();
        for (id, g) in &self.nodes {
            if self.down.contains(id) {
                continue;
            }
            if let Some(prev) = by_idx.get(&g.state.last_applied_raft_index) {
                assert_eq!(*prev, &g.state, "ShardState mismatch at same applied index");
            } else {
                by_idx.insert(g.state.last_applied_raft_index, &g.state);
            }
            for (k, m) in &g.state.objects {
                if m.has_active_owner(now_ms) {
                    assert!(
                        m.fence_token > 0,
                        "active owner on {k} must have fence_token > 0"
                    );
                }
            }
        }
    }
}

fn apply_wal_oracle(pages: &mut BTreeMap<PageId, Vec<u8>>, entry: &CommittedWalEntry) {
    for rec in &entry.records {
        match rec {
            WalRecord::PageImage { page_id, data } => {
                let mut page = vec![0u8; PAGE_SIZE];
                let n = data.len().min(PAGE_SIZE);
                page[..n].copy_from_slice(&data[..n]);
                pages.insert(*page_id, page);
            }
            WalRecord::PageDelta {
                page_id,
                offset,
                patch,
            } => {
                let page = pages
                    .entry(*page_id)
                    .or_insert_with(|| vec![0u8; PAGE_SIZE]);
                let start = *offset as usize;
                if start < PAGE_SIZE {
                    let end = (start + patch.len()).min(PAGE_SIZE);
                    page[start..end].copy_from_slice(&patch[..end - start]);
                }
            }
            WalRecord::TruncateRel { rel, new_nblocks } => {
                pages.retain(|pid, _| !(pid.rel == *rel && pid.blkno >= *new_nblocks));
            }
            WalRecord::EpochMarker { .. } => {}
        }
    }
    pages.retain(|_, p| p.iter().any(|&b| b != 0));
}

#[test]
fn pbt_do_shard_single_writer_fencing_eviction_and_rpo0() {
    let keys = [
        ObjectKey::new("app", "Room", "r1"),
        ObjectKey::new("app", "Room", "r2"),
        ObjectKey::new("app", "Counter", "c1"),
    ];

    for seed in 1..=40u64 {
        let mut sim = SimCluster::new(seed);
        let mut now_ms: u64 = 1_000;
        let mut stale_tokens: BTreeMap<ObjectKey, Vec<u64>> = BTreeMap::new();
        let mut acked_steps = 0usize;

        // Elect initial leader.
        for _ in 0..40 {
            sim.step_tick();
            if sim.leader().is_some() {
                break;
            }
        }
        assert!(
            sim.leader().is_some(),
            "seed {seed}: failed to elect shard leader"
        );

        for step in 0..60 {
            now_ms += 100 + (sim.rng.gen_range(400) as u64);
            let key = keys[sim.rng.gen_range(keys.len())].clone();
            let node = NodeId(1 + (sim.rng.gen_range(3) as u64));

            // Inject periodic crashes, restarts, partitions, and compaction.
            if step % 15 == 5 {
                let victim = NodeId(1 + (sim.rng.gen_range(3) as u64));
                if sim.down.is_empty() {
                    sim.crash(victim);
                }
            } else if step % 15 == 10 {
                let downed: Vec<NodeId> = sim.down.iter().copied().collect();
                for d in downed {
                    sim.restart(d);
                }
            }
            if step % 20 == 12 {
                sim.partitioned.clear();
                sim.partitioned
                    .insert(NodeId(1 + (sim.rng.gen_range(3) as u64)));
            } else if step % 20 == 17 {
                sim.partitioned.clear();
            }

            for _ in 0..8 {
                sim.step_tick();
            }

            let restored_lsn = sim.s3_lsn.get(&key).copied();
            if let Some(ShardOutcome::Claimed {
                fence_token,
                committed_lsn,
                ..
            }) = sim.propose_and_wait(
                ShardCmd::Claim {
                    key: key.clone(),
                    node,
                    ttl_ms: 350,
                    now_ms,
                    restored_lsn,
                },
                30,
            ) {
                // Adversarial zombie attack using any strictly older fence token MUST be rejected!
                if let Some(olds) = stale_tokens.get(&key)
                    && let Some(&old_tok) = olds.iter().find(|&&t| t < fence_token)
                    && let Some(outcome) = sim.propose_and_wait(
                        ShardCmd::CommitStep(StepCommit {
                            key: key.clone(),
                            fence_token: old_tok,
                            expected_lsn: committed_lsn,
                            pop_inbox_seq: None,
                            fired_alarm: None,
                            records: vec![WalRecord::PageImage {
                                page_id: PageId::new(1, 0),
                                data: b"ZOMBIE_CORRUPTION".to_vec(),
                            }],
                            new_effects: Vec::new(),
                            set_alarms: Vec::new(),
                            cancel_alarms: Vec::new(),
                            destroy_self: false,
                            now_ms,
                        }),
                        25,
                    )
                {
                    assert!(
                        matches!(outcome, ShardOutcome::Fenced { .. }),
                        "seed {seed}: zombie token {old_tok} < {fence_token} was NOT fenced: {outcome:?}"
                    );
                }
                stale_tokens
                    .entry(key.clone())
                    .or_default()
                    .push(fence_token);

                // Commit a real state page update.
                let blk = (sim.rng.gen_range(3)) as u32;
                let mut payload = vec![0u8; 64];
                payload[..8].copy_from_slice(&seed.to_le_bytes());
                payload[8..16].copy_from_slice(&(step as u64).to_le_bytes());
                payload[16..24].copy_from_slice(&fence_token.to_le_bytes());

                if let Some(ShardOutcome::StepCommitted { .. }) = sim.propose_and_wait(
                    ShardCmd::CommitStep(StepCommit {
                        key: key.clone(),
                        fence_token,
                        expected_lsn: committed_lsn,
                        pop_inbox_seq: None,
                        fired_alarm: None,
                        records: vec![WalRecord::PageImage {
                            page_id: PageId::new(1, blk),
                            data: payload,
                        }],
                        new_effects: Vec::new(),
                        set_alarms: Vec::new(),
                        cancel_alarms: Vec::new(),
                        destroy_self: false,
                        now_ms,
                    }),
                    30,
                ) {
                    acked_steps += 1;
                }

                // Periodically flush to S3, compact Raft log, release, and EvictDormant!
                if sim.rng.chance(35) {
                    sim.flush_to_s3(&key);
                    let _ = sim.propose_and_wait(
                        ShardCmd::Release {
                            key: key.clone(),
                            node,
                            fence_token,
                        },
                        25,
                    );
                    let _ = sim.propose_and_wait(ShardCmd::EvictDormant { key: key.clone() }, 25);
                    sim.compact_all();
                }
            }

            sim.assert_single_writer_invariant(now_ms);
        }

        // Heal all faults & verify convergence, RPO=0, bit-for-bit PageServer equivalence, and 0 dormant RAM!
        sim.partitioned.clear();
        let downed: Vec<NodeId> = sim.down.iter().copied().collect();
        for d in downed {
            sim.restart(d);
        }
        for _ in 0..80 {
            sim.step_tick();
        }
        assert!(
            acked_steps >= 1,
            "seed {seed}: expected at least one committed step"
        );

        // Flush, release, and evict every DO → `ShardState.objects` must drop to 0 entries!
        for k in &keys {
            sim.flush_to_s3(k);
            if let Some(lid) = sim.leader() {
                let owner_tok = sim.nodes[&lid]
                    .state
                    .objects
                    .get(k)
                    .and_then(|m| m.owner.map(|o| (o, m.fence_token)));
                if let Some((owner, tok)) = owner_tok {
                    let _ = sim.propose_and_wait(
                        ShardCmd::Release {
                            key: k.clone(),
                            node: owner,
                            fence_token: tok,
                        },
                        30,
                    );
                }
                let _ = sim.propose_and_wait(ShardCmd::EvictDormant { key: k.clone() }, 30);
            }
        }
        sim.compact_all();
        for _ in 0..40 {
            sim.step_tick();
        }

        let lid = sim.leader().expect("healed cluster must have shard leader");
        assert!(
            sim.nodes[&lid].state.objects.is_empty(),
            "seed {seed}: dormant DOs leaked in ShardState.objects: {:?}",
            sim.nodes[&lid].state.objects.keys().collect::<Vec<_>>()
        );

        // Cold wake after eviction MUST yield fence_token strictly greater than max_shard_fence_seq!
        let prev_max = sim.max_shard_fence_seq;
        let wake_k = keys[0].clone();
        let wake_out = sim
            .propose_and_wait(
                ShardCmd::Claim {
                    key: wake_k.clone(),
                    node: lid,
                    ttl_ms: 1000,
                    now_ms: now_ms + 5_000,
                    restored_lsn: sim.s3_lsn.get(&wake_k).copied(),
                },
                30,
            )
            .expect("cold wake must succeed");
        match wake_out {
            ShardOutcome::Claimed { fence_token, .. } => {
                assert!(
                    fence_token > prev_max,
                    "cold wake after EvictDormant must strictly bump fence_token ({fence_token} <= {prev_max})"
                );
            }
            other => panic!("unexpected cold wake outcome: {other:?}"),
        }

        // Verify RPO=0 bit-for-bit page reconstruction for every DO!
        for k in &keys {
            let expected_lsn = sim.oracle_lsn.get(k).copied().unwrap_or(0);
            if expected_lsn == 0 {
                continue;
            }
            let tid = k.timeline_id();
            let oracle = sim.oracle_pages.get(k).cloned().unwrap_or_default();
            for blk in 0..3u32 {
                let pid = PageId::new(1, blk);
                let got = sim
                    .ps
                    .get_page_at_lsn(&tid, pid, expected_lsn, |id| sim.s3_layers.get(id))
                    .expect("get_page_at_lsn must reconstruct exact page");
                let want = oracle
                    .get(&pid)
                    .cloned()
                    .unwrap_or_else(|| vec![0u8; PAGE_SIZE]);
                assert_eq!(
                    got, want,
                    "seed {seed}: page mismatch for {k} {pid:?} @ LSN {expected_lsn}"
                );
            }
        }
    }
}

#[test]
fn pbt_do_shard_atomic_inbox_outbox_alarms_and_dedup() {
    let mut sim = SimCluster::new(42);
    for _ in 0..30 {
        sim.step_tick();
        if sim.leader().is_some() {
            break;
        }
    }
    let lid = sim.leader().unwrap();
    let src = ObjectKey::new("bank", "Account", "acct-1");
    let dst = ObjectKey::new("bank", "Account", "acct-2");

    // 1. Cross-shard `SendDo` dedup: same `(src, 99)` delivered twice enqueues ONLY once!
    let first = sim
        .propose_and_wait(
            ShardCmd::EnqueueMsg {
                key: dst.clone(),
                dedup: Some((src.clone(), 99)),
                payload: BlobRef::inline(b"credit:50"),
                restored_lsn: None,
            },
            25,
        )
        .unwrap();
    let dup = sim
        .propose_and_wait(
            ShardCmd::EnqueueMsg {
                key: dst.clone(),
                dedup: Some((src.clone(), 99)),
                payload: BlobRef::inline(b"credit:50"),
                restored_lsn: None,
            },
            25,
        )
        .unwrap();
    let seq = match first {
        ShardOutcome::Enqueued { seq: Some(s), .. } => s,
        other => panic!("expected first enqueue to succeed: {other:?}"),
    };
    assert_eq!(
        dup,
        ShardOutcome::Enqueued {
            key: dst.clone(),
            seq: None
        }
    );

    // 2. Claim `dst` and verify stale-token CommitStep does NOT pop inbox or add outbox/alarms.
    let tok = match sim
        .propose_and_wait(
            ShardCmd::Claim {
                key: dst.clone(),
                node: lid,
                ttl_ms: 5_000,
                now_ms: 1_000,
                restored_lsn: None,
            },
            25,
        )
        .unwrap()
    {
        ShardOutcome::Claimed { fence_token, .. } => fence_token,
        other => panic!("claim failed: {other:?}"),
    };
    let rejected = sim
        .propose_and_wait(
            ShardCmd::CommitStep(StepCommit {
                key: dst.clone(),
                fence_token: tok - 1, // stale!
                expected_lsn: 0,
                pop_inbox_seq: Some(seq),
                fired_alarm: None,
                records: vec![WalRecord::PageImage {
                    page_id: PageId::new(1, 0),
                    data: b"bad".to_vec(),
                }],
                new_effects: vec![EffectKind::External {
                    payload: BlobRef::inline(b"http"),
                }],
                set_alarms: vec![(2_000, "retry".into())],
                cancel_alarms: Vec::new(),
                destroy_self: false,
                now_ms: 1_000,
            }),
            25,
        )
        .unwrap();
    assert!(matches!(rejected, ShardOutcome::Fenced { .. }));
    let meta = &sim.nodes[&lid].state.objects[&dst];
    assert_eq!(meta.inbox.len(), 1);
    assert!(meta.outbox.is_empty());
    assert!(meta.alarms.is_empty());

    // 3. Valid atomic CommitStep pops inbox + commits state + inserts outbox + sets alarm at 2000.
    let (lsn1, eff_id) = match sim
        .propose_and_wait(
            ShardCmd::CommitStep(StepCommit {
                key: dst.clone(),
                fence_token: tok,
                expected_lsn: 0,
                pop_inbox_seq: Some(seq),
                fired_alarm: None,
                records: vec![WalRecord::PageImage {
                    page_id: PageId::new(1, 0),
                    data: b"state-v1".to_vec(),
                }],
                new_effects: vec![EffectKind::External {
                    payload: BlobRef::inline(b"fetch-1"),
                }],
                set_alarms: vec![(2_000, "tick".into())],
                cancel_alarms: Vec::new(),
                destroy_self: false,
                now_ms: 1_000,
            }),
            25,
        )
        .unwrap()
    {
        ShardOutcome::StepCommitted {
            lsn, effect_ids, ..
        } => (lsn, effect_ids[0]),
        other => panic!("expected commit: {other:?}"),
    };
    assert_eq!(lsn1, 1);
    assert!(sim.nodes[&lid].state.objects[&dst].inbox.is_empty());
    assert!(
        sim.nodes[&lid].state.objects[&dst]
            .outbox
            .contains_key(&eff_id)
    );

    // 4. DeliverEffect idempotency: delivering `eff_id` twice enqueues `EffectResult` ONLY once!
    let spill_digest = CasDigest::from_hex("a".repeat(64)).unwrap();
    let d1 = sim
        .propose_and_wait(
            ShardCmd::DeliverEffect {
                key: dst.clone(),
                effect_id: eff_id,
                result_payload: BlobRef::cas(spill_digest.clone(), 32_768),
            },
            25,
        )
        .unwrap();
    let d2 = sim
        .propose_and_wait(
            ShardCmd::DeliverEffect {
                key: dst.clone(),
                effect_id: eff_id,
                result_payload: BlobRef::cas(spill_digest.clone(), 32_768),
            },
            25,
        )
        .unwrap();
    assert!(sim.nodes[&lid].state.cas_roots().contains(&spill_digest));
    assert!(matches!(
        d1,
        ShardOutcome::EffectDelivered {
            enqueued_seq: Some(_),
            ..
        }
    ));
    assert!(matches!(
        d2,
        ShardOutcome::EffectDelivered {
            enqueued_seq: None,
            ..
        }
    ));
    assert_eq!(sim.nodes[&lid].state.objects[&dst].inbox.len(), 1);

    // 5. Alarm safety: firing `(2000, "tick")` while scheduling `(5000, "tick")` MUST keep 5000!
    assert_eq!(
        sim.nodes[&lid].state.objects[&dst].due_alarm(2_000),
        Some((2_000, "tick".into()))
    );
    let _ = sim
        .propose_and_wait(
            ShardCmd::CommitStep(StepCommit {
                key: dst.clone(),
                fence_token: tok,
                expected_lsn: lsn1,
                pop_inbox_seq: None,
                fired_alarm: Some((2_000, "tick".into())),
                records: vec![WalRecord::PageImage {
                    page_id: PageId::new(1, 0),
                    data: b"state-v2".to_vec(),
                }],
                new_effects: Vec::new(),
                set_alarms: vec![(5_000, "tick".into())],
                cancel_alarms: Vec::new(),
                destroy_self: false,
                now_ms: 2_000,
            }),
            25,
        )
        .unwrap();
    let alarms = &sim.nodes[&lid].state.objects[&dst].alarms;
    assert_eq!(alarms.len(), 1);
    assert_eq!(alarms.get(&5_000).map(String::as_str), Some("tick"));
}

#[test]
fn pbt_do_shard_range_reconcile_and_placement() {
    // 1. Contiguous gap-free, overlap-free coverage of `0..=u64::MAX` for all shard counts.
    for n in [1u16, 2, 3, 5, 8, 16, 32, 64] {
        let ranges = initial_shard_ranges(n);
        assert_eq!(ranges.len(), n as usize);
        assert_eq!(ranges.first().unwrap().1, 0);
        assert_eq!(ranges.last().unwrap().2, u64::MAX);
        for pair in ranges.windows(2) {
            assert_eq!(pair[0].2.checked_add(1), Some(pair[1].1));
        }
    }

    // 2. Reconciler initializes RF=3 balanced shards ONLY once a Worker is deployed.
    let mut st = ClusterState::new();
    for i in 1..=5u64 {
        st = st.apply(&Command::AddNode {
            id: NodeId(i),
            role: if i <= 4 {
                NodeRole::Voter
            } else {
                NodeRole::Worker
            },
            wg_pubkey: format!("pk-{i}"),
            control_addr: format!("127.0.0.1:{}", 7400 + i),
            labels: BTreeMap::new(),
            capacity: Resources::new(1024 * i, 1000),
        });
    }
    let cmds_before = reconcile(&st, 1_000, &ReconcileConfig::default());
    assert!(
        cmds_before.is_empty(),
        "no shards should be created before any worker exists"
    );

    let wasm_digest = CasDigest::from_hex("1".repeat(64)).unwrap();
    let assets_digest = CasDigest::from_hex("2".repeat(64)).unwrap();

    // Missing required secret must fail closed!
    let mut rejected_st = st.clone();
    let outcome = rejected_st.apply_mut(&Command::DeployWorker {
        spec: WorkerSpec {
            name: WorkerName("app".into()),
            wasm_digest: wasm_digest.clone(),
            wasm_len: 1024,
            assets_digest: Some(assets_digest.clone()),
            routes: Vec::new(),
            do_classes: Vec::new(),
            env: BTreeMap::new(),
            secret_env: BTreeMap::new(),
            required_secrets: vec![SecretName("API_KEY".into())],
            databases: Vec::new(),
            max_fuel: None,
            max_memory_mb: None,
            reply_timeout_ms: None,
            capabilities: None,
        },
        now_ms: 1_000,
    });
    assert!(!outcome.is_ok(), "missing required secret must be rejected");

    // Oversized secret and KV values (> 64 KiB) must be rejected by Core Raft.
    assert!(
        !rejected_st
            .apply_mut(&Command::SetSecret {
                name: SecretName("BIG".into()),
                encrypted_blob: vec![0u8; MAX_SECRET_BYTES + 1],
            })
            .is_ok()
    );
    assert!(
        !rejected_st
            .apply_mut(&Command::KvCas {
                key: "big".into(),
                expected_version: None,
                value: vec![0u8; MAX_KV_VALUE_BYTES + 1],
                now_ms: 1_000,
            })
            .is_ok()
    );

    st = st.apply(&Command::SetSecret {
        name: SecretName("API_KEY".into()),
        encrypted_blob: b"enc".to_vec(),
    });
    st = st.apply(&Command::DeployWorker {
        spec: WorkerSpec {
            name: WorkerName("app".into()),
            wasm_digest: wasm_digest.clone(),
            wasm_len: 1024,
            assets_digest: Some(assets_digest.clone()),
            routes: Vec::new(),
            do_classes: Vec::new(),
            env: BTreeMap::new(),
            secret_env: BTreeMap::new(),
            required_secrets: vec![SecretName("API_KEY".into())],
            databases: Vec::new(),
            max_fuel: None,
            max_memory_mb: None,
            reply_timeout_ms: None,
            capabilities: None,
        },
        now_ms: 1_000,
    });
    let roots = st.cas_roots();
    assert!(roots.contains(&wasm_digest));
    assert!(roots.contains(&assets_digest));
    for cmd in reconcile(&st, 1_000, &ReconcileConfig::default()) {
        st = st.apply(&cmd);
    }
    assert_eq!(st.do_shards.len(), DEFAULT_DO_SHARDS as usize);
    for shard in st.do_shards.values() {
        assert_eq!(shard.members.len(), DEFAULT_DO_SHARD_RF);
        // Only Voter nodes host storage shards.
        assert!(
            shard
                .members
                .iter()
                .all(|id| st.nodes[id].role == NodeRole::Voter)
        );
    }
    // Every key hashes into exactly one shard!
    for i in 0..200 {
        let k = ObjectKey::new("app", "Room", format!("room-{i}"));
        let h = fnv1a64_key(&k);
        let hits: Vec<ShardId> = st
            .do_shards
            .values()
            .filter(|s| s.contains_hash(h))
            .map(|s| s.id)
            .collect();
        assert_eq!(hits.len(), 1);
        assert_eq!(shard_for_key(&st.do_shards, &k), Some(hits[0]));
    }

    // 3. Locality-first & spillover placement via `pick_do_owner`.
    assert_eq!(pick_do_owner(&st, NodeId(1), false), Some(NodeId(1)));
    // Offload prefers NodeId(5) (the Worker with highest free memory: 5120 MB)!
    assert_eq!(pick_do_owner(&st, NodeId(1), true), Some(NodeId(5)));
    // Draining shard leader automatically spills over to highest-free-resources Ready node.
    let draining = st.apply(&Command::SetNodeStatus {
        id: NodeId(1),
        status: NodeStatus::Draining,
    });
    assert_eq!(pick_do_owner(&draining, NodeId(1), false), Some(NodeId(5)));
}

#[test]
fn pbt_do_shard_destroy_self_purge_and_call_cast_cas_roots() {
    let mut sim = SimCluster::new(0xD357_0100);
    for _ in 0..30 {
        sim.step_tick();
        if sim.leader().is_some() {
            break;
        }
    }
    let lid = sim.leader().expect("leader");
    let key = ObjectKey::new("app", "Workflow", "ephemeral-1");
    let other = ObjectKey::new("app", "Room", "target-1");

    let tok = match sim
        .propose_and_wait(
            ShardCmd::Claim {
                key: key.clone(),
                node: lid,
                ttl_ms: 5_000,
                now_ms: 1_000,
                restored_lsn: None,
            },
            25,
        )
        .unwrap()
    {
        ShardOutcome::Claimed { fence_token, .. } => fence_token,
        other => panic!("claim failed: {other:?}"),
    };

    let d_cast = CasDigest::from_hex("a".repeat(64)).unwrap();
    let d_call = CasDigest::from_hex("b".repeat(64)).unwrap();

    // Commit a terminal `DestroySelf` step that also emits a CastDo & CallDo with spilled CAS refs.
    let eff_ids = match sim
        .propose_and_wait(
            ShardCmd::CommitStep(StepCommit {
                key: key.clone(),
                fence_token: tok,
                expected_lsn: 0,
                pop_inbox_seq: None,
                fired_alarm: None,
                records: Vec::new(),
                new_effects: vec![
                    EffectKind::CastDo {
                        target: other.clone(),
                        payload: BlobRef::Cas {
                            digest: d_cast.clone(),
                            len: 20_000,
                        },
                    },
                    EffectKind::CallDo {
                        target: other.clone(),
                        payload: BlobRef::Cas {
                            digest: d_call.clone(),
                            len: 24_000,
                        },
                        user_cmd_id: 7,
                        timeout_ms: Some(3_000),
                    },
                ],
                set_alarms: vec![(9_000, "ignored".into())],
                cancel_alarms: Vec::new(),
                destroy_self: true,
                now_ms: 1_000,
            }),
            25,
        )
        .unwrap()
    {
        ShardOutcome::StepCommitted { effect_ids, .. } => effect_ids,
        other => panic!("commit failed: {other:?}"),
    };
    assert_eq!(eff_ids.len(), 2);

    // 1. Destroyed DO keeps its CAS roots pinned while outbox effects drain, has 0 alarms, and is NOT runnable.
    let state = &sim.nodes[&lid].state;
    let roots = state.cas_roots();
    assert!(roots.contains(&d_cast));
    assert!(roots.contains(&d_call));
    assert!(state.objects[&key].destroyed);
    assert!(state.objects[&key].alarms.is_empty());
    assert!(state.runnable_objects(10_000).is_empty());
    assert!(state.purgeable_destroyed_objects().is_empty());

    // 2. Subsequent Claim, EnqueueMsg, and CommitStep on a destroyed DO are rejected / dropped!
    let reclaim = sim
        .propose_and_wait(
            ShardCmd::Claim {
                key: key.clone(),
                node: lid,
                ttl_ms: 5_000,
                now_ms: 2_000,
                restored_lsn: None,
            },
            25,
        )
        .unwrap();
    assert!(matches!(reclaim, ShardOutcome::ClaimConflict { .. }));

    let enq = sim
        .propose_and_wait(
            ShardCmd::EnqueueMsg {
                key: key.clone(),
                dedup: None,
                payload: BlobRef::inline(b"late"),
                restored_lsn: None,
            },
            25,
        )
        .unwrap();
    assert!(matches!(enq, ShardOutcome::Enqueued { seq: None, .. }));

    // 3. PurgeDestroyed refuses while outbox is non-empty!
    let early_purge = sim
        .propose_and_wait(ShardCmd::PurgeDestroyed { key: key.clone() }, 25)
        .unwrap();
    assert!(matches!(
        early_purge,
        ShardOutcome::Purged { purged: false, .. }
    ));

    // 4. Drain both outbox effects; DeliverEffect on a destroyed DO drops the reply instead of pushing inbox.
    let _ = sim
        .propose_and_wait(
            ShardCmd::AckOutbox {
                key: key.clone(),
                effect_id: eff_ids[0],
            },
            25,
        )
        .unwrap();
    let del = sim
        .propose_and_wait(
            ShardCmd::DeliverEffect {
                key: key.clone(),
                effect_id: eff_ids[1],
                result_payload: BlobRef::inline(b"reply"),
            },
            25,
        )
        .unwrap();
    assert!(matches!(
        del,
        ShardOutcome::EffectDelivered {
            enqueued_seq: None,
            ..
        }
    ));

    // 5. Now `purgeable_destroyed_objects` contains `key` and `PurgeDestroyed` removes it completely!
    assert_eq!(
        sim.nodes[&lid].state.purgeable_destroyed_objects(),
        vec![key.clone()]
    );
    let purged = sim
        .propose_and_wait(ShardCmd::PurgeDestroyed { key: key.clone() }, 25)
        .unwrap();
    assert!(matches!(purged, ShardOutcome::Purged { purged: true, .. }));
    assert!(!sim.nodes[&lid].state.objects.contains_key(&key));
    assert!(sim.nodes[&lid].state.cas_roots().is_empty());
}
