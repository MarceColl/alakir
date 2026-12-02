//! Pure sans-IO Multi-Raft Durable Object Storage Shard built on Alakir's Raft core.
//!
//! Each shard owns a contiguous 64-bit hash range `[start_hash, end_hash]` and multiplexes
//! many Durable Objects onto a single `RaftNode<ShardCmd, ShardState>` + `PageServerCore`:
//! - **Single-writer fencing:** per-shard monotonic `next_fence_token` survives `EvictDormant`
//!   so dormant DOs take 0 RAM while zombie owners can never commit stale steps.
//! - **Atomic step:** consuming an `inbox` message (or due alarm), committing dirty 4 KiB
//!   `State'` page diffs, and inserting durable `outbox` effects / `alarms` execute in 1 Raft entry.
//! - **Safe multi-object log compaction:** `compact_flushed()` computes the exact Raft watermark
//!   strictly below the oldest unflushed WAL entry across all objects in the shard.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;

use crate::raft::{
    HardState, LogEntry, LogPayload, MembershipConfig, RaftConfig, RaftEffect, RaftEvent, RaftNode,
    RaftRole, Snapshot,
};
use crate::safekeeper::{CommittedWalEntry, Lsn, WalRecord};
use crate::state::ClusterState;
use crate::types::{BlobRef, CasDigest, DoShardSpec, NodeId, NodeStatus, ShardId, WorkerName};

/// Default number of range-partitioned DO storage shards created on first Worker deploy.
pub const DEFAULT_DO_SHARDS: u16 = 8;

/// Target replication factor per DO storage shard (scales horizontally across >3 nodes).
pub const DEFAULT_DO_SHARD_RF: usize = 3;

/// Cap on remembered cross-shard `SendDo` dedup keys per shard (bounds snapshot size).
const MAX_DEDUP_KEYS: usize = 4096;

/// Globally unique Durable Object identifier (`worker/class/id`).
///
/// Serializes as `"worker/class/id"` so `BTreeMap<ObjectKey, _>` works natively as JSON map keys.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ObjectKey {
    pub worker: WorkerName,
    pub class: String,
    pub id: String,
}

impl ObjectKey {
    pub fn new(worker: impl Into<String>, class: impl Into<String>, id: impl Into<String>) -> Self {
        Self {
            worker: WorkerName(worker.into()),
            class: class.into(),
            id: id.into(),
        }
    }

    pub fn timeline_id(&self) -> String {
        format!("{}/{}/{}", self.worker.0, self.class, self.id)
    }

    pub fn parse_str(s: &str) -> Option<Self> {
        let mut parts = s.splitn(3, '/');
        let worker = parts.next()?;
        let class = parts.next()?;
        let id = parts.next()?;
        if worker.is_empty() || class.is_empty() || id.is_empty() {
            return None;
        }
        Some(Self::new(worker, class, id))
    }
}

impl fmt::Display for ObjectKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}/{}", self.worker.0, self.class, self.id)
    }
}

#[cfg(feature = "serde")]
impl serde::Serialize for ObjectKey {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.timeline_id())
    }
}

#[cfg(feature = "serde")]
impl<'de> serde::Deserialize<'de> for ObjectKey {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        Self::parse_str(&s)
            .ok_or_else(|| serde::de::Error::custom(format!("invalid ObjectKey: {s}")))
    }
}

/// Deterministic FNV-1a 64-bit hash for routing an `ObjectKey` into `[start_hash, end_hash]`.
pub fn fnv1a64_key(key: &ObjectKey) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for part in [
        key.worker.0.as_bytes(),
        b"/",
        key.class.as_bytes(),
        b"/",
        key.id.as_bytes(),
    ] {
        for &b in part {
            h ^= u64::from(b);
            h = h.wrapping_mul(0x0100_0000_01b3);
        }
    }
    h
}

/// Partition `0..=u64::MAX` into `num_shards` contiguous, non-overlapping inclusive ranges.
pub fn initial_shard_ranges(num_shards: u16) -> Vec<(ShardId, u64, u64)> {
    let n = num_shards.max(1) as u128;
    let total: u128 = (u64::MAX as u128) + 1;
    let step = total / n;
    (0..n)
        .map(|i| {
            let start = (i * step) as u64;
            let end = if i + 1 == n {
                u64::MAX
            } else {
                ((i + 1) * step - 1) as u64
            };
            (ShardId(i as u16), start, end)
        })
        .collect()
}

/// Find the shard owning `key` from the replicated range table.
pub fn shard_for_key(shards: &BTreeMap<ShardId, DoShardSpec>, key: &ObjectKey) -> Option<ShardId> {
    let h = fnv1a64_key(key);
    shards.values().find(|s| s.contains_hash(h)).map(|s| s.id)
}

/// Pure locality-first DO placement helper reusing `ClusterState` liveness & `free_resources()`.
///
/// Prefers `shard_leader` (0-hop `CommitStep`) when `Ready` and `!prefer_offload`, otherwise
/// spills over to the `Ready` node with the highest available memory/CPU.
pub fn pick_do_owner(
    cluster: &ClusterState,
    shard_leader: NodeId,
    prefer_offload: bool,
) -> Option<NodeId> {
    if !prefer_offload
        && cluster
            .nodes
            .get(&shard_leader)
            .is_some_and(|n| n.status == NodeStatus::Ready)
    {
        return Some(shard_leader);
    }
    cluster
        .nodes
        .values()
        .filter(|n| n.status == NodeStatus::Ready)
        .max_by_key(|n| {
            let free = cluster.free_resources(n.id);
            (free.memory_mb, free.cpu_millicores, std::cmp::Reverse(n.id))
        })
        .map(|n| n.id)
}

/// Durable message queued in a DO's shard inbox awaiting pure `update(state, msg)`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct QueuedMsg {
    pub seq: u64,
    pub payload: BlobRef,
}

/// Durable side-effect queued in a DO's shard outbox for async execution outside the DO lock.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum EffectKind {
    /// Legacy cross-DO message delivery (`Msg::Actor`) with dedup `(src_key, effect_id)`.
    SendDo { target: ObjectKey, payload: BlobRef },
    /// Elixir-style durable fire-and-forget cross-DO cast (`Msg::Cast`) with dedup `(src_key, effect_id)`.
    CastDo { target: ObjectKey, payload: BlobRef },
    /// Elixir-style cross-DO request/response call (`Msg::Call` -> `EffectOutput::DoReply` / `DoErr`).
    CallDo {
        target: ObjectKey,
        payload: BlobRef,
        user_cmd_id: u64,
        #[cfg_attr(feature = "serde", serde(default))]
        timeout_ms: Option<u64>,
    },
    /// External effect (`HttpFetch` or `QueryDb`) whose serialized `Cmd` bytes are executed by the host.
    External { payload: BlobRef },
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct PendingEffect {
    pub id: u64,
    pub kind: EffectKind,
    pub created_at_ms: u64,
}

/// Per-DO replicated metadata kept in `ShardState` ONLY while active, dirty, queued, or alarmed.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ObjectMeta {
    pub owner: Option<NodeId>,
    pub fence_token: u64,
    pub lease_expires_at_ms: u64,
    pub committed_lsn: Lsn,
    pub flushed_to_s3_lsn: Lsn,
    #[cfg_attr(feature = "serde", serde(default))]
    pub inbox: VecDeque<QueuedMsg>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub outbox: BTreeMap<u64, PendingEffect>,
    /// Durable alarms ordered by `fire_at_ms` (`fire_at_ms -> tag`).
    #[cfg_attr(feature = "serde", serde(default))]
    pub alarms: BTreeMap<u64, String>,
    /// True once the DO emitted `Cmd::DestroySelf`: rejects further steps and awaits outbox drain + GC.
    #[cfg_attr(feature = "serde", serde(default))]
    pub destroyed: bool,
}

impl ObjectMeta {
    pub fn has_active_owner(&self, now_ms: u64) -> bool {
        self.owner.is_some() && now_ms < self.lease_expires_at_ms
    }

    pub fn due_alarm(&self, now_ms: u64) -> Option<(u64, String)> {
        self.alarms
            .first_key_value()
            .filter(|&(&at, _)| at <= now_ms)
            .map(|(&at, tag)| (at, tag.clone()))
    }

    /// True iff this DO has zero pending work, zero unflushed WAL, and no active owner —
    /// safe to evict completely from `ShardState.objects` (O(active DOs) memory invariant).
    pub fn is_dormant(&self) -> bool {
        self.owner.is_none()
            && self.inbox.is_empty()
            && self.outbox.is_empty()
            && self.alarms.is_empty()
            && self.committed_lsn == self.flushed_to_s3_lsn
    }
}

/// Compactable Raft snapshot state for one Durable Object storage shard.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ShardState {
    /// Strictly monotonic per-shard fence counter (survives `EvictDormant` in 8 bytes!).
    pub next_fence_token: u64,
    pub next_msg_seq: u64,
    pub next_effect_id: u64,
    /// Only active, dirty, queued, or alarmed DOs live here; dormant DOs are evicted to S3.
    pub objects: BTreeMap<ObjectKey, ObjectMeta>,
    /// Bounded idempotency window for cross-shard `SendDo` deliveries: `(src_key, effect_id)`.
    #[cfg_attr(feature = "serde", serde(default))]
    pub dedup_keys: BTreeSet<(ObjectKey, u64)>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub dedup_order: VecDeque<(ObjectKey, u64)>,
    pub last_applied_raft_index: u64,
}

impl ShardState {
    /// Return all DOs in this shard that have a pending inbox `Msg` or a due alarm at `now_ms`.
    pub fn runnable_objects(&self, now_ms: u64) -> Vec<ObjectKey> {
        self.objects
            .iter()
            .filter(|(_, m)| !m.destroyed && (!m.inbox.is_empty() || m.due_alarm(now_ms).is_some()))
            .map(|(k, _)| k.clone())
            .collect()
    }

    /// Return all destroyed DOs whose outbox has fully drained and are ready for `PurgeDestroyed` + S3 GC.
    pub fn purgeable_destroyed_objects(&self) -> Vec<ObjectKey> {
        self.objects
            .iter()
            .filter(|(_, m)| m.destroyed && m.outbox.is_empty())
            .map(|(k, _)| k.clone())
            .collect()
    }

    /// Return all pending outbox effects across all objects in this shard.
    pub fn pending_effects(&self) -> Vec<(ObjectKey, PendingEffect)> {
        let mut out = Vec::new();
        for (k, m) in &self.objects {
            for eff in m.outbox.values() {
                out.push((k.clone(), eff.clone()));
            }
        }
        out
    }

    /// Return all S3 CAS digests referenced by spilled payloads in active `inbox` / `outbox` queues.
    pub fn cas_roots(&self) -> BTreeSet<CasDigest> {
        let mut roots = BTreeSet::new();
        for meta in self.objects.values() {
            for qm in &meta.inbox {
                if let Some(d) = qm.payload.cas_digest() {
                    roots.insert(d.clone());
                }
            }
            for eff in meta.outbox.values() {
                match &eff.kind {
                    EffectKind::SendDo { payload, .. }
                    | EffectKind::CastDo { payload, .. }
                    | EffectKind::CallDo { payload, .. }
                    | EffectKind::External { payload } => {
                        if let Some(d) = payload.cas_digest() {
                            roots.insert(d.clone());
                        }
                    }
                }
            }
        }
        roots
    }

    fn record_dedup(&mut self, key: (ObjectKey, u64)) -> bool {
        if !self.dedup_keys.insert(key.clone()) {
            return false;
        }
        self.dedup_order.push_back(key);
        while self.dedup_order.len() > MAX_DEDUP_KEYS {
            if let Some(old) = self.dedup_order.pop_front() {
                self.dedup_keys.remove(&old);
            }
        }
        true
    }
}

/// Atomic state-transition payload committed via `ShardCmd::CommitStep`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct StepCommit {
    pub key: ObjectKey,
    pub fence_token: u64,
    pub expected_lsn: Lsn,
    #[cfg_attr(feature = "serde", serde(default))]
    pub pop_inbox_seq: Option<u64>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub fired_alarm: Option<(u64, String)>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub records: Vec<WalRecord>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub new_effects: Vec<EffectKind>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub set_alarms: Vec<(u64, String)>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub cancel_alarms: Vec<String>,
    /// True if the actor emitted `Cmd::DestroySelf` in this step.
    #[cfg_attr(feature = "serde", serde(default))]
    pub destroy_self: bool,
    pub now_ms: u64,
}

/// Raft commands replicated by one Durable Object storage shard.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum ShardCmd {
    /// Acquire or renew exclusive ownership of `key`. On cold wake, `restored_lsn` seeds
    /// `committed_lsn` and `flushed_to_s3_lsn` from S3.
    Claim {
        key: ObjectKey,
        node: NodeId,
        ttl_ms: u64,
        now_ms: u64,
        #[cfg_attr(feature = "serde", serde(default))]
        restored_lsn: Option<Lsn>,
    },
    /// Voluntarily release ownership for hibernation (only if `node` and `fence_token` match).
    Release {
        key: ObjectKey,
        node: NodeId,
        fence_token: u64,
    },
    /// Durably enqueue a `Msg` into `key`'s inbox (with optional cross-shard dedup key).
    EnqueueMsg {
        key: ObjectKey,
        #[cfg_attr(feature = "serde", serde(default))]
        dedup: Option<(ObjectKey, u64)>,
        payload: BlobRef,
        #[cfg_attr(feature = "serde", serde(default))]
        restored_lsn: Option<Lsn>,
    },
    /// Atomically pop input + commit `State'` WAL pages + insert durable outbox effects & alarms.
    CommitStep(StepCommit),
    /// Atomically remove `effect_id` from `outbox` and push `result_payload` to `inbox` (idempotent).
    DeliverEffect {
        key: ObjectKey,
        effect_id: u64,
        result_payload: BlobRef,
    },
    /// Mark a fire-and-forget outbox effect (`SendDo`) delivered and remove it from `outbox`.
    AckOutbox { key: ObjectKey, effect_id: u64 },
    /// Advance `key`'s S3 durability horizon so shard WAL can be pruned & compacted.
    AdvanceS3Horizon { key: ObjectKey, flushed_lsn: Lsn },
    /// Remove `key` from `ShardState.objects` if completely dormant (bounds RAM to O(active DOs)).
    EvictDormant { key: ObjectKey },
    /// Permanently purge a `destroyed` DO from `ShardState.objects` & buffered WAL once its outbox is empty.
    PurgeDestroyed { key: ObjectKey },
}

/// Deterministic outcome emitted per applied `ShardCmd` keyed by its Raft `log_index`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShardOutcome {
    Claimed {
        key: ObjectKey,
        owner: NodeId,
        fence_token: u64,
        committed_lsn: Lsn,
        expires_at_ms: u64,
    },
    ClaimConflict {
        key: ObjectKey,
        owner: NodeId,
        fence_token: u64,
        expires_at_ms: u64,
    },
    Released {
        key: ObjectKey,
        released: bool,
    },
    Enqueued {
        key: ObjectKey,
        seq: Option<u64>, // None when deduplicated
    },
    StepCommitted {
        key: ObjectKey,
        lsn: Lsn,
        fence_token: u64,
        effect_ids: Vec<u64>,
        wal_entry: Option<CommittedWalEntry>,
    },
    Fenced {
        key: ObjectKey,
        attempted_token: u64,
        current_token: u64,
    },
    LsnConflict {
        key: ObjectKey,
        expected_lsn: Lsn,
        current_lsn: Lsn,
    },
    EffectDelivered {
        key: ObjectKey,
        effect_id: u64,
        enqueued_seq: Option<u64>,
    },
    OutboxAcked {
        key: ObjectKey,
        effect_id: u64,
    },
    S3HorizonAdvanced {
        key: ObjectKey,
        flushed_lsn: Lsn,
    },
    Evicted {
        key: ObjectKey,
        evicted: bool,
    },
    Purged {
        key: ObjectKey,
        purged: bool,
    },
}

#[derive(Debug, Clone, Default)]
pub struct ShardStepOut {
    pub effects: Vec<RaftEffect<ShardCmd, ShardState>>,
    pub proposed_raft_index: Option<u64>,
    /// Applied command outcomes keyed 1:1 with their committed Raft log index.
    pub outcomes: Vec<(u64, ShardOutcome)>,
    /// Newly committed WAL entries ready to ingest into the shard's `PageServerCore`.
    pub newly_committed_wal: Vec<(ObjectKey, CommittedWalEntry)>,
    /// Linearizable `ReadIndex` barriers confirmed by quorum: `(read_id, last_applied_raft_index)`.
    pub ready_reads: Vec<(u64, u64)>,
}

/// Durable Raft state needed to reconstruct a `ShardGroup` after crash/restart.
#[derive(Debug, Clone, Default)]
pub struct ShardPersisted {
    pub hard_state: HardState,
    pub snapshot: Option<Snapshot<ShardState>>,
    pub entries: Vec<LogEntry<ShardCmd>>,
}

/// Pure sans-IO Durable Object storage shard backed by `RaftNode<ShardCmd, ShardState>`.
#[derive(Debug, Clone)]
pub struct ShardGroup {
    pub shard_id: ShardId,
    pub raft: RaftNode<ShardCmd, ShardState>,
    pub state: ShardState,
    /// Unflushed committed WAL entries retained for PageServer streaming (`lsn > flushed_to_s3_lsn`).
    committed_wal: BTreeMap<(ObjectKey, Lsn), CommittedWalEntry>,
    /// Exact Raft log index for each unflushed `(ObjectKey, Lsn)` (computes exact safe compaction watermark).
    wal_raft_index: BTreeMap<(ObjectKey, Lsn), u64>,
    /// Exact `ShardState` snapshot captured at each uncompacted Raft log index.
    checkpoints: BTreeMap<u64, ShardState>,
}

impl ShardGroup {
    pub fn new(
        shard_id: ShardId,
        id: NodeId,
        voters: BTreeSet<NodeId>,
        cfg: RaftConfig,
        seed: u64,
    ) -> Self {
        Self {
            shard_id,
            raft: RaftNode::new(id, cfg, MembershipConfig::new(voters), seed),
            state: ShardState::default(),
            committed_wal: BTreeMap::new(),
            wal_raft_index: BTreeMap::new(),
            checkpoints: BTreeMap::new(),
        }
    }

    pub fn from_persisted(
        shard_id: ShardId,
        id: NodeId,
        cfg: RaftConfig,
        initial_config: MembershipConfig,
        persisted: ShardPersisted,
        seed: u64,
    ) -> Self {
        let state = persisted
            .snapshot
            .as_ref()
            .map_or_else(ShardState::default, |s| s.data.clone());
        let raft = RaftNode::from_persisted(
            id,
            cfg,
            initial_config,
            persisted.hard_state,
            persisted.snapshot,
            persisted.entries,
            seed,
        );
        Self {
            shard_id,
            raft,
            state,
            committed_wal: BTreeMap::new(),
            wal_raft_index: BTreeMap::new(),
            checkpoints: BTreeMap::new(),
        }
    }

    pub fn is_leader(&self) -> bool {
        self.raft.role() == RaftRole::Leader
    }

    pub fn leader_id(&self) -> Option<NodeId> {
        self.raft.leader_id()
    }

    pub fn can_serve_linearizable_read(&self) -> bool {
        self.raft.can_serve_linearizable_read()
    }

    pub fn read_index(&mut self, read_id: u64) -> Result<ShardStepOut, &'static str> {
        if !self.is_leader() {
            return Err("not shard raft leader");
        }
        if !self.raft.can_serve_linearizable_read() {
            return Err("shard leader not yet ready for linearizable read");
        }
        Ok(self.step(RaftEvent::ReadIndex(read_id)))
    }

    pub fn propose(&mut self, cmd: ShardCmd) -> Result<ShardStepOut, &'static str> {
        if !self.is_leader() {
            return Err("not shard raft leader");
        }
        let mut out = self.step(RaftEvent::Propose(cmd));
        out.proposed_raft_index = Some(self.raft.last_log_index());
        Ok(out)
    }

    /// Drive one sans-IO Raft event and deterministically apply committed `ShardCmd`s.
    pub fn step(&mut self, event: RaftEvent<ShardCmd, ShardState>) -> ShardStepOut {
        let effects = self.raft.step(event);
        let mut out = ShardStepOut {
            effects: effects.clone(),
            proposed_raft_index: None,
            outcomes: Vec::new(),
            newly_committed_wal: Vec::new(),
            ready_reads: Vec::new(),
        };

        for eff in &effects {
            match eff {
                RaftEffect::ApplySnapshot(snap) => {
                    self.state = snap.data.clone();
                    let snap_idx = snap.last_included_index;
                    self.checkpoints.retain(|&idx, _| idx > snap_idx);
                    let drop_keys: Vec<(ObjectKey, Lsn)> = self
                        .wal_raft_index
                        .iter()
                        .filter(|&(_, &ridx)| ridx <= snap_idx)
                        .map(|(k, _)| k.clone())
                        .collect();
                    for dk in drop_keys {
                        self.wal_raft_index.remove(&dk);
                        self.committed_wal.remove(&dk);
                    }
                }
                RaftEffect::ApplyEntries(entries) => {
                    for entry in entries {
                        self.state.last_applied_raft_index =
                            self.state.last_applied_raft_index.max(entry.index);
                        if let LogPayload::Command(cmd) = &entry.payload {
                            let outcome = self.apply_cmd(entry.index, cmd);
                            if let ShardOutcome::StepCommitted {
                                key,
                                wal_entry: Some(w),
                                ..
                            } = &outcome
                            {
                                out.newly_committed_wal.push((key.clone(), w.clone()));
                            }
                            out.outcomes.push((entry.index, outcome));
                        }
                        self.checkpoints.insert(entry.index, self.state.clone());
                    }
                }
                RaftEffect::ReadReady { read_id, .. } => {
                    out.ready_reads
                        .push((*read_id, self.state.last_applied_raft_index));
                }
                _ => {}
            }
        }

        out
    }

    fn apply_cmd(&mut self, raft_index: u64, cmd: &ShardCmd) -> ShardOutcome {
        match cmd {
            ShardCmd::Claim {
                key,
                node,
                ttl_ms,
                now_ms,
                restored_lsn,
            } => {
                let mut existed = true;
                let meta = self.state.objects.entry(key.clone()).or_insert_with(|| {
                    existed = false;
                    let init_lsn = restored_lsn.unwrap_or(0);
                    ObjectMeta {
                        committed_lsn: init_lsn,
                        flushed_to_s3_lsn: init_lsn,
                        ..Default::default()
                    }
                });
                if !existed && let Some(lsn) = restored_lsn {
                    meta.committed_lsn = meta.committed_lsn.max(*lsn);
                    meta.flushed_to_s3_lsn = meta.flushed_to_s3_lsn.max(*lsn);
                }
                if meta.destroyed {
                    return ShardOutcome::ClaimConflict {
                        key: key.clone(),
                        owner: meta.owner.unwrap_or(*node),
                        fence_token: meta.fence_token,
                        expires_at_ms: u64::MAX,
                    };
                }
                if let Some(cur_owner) = meta.owner
                    && cur_owner != *node
                    && *now_ms < meta.lease_expires_at_ms
                {
                    return ShardOutcome::ClaimConflict {
                        key: key.clone(),
                        owner: cur_owner,
                        fence_token: meta.fence_token,
                        expires_at_ms: meta.lease_expires_at_ms,
                    };
                }
                if meta.owner == Some(*node) && *now_ms < meta.lease_expires_at_ms {
                    meta.lease_expires_at_ms =
                        meta.lease_expires_at_ms.max(now_ms.saturating_add(*ttl_ms));
                } else {
                    self.state.next_fence_token = self.state.next_fence_token.saturating_add(1);
                    let tok = self.state.next_fence_token;
                    let meta = self.state.objects.get_mut(key).unwrap();
                    meta.owner = Some(*node);
                    meta.fence_token = tok;
                    meta.lease_expires_at_ms = now_ms.saturating_add(*ttl_ms);
                }
                let meta = self.state.objects.get(key).unwrap();
                ShardOutcome::Claimed {
                    key: key.clone(),
                    owner: *node,
                    fence_token: meta.fence_token,
                    committed_lsn: meta.committed_lsn,
                    expires_at_ms: meta.lease_expires_at_ms,
                }
            }
            ShardCmd::Release {
                key,
                node,
                fence_token,
            } => {
                let released = if let Some(meta) = self.state.objects.get_mut(key)
                    && meta.owner == Some(*node)
                    && meta.fence_token == *fence_token
                {
                    meta.owner = None;
                    meta.lease_expires_at_ms = 0;
                    true
                } else {
                    false
                };
                ShardOutcome::Released {
                    key: key.clone(),
                    released,
                }
            }
            ShardCmd::EnqueueMsg {
                key,
                dedup,
                payload,
                restored_lsn,
            } => {
                if let Some(dk) = dedup
                    && !self.state.record_dedup(dk.clone())
                {
                    return ShardOutcome::Enqueued {
                        key: key.clone(),
                        seq: None,
                    };
                }
                if self.state.objects.get(key).is_some_and(|m| m.destroyed) {
                    return ShardOutcome::Enqueued {
                        key: key.clone(),
                        seq: None,
                    };
                }
                self.state.next_msg_seq = self.state.next_msg_seq.saturating_add(1);
                let seq = self.state.next_msg_seq;
                let meta = self.state.objects.entry(key.clone()).or_insert_with(|| {
                    let init_lsn = restored_lsn.unwrap_or(0);
                    ObjectMeta {
                        committed_lsn: init_lsn,
                        flushed_to_s3_lsn: init_lsn,
                        ..Default::default()
                    }
                });
                meta.inbox.push_back(QueuedMsg {
                    seq,
                    payload: payload.clone(),
                });
                ShardOutcome::Enqueued {
                    key: key.clone(),
                    seq: Some(seq),
                }
            }
            ShardCmd::CommitStep(sc) => {
                // Fence check: require an active claim (`owner.is_some()`) with an exact,
                // non-zero `fence_token` match. Rejecting unclaimed, released, post-`EvictDormant`,
                // stale, and forged-future tokens deterministically closes post-eviction zombies!
                let cur_meta = self.state.objects.get(&sc.key);
                let cur_token = cur_meta.map_or(0, |m| m.fence_token);
                let has_active_owner = cur_meta.is_some_and(|m| m.owner.is_some() && !m.destroyed);
                if !has_active_owner || cur_token == 0 || sc.fence_token != cur_token {
                    return ShardOutcome::Fenced {
                        key: sc.key.clone(),
                        attempted_token: sc.fence_token,
                        current_token: cur_token,
                    };
                }
                let cur_lsn = cur_meta.map_or(0, |m| m.committed_lsn);
                if sc.expected_lsn != cur_lsn {
                    return ShardOutcome::LsnConflict {
                        key: sc.key.clone(),
                        expected_lsn: sc.expected_lsn,
                        current_lsn: cur_lsn,
                    };
                }
                if let Some(want_seq) = sc.pop_inbox_seq {
                    let front_matches = cur_meta
                        .and_then(|m| m.inbox.front())
                        .is_some_and(|msg| msg.seq == want_seq);
                    if !front_matches {
                        return ShardOutcome::LsnConflict {
                            key: sc.key.clone(),
                            expected_lsn: sc.expected_lsn,
                            current_lsn: cur_lsn,
                        };
                    }
                }

                // Allocate monotonic effect IDs before mutating object metadata.
                let mut effect_ids = Vec::with_capacity(sc.new_effects.len());
                for _ in &sc.new_effects {
                    self.state.next_effect_id = self.state.next_effect_id.saturating_add(1);
                    effect_ids.push(self.state.next_effect_id);
                }
                self.state.next_fence_token = self.state.next_fence_token.max(sc.fence_token);

                let meta = self.state.objects.entry(sc.key.clone()).or_default();
                meta.fence_token = sc.fence_token;

                if sc.pop_inbox_seq.is_some() {
                    meta.inbox.pop_front();
                }

                // Clear the fired alarm ONLY if it still matches `(fire_at_ms, tag)`,
                // then apply explicit cancels and newly scheduled alarms so an alarm
                // scheduled inside `alarm()` is NEVER clobbered!
                if let Some((at, tag)) = &sc.fired_alarm
                    && meta.alarms.get(at) == Some(tag)
                {
                    meta.alarms.remove(at);
                }
                for cancel_tag in &sc.cancel_alarms {
                    meta.alarms.retain(|_, t| t != cancel_tag);
                }
                for (at, tag) in &sc.set_alarms {
                    meta.alarms.retain(|_, t| t != tag);
                    meta.alarms.insert(*at, tag.clone());
                }

                for (&eid, kind) in effect_ids.iter().zip(sc.new_effects.iter()) {
                    meta.outbox.insert(
                        eid,
                        PendingEffect {
                            id: eid,
                            kind: kind.clone(),
                            created_at_ms: sc.now_ms,
                        },
                    );
                }

                if sc.destroy_self {
                    meta.destroyed = true;
                    meta.inbox.clear();
                    meta.alarms.clear();
                    meta.owner = None;
                    meta.lease_expires_at_ms = 0;
                }

                let wal_entry = if !sc.destroy_self && !sc.records.is_empty() {
                    meta.committed_lsn = meta.committed_lsn.saturating_add(1);
                    let lsn = meta.committed_lsn;
                    let committed = CommittedWalEntry {
                        lsn,
                        fence_token: sc.fence_token,
                        tx_id: raft_index,
                        records: sc.records.clone(),
                    };
                    self.committed_wal
                        .insert((sc.key.clone(), lsn), committed.clone());
                    self.wal_raft_index
                        .insert((sc.key.clone(), lsn), raft_index);
                    Some(committed)
                } else {
                    None
                };

                ShardOutcome::StepCommitted {
                    key: sc.key.clone(),
                    lsn: meta.committed_lsn,
                    fence_token: meta.fence_token,
                    effect_ids,
                    wal_entry,
                }
            }
            ShardCmd::DeliverEffect {
                key,
                effect_id,
                result_payload,
            } => {
                let removed = self
                    .state
                    .objects
                    .get_mut(key)
                    .and_then(|m| m.outbox.remove(effect_id))
                    .is_some();
                if !removed {
                    return ShardOutcome::EffectDelivered {
                        key: key.clone(),
                        effect_id: *effect_id,
                        enqueued_seq: None,
                    };
                }
                if self.state.objects.get(key).is_some_and(|m| m.destroyed) {
                    return ShardOutcome::EffectDelivered {
                        key: key.clone(),
                        effect_id: *effect_id,
                        enqueued_seq: None,
                    };
                }
                self.state.next_msg_seq = self.state.next_msg_seq.saturating_add(1);
                let seq = self.state.next_msg_seq;
                if let Some(meta) = self.state.objects.get_mut(key) {
                    meta.inbox.push_back(QueuedMsg {
                        seq,
                        payload: result_payload.clone(),
                    });
                }
                ShardOutcome::EffectDelivered {
                    key: key.clone(),
                    effect_id: *effect_id,
                    enqueued_seq: Some(seq),
                }
            }
            ShardCmd::AckOutbox { key, effect_id } => {
                if let Some(meta) = self.state.objects.get_mut(key) {
                    meta.outbox.remove(effect_id);
                }
                ShardOutcome::OutboxAcked {
                    key: key.clone(),
                    effect_id: *effect_id,
                }
            }
            ShardCmd::AdvanceS3Horizon { key, flushed_lsn } => {
                let new_flushed = if let Some(meta) = self.state.objects.get_mut(key) {
                    let capped = (*flushed_lsn).min(meta.committed_lsn);
                    meta.flushed_to_s3_lsn = meta.flushed_to_s3_lsn.max(capped);
                    meta.flushed_to_s3_lsn
                } else {
                    0
                };
                if new_flushed > 0 {
                    self.committed_wal
                        .retain(|(k, lsn), _| !(k == key && *lsn <= new_flushed));
                    self.wal_raft_index
                        .retain(|(k, lsn), _| !(k == key && *lsn <= new_flushed));
                }
                ShardOutcome::S3HorizonAdvanced {
                    key: key.clone(),
                    flushed_lsn: new_flushed,
                }
            }
            ShardCmd::EvictDormant { key } => {
                let evicted = if self
                    .state
                    .objects
                    .get(key)
                    .is_some_and(ObjectMeta::is_dormant)
                {
                    self.state.objects.remove(key);
                    true
                } else {
                    false
                };
                ShardOutcome::Evicted {
                    key: key.clone(),
                    evicted,
                }
            }
            ShardCmd::PurgeDestroyed { key } => {
                let purged = if self
                    .state
                    .objects
                    .get(key)
                    .is_some_and(|m| m.destroyed && m.outbox.is_empty())
                {
                    self.state.objects.remove(key);
                    self.committed_wal.retain(|(k, _), _| k != key);
                    self.wal_raft_index.retain(|(k, _), _| k != key);
                    true
                } else {
                    false
                };
                ShardOutcome::Purged {
                    key: key.clone(),
                    purged,
                }
            }
        }
    }

    /// Safely compact the shard's Raft log up to the exact watermark below every unflushed
    /// WAL entry across all objects in this shard.
    pub fn compact_flushed(&mut self) -> Option<Vec<RaftEffect<ShardCmd, ShardState>>> {
        let target_idx = match self.wal_raft_index.values().copied().min() {
            Some(min_unflushed) => min_unflushed.saturating_sub(1),
            None => self.state.last_applied_raft_index,
        };
        if target_idx == 0 || target_idx <= self.raft.snapshot_index() {
            return None;
        }
        let snap_state = self.checkpoints.get(&target_idx)?.clone();
        let term = self.raft.term_at(target_idx)?;
        let snap = Snapshot {
            last_included_index: target_idx,
            last_included_term: term,
            config: self.raft.config().clone(),
            data: snap_state,
        };
        let eff = self.raft.step(RaftEvent::CompactLog(snap));
        self.checkpoints.retain(|&idx, _| idx > target_idx);
        Some(eff)
    }

    /// Return all retained unflushed committed WAL entries for `key` with `lsn > after_lsn`.
    pub fn wal_since(&self, key: &ObjectKey, after_lsn: Lsn) -> Vec<CommittedWalEntry> {
        self.committed_wal
            .iter()
            .filter(|((k, lsn), _)| k == key && *lsn > after_lsn)
            .map(|(_, e)| e.clone())
            .collect()
    }

    /// Number of unflushed committed WAL entries currently buffered in memory across the shard.
    pub fn buffered_wal_len(&self) -> usize {
        self.committed_wal.len()
    }
}
