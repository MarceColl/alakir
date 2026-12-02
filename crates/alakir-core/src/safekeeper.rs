//! Pure sans-IO Multi-Raft Safekeeper WAL quorum for Mini-Neon Postgres.
//!
//! Instead of rebuilding Paxos from scratch, each database timeline/branch WAL is a
//! dedicated `RaftNode<SafekeeperCmd, WalHorizon>` group running on Alakir's proven Raft core
//! (`crate::raft`), combined with strictly monotonic Chubby Lease `fence_token`s:
//!
//! - **RPO = 0 durability:** WAL entries are only committed once replicated to a Raft quorum.
//! - **Zombie compute fencing:** Every `WalEntry` carries the compute's Chubby `fence_token`.
//!   The deterministic Raft state machine rejects any entry with `fence_token < max_fence_token`,
//!   so a partitioned zombie compute can never corrupt WAL history after failover.
//! - **Zero-copy log compaction:** Once the PageServer flushes WAL up to `flushed_to_s3_lsn`
//!   into immutable S3 layers, `compact_flushed()` calls `RaftEvent::CompactLog` to bound RAM/disk.

use std::collections::{BTreeMap, BTreeSet};

use crate::raft::{
    HardState, LogEntry, LogPayload, MembershipConfig, RaftConfig, RaftEffect, RaftEvent, RaftNode,
    RaftRole, Snapshot,
};
use crate::types::NodeId;

/// Fixed logical page size (4 KiB) used by Alakir's Mini-Neon page-based storage engine.
pub const PAGE_SIZE: usize = 4096;

/// Strictly monotonic Log Sequence Number (`0` = empty timeline).
pub type Lsn = u64;

/// Unique page identifier within a timeline (mirrors PostgreSQL `RelFileNode` + `BlockNumber`).
/// Serializes as `"<rel>:<blkno>"` so `BTreeMap<PageId, _>` works natively as JSON map keys.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PageId {
    pub rel: u32,
    pub blkno: u32,
}

#[cfg(feature = "serde")]
impl serde::Serialize for PageId {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&format!("{}:{}", self.rel, self.blkno))
    }
}

#[cfg(feature = "serde")]
impl<'de> serde::Deserialize<'de> for PageId {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        let (r, b) = s
            .split_once(':')
            .ok_or_else(|| serde::de::Error::custom(format!("invalid PageId: {s}")))?;
        let rel = r.parse::<u32>().map_err(serde::de::Error::custom)?;
        let blkno = b.parse::<u32>().map_err(serde::de::Error::custom)?;
        Ok(Self { rel, blkno })
    }
}

impl PageId {
    pub const fn new(rel: u32, blkno: u32) -> Self {
        Self { rel, blkno }
    }
}

/// Atomic WAL mutation record applied to a timeline's page space.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum WalRecord {
    /// Full page image replacement (`data.len() <= PAGE_SIZE`, zero-padded to `PAGE_SIZE`).
    PageImage {
        page_id: PageId,
        #[cfg_attr(feature = "serde", serde(with = "crate::types::bytes_serde"))]
        data: Vec<u8>,
    },
    /// Byte-range patch at `offset` within `page_id` (true log-structured delta record).
    PageDelta {
        page_id: PageId,
        offset: u16,
        #[cfg_attr(feature = "serde", serde(with = "crate::types::bytes_serde"))]
        patch: Vec<u8>,
    },
    /// Truncate relation `rel` to `new_nblocks` (pages with `blkno >= new_nblocks` become zeroed).
    TruncateRel { rel: u32, new_nblocks: u32 },
    /// Compute epoch acquisition marker (advances `max_fence_token` without mutating pages).
    EpochMarker { fence_token: u64 },
}

/// Proposed WAL batch (single atomic transaction) submitted by a lease-holding compute node.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct WalEntry {
    /// Strictly monotonic Chubby lease fencing token of the proposing compute.
    pub fence_token: u64,
    /// Client/compute transaction identifier for idempotency & observability.
    pub tx_id: u64,
    /// Optional optimistic concurrency check: when `Some(exp)`, the Safekeeper Raft state machine
    /// ONLY commits this entry if `horizon.committed_lsn == exp` (prevents lost updates across
    /// concurrent multi-node compute RMWs!).
    #[cfg_attr(feature = "serde", serde(default))]
    pub expected_lsn: Option<Lsn>,
    /// One or more page mutations committed atomically at the assigned LSN.
    pub records: Vec<WalRecord>,
}

/// Durably committed WAL entry with its authoritative monotonically assigned LSN.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct CommittedWalEntry {
    pub lsn: Lsn,
    pub fence_token: u64,
    pub tx_id: u64,
    pub records: Vec<WalRecord>,
}

/// Raft command replicated by a timeline's Safekeeper Multi-Raft group.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum SafekeeperCmd {
    /// Append a fenced WAL batch (rejected deterministically if `fence_token < max_fence_token`).
    Append(WalEntry),
    /// Advance the S3 PageServer durability horizon so Safekeeper can safely compact older WAL.
    AdvanceS3Horizon { flushed_lsn: Lsn },
}

/// Compactable Raft snapshot state for a Safekeeper timeline group.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct WalHorizon {
    /// Highest Chubby compute `fence_token` accepted on this timeline.
    pub max_fence_token: u64,
    /// Highest committed WAL LSN on this timeline (`0` before first commit).
    pub committed_lsn: Lsn,
    /// Raft log index corresponding to `committed_lsn` (used for safe log compaction).
    pub last_applied_raft_index: u64,
    /// Highest LSN confirmed persisted in immutable S3 layers by the PageServer.
    pub flushed_to_s3_lsn: Lsn,
    /// Raft log index of the entry at `flushed_to_s3_lsn` (upper bound for `CompactLog`).
    pub flushed_to_s3_raft_index: u64,
}

/// Record of a zombie-compute WAL append rejected by deterministic term fencing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FencedRejection {
    pub raft_index: u64,
    pub tx_id: u64,
    pub attempted_token: u64,
    pub current_token: u64,
}

/// Record of an optimistic `expected_lsn` CAS conflict (another writer committed concurrently).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LsnConflict {
    pub raft_index: u64,
    pub tx_id: u64,
    pub expected_lsn: Lsn,
    pub current_lsn: Lsn,
}

/// Output produced by stepping a `SafekeeperGroup`.
#[derive(Debug, Clone, Default)]
pub struct SafekeeperStepOut {
    pub effects: Vec<RaftEffect<SafekeeperCmd, WalHorizon>>,
    /// Exact Raft log index assigned when `propose_wal` appended an entry (used to key
    /// pending client waiters collision-free even across identical client `tx_id`s!).
    pub proposed_raft_index: Option<u64>,
    pub newly_committed: Vec<CommittedWalEntry>,
    /// Raft log index corresponding 1:1 with each entry in `newly_committed`.
    pub committed_raft_indices: Vec<u64>,
    pub fenced_rejections: Vec<FencedRejection>,
    pub lsn_conflicts: Vec<LsnConflict>,
    /// Linearizable `ReadIndex` barriers that achieved quorum confirmation: `(read_id, committed_lsn)`.
    pub ready_reads: Vec<(u64, Lsn)>,
}

/// Durable Raft state needed to reconstruct a `SafekeeperGroup` after crash/restart.
#[derive(Debug, Clone, Default)]
pub struct SafekeeperPersisted {
    pub hard_state: HardState,
    pub snapshot: Option<Snapshot<WalHorizon>>,
    pub entries: Vec<LogEntry<SafekeeperCmd>>,
}

/// Pure sans-IO Safekeeper node for one database timeline, built directly on `RaftNode<C, S>`.
#[derive(Debug, Clone)]
pub struct SafekeeperGroup {
    pub timeline_id: String,
    pub raft: RaftNode<SafekeeperCmd, WalHorizon>,
    pub horizon: WalHorizon,
    /// Committed WAL entries retained in memory for streaming to PageServer (`lsn > flushed_to_s3_lsn`).
    committed: BTreeMap<Lsn, CommittedWalEntry>,
    /// Exact `(raft_index, WalHorizon)` recorded right after each un-compacted LSN was applied,
    /// ensuring `CompactLog` always snapshots the exact state machine at `last_included_index`!
    lsn_checkpoints: BTreeMap<Lsn, (u64, WalHorizon)>,
}

impl SafekeeperGroup {
    pub fn new(
        timeline_id: impl Into<String>,
        id: NodeId,
        voters: BTreeSet<NodeId>,
        cfg: RaftConfig,
        seed: u64,
    ) -> Self {
        Self {
            timeline_id: timeline_id.into(),
            raft: RaftNode::new(id, cfg, MembershipConfig::new(voters), seed),
            horizon: WalHorizon::default(),
            committed: BTreeMap::new(),
            lsn_checkpoints: BTreeMap::new(),
        }
    }

    /// Create a Safekeeper group initialized at a CoW branch's `fork_lsn`.
    pub fn new_branched(
        timeline_id: impl Into<String>,
        fork_lsn: Lsn,
        id: NodeId,
        voters: BTreeSet<NodeId>,
        cfg: RaftConfig,
        seed: u64,
    ) -> Self {
        let mut g = Self::new(timeline_id, id, voters, cfg, seed);
        g.horizon.committed_lsn = fork_lsn;
        g.horizon.flushed_to_s3_lsn = fork_lsn;
        g
    }

    /// Reconstruct a Safekeeper node after crash/restart strictly from durable Raft state.
    pub fn from_persisted(
        timeline_id: impl Into<String>,
        fork_lsn: Lsn,
        id: NodeId,
        cfg: RaftConfig,
        initial_config: MembershipConfig,
        persisted: SafekeeperPersisted,
        seed: u64,
    ) -> Self {
        let horizon = persisted.snapshot.as_ref().map_or_else(
            || WalHorizon {
                committed_lsn: fork_lsn,
                flushed_to_s3_lsn: fork_lsn,
                ..Default::default()
            },
            |s| s.data.clone(),
        );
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
            timeline_id: timeline_id.into(),
            raft,
            horizon,
            committed: BTreeMap::new(),
            lsn_checkpoints: BTreeMap::new(),
        }
    }

    pub fn is_leader(&self) -> bool {
        self.raft.role() == RaftRole::Leader
    }

    pub fn leader_id(&self) -> Option<NodeId> {
        self.raft.leader_id()
    }

    /// True if this Safekeeper leader has committed an entry in its current term (Ongaro §8).
    pub fn can_serve_linearizable_read(&self) -> bool {
        self.raft.can_serve_linearizable_read()
    }

    /// Request a linearizable Raft `ReadIndex` quorum barrier identified by `read_id`.
    /// When a majority of voters confirm leadership, `SafekeeperStepOut::ready_reads` emits
    /// `(read_id, committed_lsn)`.
    pub fn read_index(&mut self, read_id: u64) -> Result<SafekeeperStepOut, &'static str> {
        if !self.is_leader() {
            return Err("not safekeeper raft leader");
        }
        if !self.raft.can_serve_linearizable_read() {
            return Err("safekeeper leader not yet ready for linearizable read");
        }
        Ok(self.step(RaftEvent::ReadIndex(read_id)))
    }

    /// Propose a fenced WAL batch on the Raft leader.
    /// Rejects locally if not leader or if `entry.fence_token == 0`.
    pub fn propose_wal(&mut self, entry: WalEntry) -> Result<SafekeeperStepOut, &'static str> {
        if !self.is_leader() {
            return Err("not safekeeper raft leader");
        }
        if entry.fence_token == 0 {
            return Err("fence_token must be non-zero");
        }
        // Fast-path reject obviously stale zombie compute before even appending to Raft log.
        if entry.fence_token < self.horizon.max_fence_token {
            return Ok(SafekeeperStepOut {
                effects: Vec::new(),
                proposed_raft_index: None,
                newly_committed: Vec::new(),
                committed_raft_indices: Vec::new(),
                fenced_rejections: vec![FencedRejection {
                    raft_index: 0,
                    tx_id: entry.tx_id,
                    attempted_token: entry.fence_token,
                    current_token: self.horizon.max_fence_token,
                }],
                lsn_conflicts: Vec::new(),
                ready_reads: Vec::new(),
            });
        }
        // Fast-path reject stale optimistic `expected_lsn` CAS before appending to Raft log.
        if let Some(exp) = entry.expected_lsn
            && exp != self.horizon.committed_lsn
        {
            return Ok(SafekeeperStepOut {
                effects: Vec::new(),
                proposed_raft_index: None,
                newly_committed: Vec::new(),
                committed_raft_indices: Vec::new(),
                fenced_rejections: Vec::new(),
                lsn_conflicts: vec![LsnConflict {
                    raft_index: 0,
                    tx_id: entry.tx_id,
                    expected_lsn: exp,
                    current_lsn: self.horizon.committed_lsn,
                }],
                ready_reads: Vec::new(),
            });
        }
        let mut out = self.step(RaftEvent::Propose(SafekeeperCmd::Append(entry)));
        out.proposed_raft_index = Some(self.raft.last_log_index());
        Ok(out)
    }

    /// Notify the Safekeeper quorum that PageServer has durably flushed up to `flushed_lsn` to S3.
    pub fn propose_s3_horizon(
        &mut self,
        flushed_lsn: Lsn,
    ) -> Result<SafekeeperStepOut, &'static str> {
        if !self.is_leader() {
            return Err("not safekeeper raft leader");
        }
        Ok(
            self.step(RaftEvent::Propose(SafekeeperCmd::AdvanceS3Horizon {
                flushed_lsn,
            })),
        )
    }

    /// Drive one sans-IO Raft event and deterministically apply committed WAL entries.
    pub fn step(&mut self, event: RaftEvent<SafekeeperCmd, WalHorizon>) -> SafekeeperStepOut {
        let effects = self.raft.step(event);
        let mut out = SafekeeperStepOut {
            effects: effects.clone(),
            proposed_raft_index: None,
            newly_committed: Vec::new(),
            committed_raft_indices: Vec::new(),
            fenced_rejections: Vec::new(),
            lsn_conflicts: Vec::new(),
            ready_reads: Vec::new(),
        };

        for eff in &effects {
            match eff {
                RaftEffect::ApplySnapshot(snap) => {
                    self.horizon = snap.data.clone();
                    let keep_from = self.horizon.flushed_to_s3_lsn.saturating_add(1);
                    self.committed = self.committed.split_off(&keep_from);
                    self.lsn_checkpoints = self.lsn_checkpoints.split_off(&keep_from);
                }
                RaftEffect::ApplyEntries(entries) => {
                    for entry in entries {
                        self.horizon.last_applied_raft_index =
                            self.horizon.last_applied_raft_index.max(entry.index);
                        if let LogPayload::Command(cmd) = &entry.payload {
                            match cmd {
                                SafekeeperCmd::Append(wal) => {
                                    if wal.fence_token == 0
                                        || wal.fence_token < self.horizon.max_fence_token
                                    {
                                        out.fenced_rejections.push(FencedRejection {
                                            raft_index: entry.index,
                                            tx_id: wal.tx_id,
                                            attempted_token: wal.fence_token,
                                            current_token: self.horizon.max_fence_token,
                                        });
                                        continue;
                                    }
                                    if let Some(exp) = wal.expected_lsn
                                        && exp != self.horizon.committed_lsn
                                    {
                                        out.lsn_conflicts.push(LsnConflict {
                                            raft_index: entry.index,
                                            tx_id: wal.tx_id,
                                            expected_lsn: exp,
                                            current_lsn: self.horizon.committed_lsn,
                                        });
                                        continue;
                                    }
                                    self.horizon.max_fence_token = wal.fence_token;
                                    self.horizon.committed_lsn =
                                        self.horizon.committed_lsn.saturating_add(1);
                                    let lsn = self.horizon.committed_lsn;
                                    let committed_entry = CommittedWalEntry {
                                        lsn,
                                        fence_token: wal.fence_token,
                                        tx_id: wal.tx_id,
                                        records: wal.records.clone(),
                                    };
                                    self.lsn_checkpoints
                                        .insert(lsn, (entry.index, self.horizon.clone()));
                                    self.committed.insert(lsn, committed_entry.clone());
                                    out.newly_committed.push(committed_entry);
                                    out.committed_raft_indices.push(entry.index);
                                }
                                SafekeeperCmd::AdvanceS3Horizon { flushed_lsn } => {
                                    let capped = (*flushed_lsn).min(self.horizon.committed_lsn);
                                    if capped > self.horizon.flushed_to_s3_lsn {
                                        self.horizon.flushed_to_s3_lsn = capped;
                                        if let Some(&(ridx, _)) = self.lsn_checkpoints.get(&capped)
                                        {
                                            self.horizon.flushed_to_s3_raft_index =
                                                self.horizon.flushed_to_s3_raft_index.max(ridx);
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                RaftEffect::ReadReady { read_id, .. } => {
                    out.ready_reads.push((*read_id, self.horizon.committed_lsn));
                }
                _ => {}
            }
        }

        out
    }

    /// Compact the underlying Raft log and prune buffered WAL up to `flushed_to_s3_lsn`.
    /// Safe because every entry `<= flushed_to_s3_lsn` is already durable in immutable S3 layers,
    /// and the Raft snapshot records the exact `WalHorizon` state at `last_included_index`.
    pub fn compact_flushed(&mut self) -> Option<Vec<RaftEffect<SafekeeperCmd, WalHorizon>>> {
        let flushed_lsn = self.horizon.flushed_to_s3_lsn;
        let (target_idx, mut snap_horizon) = self.lsn_checkpoints.get(&flushed_lsn)?.clone();
        if target_idx == 0 || target_idx <= self.raft.snapshot_index() {
            return None;
        }
        let term = self.raft.term_at(target_idx)?;
        // Record that everything up to `flushed_lsn` is already durable in S3.
        snap_horizon.flushed_to_s3_lsn = snap_horizon.flushed_to_s3_lsn.max(flushed_lsn);
        snap_horizon.flushed_to_s3_raft_index =
            snap_horizon.flushed_to_s3_raft_index.max(target_idx);
        let snap = Snapshot {
            last_included_index: target_idx,
            last_included_term: term,
            config: self.raft.config().clone(),
            data: snap_horizon,
        };
        let eff = self.raft.step(RaftEvent::CompactLog(snap));
        let keep_from = flushed_lsn.saturating_add(1);
        self.committed = self.committed.split_off(&keep_from);
        self.lsn_checkpoints = self.lsn_checkpoints.split_off(&keep_from);
        Some(eff)
    }

    /// Return all retained committed WAL entries with `lsn > after_lsn` in LSN order.
    pub fn wal_since(&self, after_lsn: Lsn) -> Vec<CommittedWalEntry> {
        self.committed
            .range(after_lsn.saturating_add(1)..)
            .map(|(_, e)| e.clone())
            .collect()
    }

    /// Number of committed WAL entries currently buffered in memory awaiting S3 compaction.
    pub fn buffered_wal_len(&self) -> usize {
        self.committed.len()
    }
}
