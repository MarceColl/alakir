//! Durable Object Storage Shard Runtime built on Mini-Neon (`PageServerCore` + S3)
//! and Alakir's Multi-Raft `ShardGroup` + group-committed `GenericWalStore`.
//!
//! Scaling guarantees:
//! - **4 KiB page-diff state codec:** writes `WalRecord::PageImage` ONLY for pages that changed
//!   plus `TruncateRel` when state shrinks (0 WAL records if state is unchanged).
//! - **Bounded-LRU `DoPageServer`:** caps `layer_cache` to `max_cached_layers` and evicts dormant
//!   timelines from RAM after S3 flush, reloading lazily from S3 `timelines/<key>/index.json`.
//! - **Group commit:** `propose_batch` appends multiple `ShardCmd`s with a single WAL `fsync`
//!   and batched Raft `AppendEntries`.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use alakir_core::do_shard::{
    ObjectKey, ShardCmd, ShardGroup, ShardOutcome, ShardPersisted, ShardState,
};
use alakir_core::pageserver::{LayerId, LayerObject, PageServerConfig, PageServerCore, Timeline};
use alakir_core::raft::{
    ConfigChange, MembershipConfig, PersistEffect, RaftConfig, RaftEffect, RaftEvent, RaftMsg,
};
use alakir_core::safekeeper::{Lsn, PAGE_SIZE, PageId, WalRecord};
use alakir_core::types::{CasDigest, DoShardSpec, NodeId, ShardId};
use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;

use crate::peer::{PeerFrame, PeerTransport};
use crate::pg_archive::{ArchiveTarget, delete_object, get_object, put_object};
use crate::wal::{GenericWalStore, atomic_write_file};

/// Relation ID used to store a Durable Object's serialized `State` bytes across 4 KiB pages.
pub const STATE_REL: u32 = 1;
const PAGE0_PAYLOAD_CAP: usize = PAGE_SIZE - 4;
pub const DEFAULT_MAX_CACHED_LAYERS: usize = 256;

type DoShardWalStore = GenericWalStore<ShardCmd, ShardState>;
pub type SharedDoShardManager = Arc<tokio::sync::Mutex<DoShardManager>>;

/// Split raw `State` bytes into fixed 4 KiB pages (page 0 carries a 4-byte LE byte length header).
pub fn encode_state_pages(bytes: &[u8]) -> Vec<Vec<u8>> {
    if bytes.is_empty() {
        return Vec::new();
    }
    let len_u32 = u32::try_from(bytes.len()).expect("DO state exceeds 4 GiB");
    let mut pages = Vec::new();

    let mut p0 = vec![0u8; PAGE_SIZE];
    p0[..4].copy_from_slice(&len_u32.to_le_bytes());
    let first = bytes.len().min(PAGE0_PAYLOAD_CAP);
    p0[4..4 + first].copy_from_slice(&bytes[..first]);
    pages.push(p0);

    let mut offset = first;
    while offset < bytes.len() {
        let mut p = vec![0u8; PAGE_SIZE];
        let take = (bytes.len() - offset).min(PAGE_SIZE);
        p[..take].copy_from_slice(&bytes[offset..offset + take]);
        pages.push(p);
        offset += take;
    }
    pages
}

/// Compute minimal `WalRecord`s transitioning `prev` -> `next` across 4 KiB `STATE_REL` pages.
/// Emits zero records when `prev == next`.
pub fn diff_state_pages(prev: &[u8], next: &[u8]) -> Vec<WalRecord> {
    if prev == next {
        return Vec::new();
    }
    let old_pages = encode_state_pages(prev);
    let new_pages = encode_state_pages(next);
    let mut records = Vec::new();

    for (idx, new_page) in new_pages.iter().enumerate() {
        let unchanged = old_pages
            .get(idx)
            .is_some_and(|old_page| old_page == new_page);
        if !unchanged {
            records.push(WalRecord::PageImage {
                page_id: PageId::new(STATE_REL, idx as u32),
                data: new_page.clone(),
            });
        }
    }
    if new_pages.len() < old_pages.len() {
        records.push(WalRecord::TruncateRel {
            rel: STATE_REL,
            new_nblocks: new_pages.len() as u32,
        });
    }
    records
}

/// Number of 4 KiB pages required to hold a `total_len`-byte state payload.
pub fn state_page_count(total_len: usize) -> u32 {
    if total_len == 0 {
        return 0;
    }
    if total_len <= PAGE0_PAYLOAD_CAP {
        return 1;
    }
    let rem = total_len - PAGE0_PAYLOAD_CAP;
    1 + rem.div_ceil(PAGE_SIZE) as u32
}

/// Reconstruct exact `State` bytes from ordered 4 KiB pages starting at `blkno = 0`.
pub fn decode_state_pages(pages: &[Vec<u8>]) -> io::Result<Vec<u8>> {
    if pages.is_empty() {
        return Ok(Vec::new());
    }
    if pages[0].len() < 4 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "state page 0 shorter than 4-byte length header",
        ));
    }
    let total_len = u32::from_le_bytes(pages[0][..4].try_into().unwrap()) as usize;
    if total_len == 0 {
        return Ok(Vec::new());
    }
    let need_pages = state_page_count(total_len) as usize;
    if pages.len() < need_pages {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            format!(
                "missing state pages: need {need_pages} for {total_len} bytes, got {}",
                pages.len()
            ),
        ));
    }
    let mut out = Vec::with_capacity(total_len);
    let first = total_len.min(PAGE0_PAYLOAD_CAP);
    out.extend_from_slice(&pages[0][4..4 + first]);
    let mut remaining = total_len - first;
    for page in &pages[1..need_pages] {
        let take = remaining.min(PAGE_SIZE).min(page.len());
        out.extend_from_slice(&page[..take]);
        remaining -= take;
    }
    Ok(out)
}

/// Result returned to callers awaiting a `DoShardManager` Raft proposal.
#[derive(Debug, Clone)]
pub enum DoShardProposalResult {
    Applied(ShardOutcome),
    NotLeader { leader_id: Option<NodeId> },
    Error(String),
}

/// Observability snapshot for one active object inside a shard (powers `GET /v1/do/shards`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DoObjectStatus {
    pub key: ObjectKey,
    pub owner: Option<NodeId>,
    pub fence_token: u64,
    pub lease_expires_at_ms: u64,
    pub committed_lsn: Lsn,
    pub flushed_to_s3_lsn: Lsn,
    pub inbox_len: usize,
    pub outbox_len: usize,
    pub alarms_len: usize,
}

/// Observability snapshot for one storage shard (powers `GET /v1/do/shards` & Kinoko checks).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DoShardStatus {
    pub shard_id: ShardId,
    pub leader: Option<NodeId>,
    pub is_leader: bool,
    pub term: u64,
    pub next_fence_token: u64,
    pub active_objects: usize,
    pub cached_timelines: usize,
    pub cached_layers: usize,
    pub max_cached_layers: usize,
    pub buffered_wal: usize,
    pub objects: Vec<DoObjectStatus>,
}

/// Bounded-LRU S3 PageServer scoped to one Durable Object storage shard.
struct DoPageServer {
    core: PageServerCore,
    target: ArchiveTarget,
    local_dir: PathBuf,
    layer_cache: BTreeMap<LayerId, LayerObject>,
    lru_order: VecDeque<LayerId>,
    max_cached_layers: usize,
    dirty_layers: Vec<LayerObject>,
}

impl DoPageServer {
    fn open(
        local_dir: PathBuf,
        target: ArchiveTarget,
        max_cached_layers: usize,
    ) -> io::Result<Self> {
        fs::create_dir_all(&local_dir)?;
        let index_path = local_dir.join("index.json");
        let cfg = PageServerConfig {
            flush_threshold_entries: 16,
            compaction_delta_threshold: 4,
        };
        let core = if index_path.is_file() {
            let raw = fs::read(&index_path)?;
            serde_json::from_slice(&raw).unwrap_or_else(|_| PageServerCore::new(cfg))
        } else {
            PageServerCore::new(cfg)
        };
        Ok(Self {
            core,
            target,
            local_dir,
            layer_cache: BTreeMap::new(),
            lru_order: VecDeque::new(),
            max_cached_layers: max_cached_layers.max(1),
            dirty_layers: Vec::new(),
        })
    }

    fn timeline_index_key(tid: &str) -> String {
        format!("timelines/{tid}/index.json")
    }

    fn persist_local_index(&self) -> io::Result<()> {
        let bytes = serde_json::to_vec(&self.core).map_err(io::Error::other)?;
        atomic_write_file(&self.local_dir, "index.json", &bytes)
    }

    fn cache_insert(&mut self, id: LayerId, obj: LayerObject) {
        if self.layer_cache.contains_key(&id) {
            self.lru_order.retain(|x| x != &id);
            self.lru_order.push_back(id.clone());
            self.layer_cache.insert(id, obj);
            return;
        }
        self.layer_cache.insert(id.clone(), obj);
        self.lru_order.push_back(id);
        while self.layer_cache.len() > self.max_cached_layers {
            if let Some(evicted) = self.lru_order.pop_front() {
                self.layer_cache.remove(&evicted);
            } else {
                break;
            }
        }
    }

    fn merge_remote_timeline(&mut self, remote: Timeline) -> Lsn {
        let dcl = remote.disk_consistent_lsn;
        if self.core.merge_s3_timeline(remote) {
            let _ = self.persist_local_index();
        }
        dcl
    }

    fn remove_uploaded_layers(&mut self, uploaded_ids: &BTreeSet<LayerId>) -> io::Result<()> {
        if uploaded_ids.is_empty() {
            return Ok(());
        }
        self.dirty_layers
            .retain(|obj| !uploaded_ids.contains(obj.id()));
        self.persist_local_index()
    }

    /// Return immutable S3 layer IDs needed for `(tid, target_lsn)` that are not in `layer_cache`.
    fn missing_layers_for(&self, tid: &str, target_lsn: Lsn) -> Vec<LayerId> {
        let mut needed: Vec<LayerId> = Vec::new();
        let mut cur = Some(tid.to_string());
        let mut cur_lsn = target_lsn;
        while let Some(t) = cur {
            let Some(tl) = self.core.timelines.get(&t) else {
                break;
            };
            let stop_img = tl
                .image_layers
                .iter()
                .rev()
                .find(|i| i.lsn <= cur_lsn && i.lsn > tl.fork_lsn);
            let floor_lsn = stop_img.map_or(tl.fork_lsn, |i| i.lsn);
            for d in tl.delta_layers.iter().rev() {
                if d.end_lsn <= floor_lsn {
                    break;
                }
                if d.start_lsn <= cur_lsn
                    && !self.layer_cache.contains_key(&d.id)
                    && !needed.contains(&d.id)
                {
                    needed.push(d.id.clone());
                }
            }
            if let Some(img) = stop_img {
                if !self.layer_cache.contains_key(&img.id) && !needed.contains(&img.id) {
                    needed.push(img.id.clone());
                }
                break;
            }
            cur_lsn = tl.fork_lsn;
            cur = tl.parent.clone();
        }
        needed
    }

    /// Reconstruct full serialized DO `State` bytes at `target_lsn` using cached + prefetched layers.
    fn read_state_at_lsn_cached(
        &self,
        tid: &str,
        target_lsn: Lsn,
        extra: &BTreeMap<LayerId, LayerObject>,
    ) -> io::Result<Vec<u8>> {
        if target_lsn == 0 {
            return Ok(Vec::new());
        }
        let lookup = |id: &str| self.layer_cache.get(id).or_else(|| extra.get(id));
        let p0 = self
            .core
            .get_page_at_lsn(tid, PageId::new(STATE_REL, 0), target_lsn, lookup)
            .map_err(io::Error::other)?;
        if p0.len() < 4 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "corrupt DO state header page (< 4 bytes)",
            ));
        }
        let total_len = u32::from_le_bytes(p0[..4].try_into().unwrap()) as usize;
        const MAX_DO_STATE_BYTES: usize = 64 * 1024 * 1024;
        if total_len > MAX_DO_STATE_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("corrupt DO state length {total_len} exceeds {MAX_DO_STATE_BYTES}"),
            ));
        }
        if total_len == 0 {
            return Ok(Vec::new());
        }
        let n_pages = state_page_count(total_len);
        let mut pages = Vec::with_capacity(n_pages as usize);
        pages.push(p0);
        for blkno in 1..n_pages {
            let p = self
                .core
                .get_page_at_lsn(tid, PageId::new(STATE_REL, blkno), target_lsn, lookup)
                .map_err(io::Error::other)?;
            pages.push(p);
        }
        decode_state_pages(&pages)
    }

    /// Evict a fully flushed, clean timeline from RAM (`O(active DOs)` memory bound).
    fn evict_dormant_timeline(&mut self, tid: &str) -> bool {
        let can_evict = self.core.timelines.get(tid).is_some_and(|tl| {
            tl.ephemeral.is_empty() && tl.last_record_lsn == tl.disk_consistent_lsn
        });
        if can_evict {
            self.core.timelines.remove(tid);
            let _ = self.persist_local_index();
            true
        } else {
            false
        }
    }

    /// Remove local timeline metadata/cache entries and return `(target, known_layer_ids)` for
    /// lock-free S3 deletion.
    fn take_timeline_for_delete(&mut self, tid: &str) -> (ArchiveTarget, Vec<String>) {
        let mut layer_ids: Vec<String> = Vec::new();
        if let Some(tl) = self.core.timelines.remove(tid) {
            for d in tl.delta_layers {
                layer_ids.push(d.id);
            }
            for i in tl.image_layers {
                layer_ids.push(i.id);
            }
        }
        for lid in &layer_ids {
            self.layer_cache.remove(lid);
        }
        self.dirty_layers
            .retain(|l| !layer_ids.contains(&l.id().to_string()));
        let _ = self.persist_local_index();
        (self.target.clone(), layer_ids)
    }
}

async fn s3_fetch_timeline(target: &ArchiveTarget, tid: &str) -> io::Result<Option<Timeline>> {
    let raw = match get_object(target, &DoPageServer::timeline_index_key(tid)).await {
        Ok(b) => b,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    let remote: Timeline =
        serde_json::from_slice(&raw).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    Ok(Some(remote))
}

async fn s3_fetch_layers(
    target: &ArchiveTarget,
    needed: &[LayerId],
) -> io::Result<BTreeMap<LayerId, LayerObject>> {
    let mut fetched = BTreeMap::new();
    for lid in needed {
        let raw = get_object(target, lid).await?;
        let obj: LayerObject = serde_json::from_slice(&raw)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        fetched.insert(lid.clone(), obj);
    }
    Ok(fetched)
}

async fn s3_upload_layers(
    target: &ArchiveTarget,
    batch: &[LayerObject],
) -> (BTreeSet<LayerId>, BTreeSet<String>, Option<io::Error>) {
    let mut uploaded_ids = BTreeSet::new();
    let mut touched_tids = BTreeSet::new();
    for obj in batch {
        let bytes = match serde_json::to_vec(obj) {
            Ok(b) => b,
            Err(e) => return (uploaded_ids, touched_tids, Some(io::Error::other(e))),
        };
        if let Err(e) = put_object(target, obj.id(), bytes).await {
            return (uploaded_ids, touched_tids, Some(e));
        }
        let tid = match obj {
            LayerObject::Delta(d) => d.timeline_id.clone(),
            LayerObject::Image(i) => i.timeline_id.clone(),
        };
        uploaded_ids.insert(obj.id().to_string());
        touched_tids.insert(tid);
    }
    (uploaded_ids, touched_tids, None)
}

async fn s3_publish_timeline_index(
    shards: &tokio::sync::Mutex<DoShardManager>,
    shard: ShardId,
    tid: &str,
    leader_term: u64,
) -> io::Result<Lsn> {
    let target = {
        let guard = shards.lock().await;
        let live = guard
            .shards
            .get(&shard)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "shard not found"))?;
        live.ps.target.clone()
    };
    let key = DoPageServer::timeline_index_key(tid);
    let remote_opt = s3_fetch_timeline(&target, tid).await?;

    let publish_payload: Option<(Vec<u8>, Lsn)> = {
        let mut guard = shards.lock().await;
        let live = guard
            .shards
            .get_mut(&shard)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "shard not found"))?;
        if let Some(remote) = remote_opt {
            if remote.leader_term > leader_term {
                live.ps.merge_remote_timeline(remote);
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    format!("deposed shard leader (term {leader_term}) refused S3 index overwrite"),
                ));
            }
            let local_dcl = live
                .ps
                .core
                .timelines
                .get(tid)
                .map_or(0, |tl| tl.disk_consistent_lsn);
            if local_dcl < remote.disk_consistent_lsn {
                let remote_dcl = live.ps.merge_remote_timeline(remote);
                return Ok(remote_dcl);
            }
            if let Some(tl) = live.ps.core.timelines.get_mut(tid) {
                tl.index_generation = tl
                    .index_generation
                    .max(remote.index_generation)
                    .saturating_add(1);
            }
        }
        let Some(tl) = live.ps.core.timelines.get_mut(tid) else {
            return Ok(0);
        };
        tl.leader_term = tl.leader_term.max(leader_term);
        let snap = tl.durable_snapshot();
        let bytes = serde_json::to_vec(&snap).map_err(io::Error::other)?;
        Some((bytes, snap.disk_consistent_lsn))
    };

    let Some((bytes, dcl)) = publish_payload else {
        return Ok(0);
    };
    put_object(&target, &key, bytes).await?;
    {
        let guard = shards.lock().await;
        if let Some(live) = guard.shards.get(&shard) {
            let _ = live.ps.persist_local_index();
        }
    }
    Ok(dcl)
}

struct LiveDoShard {
    group: ShardGroup,
    wal: DoShardWalStore,
    ps: DoPageServer,
    pending_proposals: BTreeMap<u64, oneshot::Sender<DoShardProposalResult>>,
    pending_reads: BTreeMap<u64, oneshot::Sender<Result<u64, String>>>,
    next_read_id: u64,
}

/// Manages all local Durable Object Multi-Raft storage shards & S3 PageServers on one Alakir node.
pub struct DoShardManager {
    node_id: NodeId,
    data_dir: PathBuf,
    max_cached_layers: usize,
    shards: BTreeMap<ShardId, LiveDoShard>,
}

impl DoShardManager {
    pub fn new(node_id: NodeId, data_dir: impl AsRef<Path>) -> Self {
        Self::with_cache_cap(node_id, data_dir, DEFAULT_MAX_CACHED_LAYERS)
    }

    pub fn with_cache_cap(
        node_id: NodeId,
        data_dir: impl AsRef<Path>,
        max_cached_layers: usize,
    ) -> Self {
        Self {
            node_id,
            data_dir: data_dir.as_ref().to_path_buf(),
            max_cached_layers: max_cached_layers.max(1),
            shards: BTreeMap::new(),
        }
    }

    fn shard_raft_cfg() -> RaftConfig {
        RaftConfig {
            heartbeat_interval: 2,
            election_timeout_min: 8,
            election_timeout_max: 16,
            max_entries_per_append: 128,
        }
    }

    pub fn default_archive_for(&self, shard_id: ShardId) -> ArchiveTarget {
        let dir = self
            .data_dir
            .join("do-s3")
            .join(format!("shard-{}", shard_id.0));
        ArchiveTarget::file(dir)
    }

    /// Reconcile local shard Raft groups & PageServers against `ClusterState::do_shards`.
    pub fn reconcile_shards(
        &mut self,
        specs: &BTreeMap<ShardId, DoShardSpec>,
        archive_for: impl Fn(ShardId) -> ArchiveTarget,
    ) {
        let live_ids: BTreeSet<ShardId> = specs
            .values()
            .filter(|s| s.members.contains(&self.node_id))
            .map(|s| s.id)
            .collect();
        self.shards.retain(|id, _| live_ids.contains(id));

        for spec in specs.values() {
            if !spec.members.contains(&self.node_id) || self.shards.contains_key(&spec.id) {
                continue;
            }
            let voters: BTreeSet<NodeId> = spec.members.iter().copied().collect();
            let shard_dir = self
                .data_dir
                .join("do-shards")
                .join(format!("shard-{}", spec.id.0));
            let ps_dir = shard_dir.join("pageserver");
            let wal_dir = shard_dir.join("wal");

            let Ok((wal, loaded)) = DoShardWalStore::open(&wal_dir) else {
                continue;
            };
            let Ok(ps) = DoPageServer::open(ps_dir, archive_for(spec.id), self.max_cached_layers)
            else {
                continue;
            };
            let seed = self.node_id.0.wrapping_mul(0x9E37_79B9)
                ^ ((spec.id.0 as u64).wrapping_add(1).wrapping_mul(0xBF58_476D));
            let has_persisted = loaded.snapshot.is_some()
                || !loaded.entries.is_empty()
                || loaded.hard_state.current_term > 0;
            let group = if has_persisted {
                ShardGroup::from_persisted(
                    spec.id,
                    self.node_id,
                    Self::shard_raft_cfg(),
                    MembershipConfig::new(voters),
                    ShardPersisted {
                        hard_state: loaded.hard_state,
                        snapshot: loaded.snapshot,
                        entries: loaded.entries,
                    },
                    seed,
                )
            } else {
                ShardGroup::new(spec.id, self.node_id, voters, Self::shard_raft_cfg(), seed)
            };

            self.shards.insert(
                spec.id,
                LiveDoShard {
                    group,
                    wal,
                    ps,
                    pending_proposals: BTreeMap::new(),
                    pending_reads: BTreeMap::new(),
                    next_read_id: 1,
                },
            );
        }
    }

    /// Reconcile dynamic Multi-Raft membership for existing shards when `DoShardSpec.members`
    /// grows or replaces a node (e.g., as a 3-node cluster finishes joining or heals a dead node).
    pub fn reconcile_membership(
        &mut self,
        specs: &BTreeMap<ShardId, DoShardSpec>,
        transport: &PeerTransport,
    ) {
        let mut changes: Vec<(ShardId, ConfigChange)> = Vec::new();
        for (sid, spec) in specs {
            let Some(live) = self.shards.get(sid) else {
                continue;
            };
            if !live.group.is_leader()
                || !live.group.can_serve_linearizable_read()
                || live.group.raft.has_pending_config_change()
            {
                continue;
            }
            let desired: BTreeSet<NodeId> = spec.members.iter().copied().collect();
            let current = &live.group.raft.config().voters;
            if let Some(&add_id) = desired.difference(current).next() {
                changes.push((*sid, ConfigChange::AddVoter(add_id)));
            } else if let Some(&rem_id) = current.difference(&desired).next() {
                changes.push((*sid, ConfigChange::RemoveMember(rem_id)));
            }
        }
        for (sid, change) in changes {
            self.step_shard(sid, RaftEvent::ProposeConfig(change), transport);
        }
    }

    pub fn has_shard(&self, shard: ShardId) -> bool {
        self.shards.contains_key(&shard)
    }

    pub fn shard_leader(&self, shard: ShardId) -> Option<NodeId> {
        self.shards.get(&shard).and_then(|s| s.group.leader_id())
    }

    pub fn is_shard_leader(&self, shard: ShardId) -> bool {
        self.shards
            .get(&shard)
            .is_some_and(|s| s.group.can_serve_linearizable_read())
    }

    pub fn shard_state(&self, shard: ShardId) -> Option<&ShardState> {
        self.shards.get(&shard).map(|s| &s.group.state)
    }

    pub fn local_leader_shards(&self) -> Vec<ShardId> {
        self.shards
            .iter()
            .filter(|(_, s)| s.group.can_serve_linearizable_read())
            .map(|(id, _)| *id)
            .collect()
    }

    /// Collect all CAS digests referenced by spilled `inbox`/`outbox` payloads across local shards.
    pub fn all_cas_roots(&self) -> BTreeSet<CasDigest> {
        let mut roots = BTreeSet::new();
        for s in self.shards.values() {
            roots.extend(s.group.state.cas_roots());
        }
        roots
    }

    /// Return aggregated S3 layer cache utilization across all local DO Shard PageServers.
    pub fn layer_cache_usage(&self) -> crate::api::CacheUsage {
        let used: usize = self.shards.values().map(|s| s.ps.layer_cache.len()).sum();
        let cap: usize = if self.shards.is_empty() {
            self.max_cached_layers
        } else {
            self.shards.len().saturating_mul(self.max_cached_layers)
        };
        crate::api::CacheUsage::new(used as u64, cap as u64, used, "layers")
    }

    /// Drive one 50ms Raft tick across all local DO storage shards.
    pub fn tick_all(&mut self, transport: &PeerTransport) {
        let ids: Vec<ShardId> = self.shards.keys().copied().collect();
        for id in ids {
            self.step_shard(id, RaftEvent::Tick, transport);
        }
    }

    /// Handle an inbound `PeerFrame::DoShardRaft` message.
    pub fn on_raft_message(
        &mut self,
        shard: ShardId,
        from: NodeId,
        msg: RaftMsg<ShardCmd, ShardState>,
        transport: &PeerTransport,
    ) {
        if self.shards.contains_key(&shard) {
            self.step_shard(shard, RaftEvent::Message { from, msg }, transport);
        }
    }

    /// Propose a single `ShardCmd` on the local shard leader.
    #[allow(clippy::result_large_err)]
    pub fn propose(
        &mut self,
        shard: ShardId,
        cmd: ShardCmd,
        transport: &PeerTransport,
    ) -> Result<oneshot::Receiver<DoShardProposalResult>, DoShardProposalResult> {
        let mut rxs = self.propose_batch(shard, vec![cmd], transport)?;
        Ok(rxs.pop().unwrap())
    }

    /// Group-commit a batch of `ShardCmd`s on the local shard leader using a single WAL `fsync`
    /// and coalesced Raft `AppendEntries`.
    #[allow(clippy::result_large_err)]
    pub fn propose_batch(
        &mut self,
        shard: ShardId,
        cmds: Vec<ShardCmd>,
        transport: &PeerTransport,
    ) -> Result<Vec<oneshot::Receiver<DoShardProposalResult>>, DoShardProposalResult> {
        if cmds.is_empty() {
            return Ok(Vec::new());
        }
        let Some(live) = self.shards.get_mut(&shard) else {
            return Err(DoShardProposalResult::Error(format!(
                "do shard {} not hosted on node {}",
                shard.0, self.node_id.0
            )));
        };
        if !live.group.is_leader() {
            return Err(DoShardProposalResult::NotLeader {
                leader_id: live.group.leader_id(),
            });
        }

        let mut rxs = Vec::with_capacity(cmds.len());
        let mut all_persist: Vec<PersistEffect<ShardCmd, ShardState>> = Vec::new();
        let mut all_sends: Vec<(NodeId, RaftMsg<ShardCmd, ShardState>)> = Vec::new();
        let mut all_outcomes: Vec<(u64, ShardOutcome)> = Vec::new();
        let mut all_wal = Vec::new();
        let mut all_reads = Vec::new();

        for cmd in cmds {
            match live.group.propose(cmd) {
                Ok(out) => {
                    let (tx, rx) = oneshot::channel();
                    if let Some(idx) = out.proposed_raft_index {
                        live.pending_proposals.insert(idx, tx);
                    } else {
                        let _ = tx.send(DoShardProposalResult::Error(
                            "proposal did not assign raft index".into(),
                        ));
                    }
                    rxs.push(rx);
                    for eff in out.effects {
                        match eff {
                            RaftEffect::Persist(p) => all_persist.push(p),
                            RaftEffect::Send { to, msg } => all_sends.push((to, msg)),
                            _ => {}
                        }
                    }
                    all_outcomes.extend(out.outcomes);
                    all_wal.extend(out.newly_committed_wal);
                    all_reads.extend(out.ready_reads);
                }
                Err(e) => {
                    return Err(DoShardProposalResult::Error(e.to_string()));
                }
            }
        }

        // Single group-committed fsync for the entire batch BEFORE sending any Raft RPC!
        if !all_persist.is_empty()
            && let Err(e) = live.wal.apply_batch(&all_persist)
        {
            eprintln!("alakir: do-shard {} WAL group-commit error: {e}", shard.0);
        }

        // Coalesce sends: keep the latest AppendEntries per peer (which already carries the whole suffix).
        let mut latest_ae: BTreeMap<NodeId, RaftMsg<ShardCmd, ShardState>> = BTreeMap::new();
        let mut other_sends: Vec<(NodeId, RaftMsg<ShardCmd, ShardState>)> = Vec::new();
        for (to, msg) in all_sends {
            if matches!(msg, RaftMsg::AppendReq(_)) {
                latest_ae.insert(to, msg);
            } else {
                other_sends.push((to, msg));
            }
        }
        for (to, msg) in other_sends.into_iter().chain(latest_ae) {
            transport.send(
                to,
                &PeerFrame::DoShardRaft {
                    shard,
                    from: self.node_id,
                    msg: Box::new(msg),
                },
            );
        }

        self.apply_outcomes_and_wal(shard, all_outcomes, all_wal, all_reads);
        Ok(rxs)
    }

    /// Request a linearizable Raft `ReadIndex` barrier on the local shard leader.
    #[allow(clippy::type_complexity)]
    pub fn read_index(
        &mut self,
        shard: ShardId,
        transport: &PeerTransport,
    ) -> Result<oneshot::Receiver<Result<u64, String>>, (Option<NodeId>, String)> {
        let Some(live) = self.shards.get_mut(&shard) else {
            return Err((None, format!("do shard {} not found", shard.0)));
        };
        if !live.group.is_leader() {
            return Err((live.group.leader_id(), "not shard raft leader".into()));
        }
        if !live.group.can_serve_linearizable_read() {
            return Err((
                Some(self.node_id),
                "shard leader not yet ready for linearizable read".into(),
            ));
        }
        let read_id = live.next_read_id;
        live.next_read_id = live.next_read_id.saturating_add(1);
        let (tx, rx) = oneshot::channel();
        match live.group.read_index(read_id) {
            Ok(out) => {
                live.pending_reads.insert(read_id, tx);
                self.finish_step(shard, out, transport);
                Ok(rx)
            }
            Err(e) => Err((live.group.leader_id(), e.to_string())),
        }
    }

    fn step_shard(
        &mut self,
        shard: ShardId,
        event: RaftEvent<ShardCmd, ShardState>,
        transport: &PeerTransport,
    ) {
        let Some(live) = self.shards.get_mut(&shard) else {
            return;
        };
        let out = live.group.step(event);
        self.finish_step(shard, out, transport);
    }

    fn finish_step(
        &mut self,
        shard: ShardId,
        out: alakir_core::do_shard::ShardStepOut,
        transport: &PeerTransport,
    ) {
        let my_id = self.node_id;
        if let Some(live) = self.shards.get_mut(&shard) {
            let mut persists = Vec::new();
            let mut sends = Vec::new();
            for eff in out.effects {
                match eff {
                    RaftEffect::Persist(p) => persists.push(p),
                    RaftEffect::Send { to, msg } => sends.push((to, msg)),
                    _ => {}
                }
            }
            if !persists.is_empty()
                && let Err(e) = live.wal.apply_batch(&persists)
            {
                eprintln!("alakir: do-shard {} WAL persist error: {e}", shard.0);
            }
            for (to, msg) in sends {
                transport.send(
                    to,
                    &PeerFrame::DoShardRaft {
                        shard,
                        from: my_id,
                        msg: Box::new(msg),
                    },
                );
            }
        }
        self.apply_outcomes_and_wal(
            shard,
            out.outcomes,
            out.newly_committed_wal,
            out.ready_reads,
        );
    }

    fn apply_outcomes_and_wal(
        &mut self,
        shard: ShardId,
        outcomes: Vec<(u64, ShardOutcome)>,
        newly_committed_wal: Vec<(ObjectKey, alakir_core::safekeeper::CommittedWalEntry)>,
        ready_reads: Vec<(u64, u64)>,
    ) {
        let Some(live) = self.shards.get_mut(&shard) else {
            return;
        };
        // Feed committed WAL entries into `DoPageServer` BEFORE resolving proposal waiters
        // so any caller reading immediately after a commit ack always sees the committed state!
        let allow_auto_flush = live.group.is_leader();
        for (key, committed) in newly_committed_wal {
            let tid = key.timeline_id();
            if !live.ps.core.timelines.contains_key(&tid) {
                if committed.lsn != 1 {
                    // Post-eviction / post-snapshot entry: leave timeline absent so `read_state`
                    // / `flush_shard_to_s3` loads the durable S3 baseline first instead of
                    // creating a hollow `dcl=0` timeline that masks missing S3 layers!
                    continue;
                }
                let _ = live.ps.core.create_root_timeline(&tid);
            }
            if let Ok(Some(layer)) =
                live.ps
                    .core
                    .ingest_wal_with_flush(&tid, &committed, allow_auto_flush)
            {
                live.ps.cache_insert(layer.id().to_string(), layer.clone());
                live.ps.dirty_layers.push(layer);
            }
        }

        for (idx, outcome) in outcomes {
            if let ShardOutcome::Evicted { key, evicted: true } = &outcome {
                // Evict dormant timeline on ALL replicas (not just leader!) so followers also
                // maintain O(active DOs) RAM and never serve stale pre-eviction timelines!
                let _ = live.ps.evict_dormant_timeline(&key.timeline_id());
            }
            if let Some(waiter) = live.pending_proposals.remove(&idx) {
                let _ = waiter.send(DoShardProposalResult::Applied(outcome));
            }
        }
        for (read_id, applied_idx) in ready_reads {
            if let Some(waiter) = live.pending_reads.remove(&read_id) {
                let _ = waiter.send(Ok(applied_idx));
            }
        }
        if !live.group.is_leader() {
            let leader = live.group.leader_id();
            if !live.pending_proposals.is_empty() {
                let pending = std::mem::take(&mut live.pending_proposals);
                for (_, w) in pending {
                    let _ = w.send(DoShardProposalResult::NotLeader { leader_id: leader });
                }
            }
            if !live.pending_reads.is_empty() {
                let pending = std::mem::take(&mut live.pending_reads);
                for (_, w) in pending {
                    let _ = w.send(Err("lost shard leadership".into()));
                }
            }
        }
    }

    /// Look up the durable S3 `disk_consistent_lsn` for a cold/evicted DO before issuing `Claim`
    /// without holding the `DoShardManager` mutex across S3 network I/O.
    pub async fn fetch_s3_lsn(
        shards: &tokio::sync::Mutex<Self>,
        shard: ShardId,
        key: &ObjectKey,
    ) -> io::Result<Option<Lsn>> {
        let tid = key.timeline_id();
        let target = {
            let guard = shards.lock().await;
            let live = guard
                .shards
                .get(&shard)
                .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "shard not found"))?;
            if let Some(meta) = live.group.state.objects.get(key) {
                return Ok(Some(meta.committed_lsn));
            }
            live.ps.target.clone()
        };
        let Some(remote) = s3_fetch_timeline(&target, &tid).await? else {
            return Ok(None);
        };
        let mut guard = shards.lock().await;
        let dcl = if let Some(live) = guard.shards.get_mut(&shard) {
            live.ps.merge_remote_timeline(remote)
        } else {
            remote.disk_consistent_lsn
        };
        Ok(Some(dcl))
    }

    /// Read exact serialized DO `State` bytes at `lsn` (defaulting to current `committed_lsn`),
    /// seamlessly reloading evicted timelines from S3 and replaying any unflushed local WAL tail
    /// without ever holding the `DoShardManager` mutex across S3 network I/O.
    pub async fn read_state(
        shards: &tokio::sync::Mutex<Self>,
        shard: ShardId,
        key: &ObjectKey,
        lsn: Option<Lsn>,
    ) -> io::Result<(Lsn, Vec<u8>)> {
        let tid = key.timeline_id();
        let refresh_target: Option<ArchiveTarget> = {
            let guard = shards.lock().await;
            let live = guard
                .shards
                .get(&shard)
                .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "shard not found"))?;
            let (sk_committed, sk_flushed) = live
                .group
                .state
                .objects
                .get(key)
                .map_or((0, 0), |m| (m.committed_lsn, m.flushed_to_s3_lsn));
            let local_last = live
                .ps
                .core
                .timelines
                .get(&tid)
                .map_or(0, |t| t.last_record_lsn);
            let local_dcl = live
                .ps
                .core
                .timelines
                .get(&tid)
                .map_or(0, |t| t.disk_consistent_lsn);
            let missing_obj = !live.group.state.objects.contains_key(key);
            let missing_tl = !live.ps.core.timelines.contains_key(&tid);
            let tail = live.group.wal_since(key, local_last);
            let has_gap = tail
                .first()
                .is_some_and(|e| e.lsn > local_last.saturating_add(1))
                || (sk_committed > local_last && tail.is_empty());
            if missing_obj
                || missing_tl
                || local_dcl < sk_flushed
                || has_gap
                || lsn.is_some_and(|t| t > local_last)
            {
                Some(live.ps.target.clone())
            } else {
                None
            }
        };

        let remote_opt = if let Some(target) = refresh_target {
            s3_fetch_timeline(&target, &tid).await?
        } else {
            None
        };

        let (target, target_lsn, needed) = {
            let mut guard = shards.lock().await;
            let live = guard
                .shards
                .get_mut(&shard)
                .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "shard not found"))?;
            if let Some(remote) = remote_opt {
                live.ps.merge_remote_timeline(remote);
            }
            let sk_committed = live
                .group
                .state
                .objects
                .get(key)
                .map_or(0, |m| m.committed_lsn);
            // Replay any contiguous committed WAL tail on top of S3 layers.
            let ps_last = live
                .ps
                .core
                .timelines
                .get(&tid)
                .map_or(0, |t| t.last_record_lsn);
            let replay = live.group.wal_since(key, ps_last);
            if !replay.is_empty() {
                if !live.ps.core.timelines.contains_key(&tid) && replay[0].lsn == 1 {
                    let _ = live.ps.core.create_root_timeline(&tid);
                }
                if live.ps.core.timelines.contains_key(&tid) {
                    for c in &replay {
                        let _ = live.ps.core.ingest_wal_with_flush(&tid, c, false);
                    }
                }
            }
            let available = live
                .ps
                .core
                .timelines
                .get(&tid)
                .map_or(0, |t| t.last_record_lsn);
            let target_lsn = lsn.unwrap_or(available.max(sk_committed));
            if target_lsn == 0 {
                return Ok((0, Vec::new()));
            }
            if target_lsn > available {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    format!("timeline {tid} only has LSN {available} locally, need {target_lsn}"),
                ));
            }
            let needed = live.ps.missing_layers_for(&tid, target_lsn);
            if needed.is_empty() {
                let empty = BTreeMap::new();
                let bytes = live.ps.read_state_at_lsn_cached(&tid, target_lsn, &empty)?;
                return Ok((target_lsn, bytes));
            }
            (live.ps.target.clone(), target_lsn, needed)
        };

        let fetched = s3_fetch_layers(&target, &needed).await?;
        let mut guard = shards.lock().await;
        let live = guard
            .shards
            .get_mut(&shard)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "shard not found"))?;
        for (lid, obj) in &fetched {
            live.ps.cache_insert(lid.clone(), obj.clone());
        }
        let bytes = live
            .ps
            .read_state_at_lsn_cached(&tid, target_lsn, &fetched)?;
        Ok((target_lsn, bytes))
    }

    /// Flush all dirty ephemeral layers in `shard` to S3, compact delta chains into `ImageLayer`s
    /// when over threshold, publish timeline indexes, and return `(ObjectKey, flushed_lsn)` pairs
    /// for the caller to propose `ShardCmd::AdvanceS3Horizon` — without ever holding the
    /// `DoShardManager` mutex across S3 network I/O.
    pub async fn flush_shard_to_s3(
        shards: &tokio::sync::Mutex<Self>,
        shard: ShardId,
    ) -> io::Result<Vec<(ObjectKey, Lsn)>> {
        let (target, term, refresh_tids) = {
            let guard = shards.lock().await;
            let live = guard
                .shards
                .get(&shard)
                .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "shard not found"))?;
            if !live.group.can_serve_linearizable_read() {
                return Ok(Vec::new());
            }
            let term = live.group.raft.current_term();
            let mut refresh_tids = Vec::new();
            for (key, meta) in &live.group.state.objects {
                let tid = key.timeline_id();
                let (local_last, local_dcl, missing_tl) = match live.ps.core.timelines.get(&tid) {
                    Some(t) => (t.last_record_lsn, t.disk_consistent_lsn, false),
                    None => (0, 0, true),
                };
                let tail = live.group.wal_since(key, local_last);
                let has_gap = tail
                    .first()
                    .is_some_and(|e| e.lsn > local_last.saturating_add(1))
                    || (meta.committed_lsn > local_last && tail.is_empty());
                if (meta.flushed_to_s3_lsn > 0
                    && (missing_tl || local_dcl < meta.flushed_to_s3_lsn))
                    || has_gap
                {
                    refresh_tids.push(tid);
                }
            }
            (live.ps.target.clone(), term, refresh_tids)
        };

        let mut fetched_timelines = Vec::new();
        for tid in refresh_tids {
            if let Some(remote) = s3_fetch_timeline(&target, &tid).await? {
                fetched_timelines.push(remote);
            }
        }

        let (tids, mut flushed_tids, dirty_batch) = {
            let mut guard = shards.lock().await;
            let live = guard
                .shards
                .get_mut(&shard)
                .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "shard not found"))?;
            if !live.group.can_serve_linearizable_read() {
                return Ok(Vec::new());
            }
            for remote in fetched_timelines {
                live.ps.merge_remote_timeline(remote);
            }
            let active_keys: Vec<ObjectKey> = live.group.state.objects.keys().cloned().collect();
            for key in &active_keys {
                let tid = key.timeline_id();
                let ps_last = live
                    .ps
                    .core
                    .timelines
                    .get(&tid)
                    .map_or(0, |t| t.last_record_lsn);
                let replay = live.group.wal_since(key, ps_last);
                if !replay.is_empty() {
                    if !live.ps.core.timelines.contains_key(&tid) {
                        let _ = live.ps.core.create_root_timeline(&tid);
                    }
                    for c in &replay {
                        let _ = live.ps.core.ingest_wal_with_flush(&tid, c, false);
                    }
                }
            }
            let tids: Vec<String> = live.ps.core.timelines.keys().cloned().collect();
            let mut flushed_tids = BTreeSet::new();
            for tid in &tids {
                if let Ok(Some(delta)) = live.ps.core.flush_ephemeral(tid) {
                    live.ps.cache_insert(delta.id().to_string(), delta.clone());
                    live.ps.dirty_layers.push(delta);
                    flushed_tids.insert(tid.clone());
                }
            }
            let batch = live.ps.dirty_layers.clone();
            (tids, flushed_tids, batch)
        };

        let (uploaded_ids, uploaded_tids, upload_err) =
            s3_upload_layers(&target, &dirty_batch).await;
        flushed_tids.extend(uploaded_tids);
        {
            let mut guard = shards.lock().await;
            if let Some(live) = guard.shards.get_mut(&shard) {
                let _ = live.ps.remove_uploaded_layers(&uploaded_ids);
            }
        }
        if let Some(e) = upload_err {
            return Err(e);
        }

        // Determine timelines needing delta->image compaction and prefetch missing layers lock-free.
        let compact_plan: Vec<(String, Vec<LayerId>)> = {
            let guard = shards.lock().await;
            let Some(live) = guard.shards.get(&shard) else {
                return Ok(Vec::new());
            };
            let mut plan = Vec::new();
            for tid in &tids {
                if let Some(tl) = live.ps.core.timelines.get(tid)
                    && tl.deltas_since_last_image()
                        >= live.ps.core.config.compaction_delta_threshold
                {
                    let needed = live.ps.missing_layers_for(tid, tl.disk_consistent_lsn);
                    plan.push((tid.clone(), needed));
                }
            }
            plan
        };

        let mut all_needed: Vec<LayerId> = Vec::new();
        for (_, needed) in &compact_plan {
            for lid in needed {
                if !all_needed.contains(lid) {
                    all_needed.push(lid.clone());
                }
            }
        }
        let prefetched = if all_needed.is_empty() {
            BTreeMap::new()
        } else {
            s3_fetch_layers(&target, &all_needed).await?
        };

        let img_batch: Vec<LayerObject> = if compact_plan.is_empty() {
            Vec::new()
        } else {
            let mut guard = shards.lock().await;
            let Some(live) = guard.shards.get_mut(&shard) else {
                return Ok(Vec::new());
            };
            for (lid, obj) in &prefetched {
                live.ps.cache_insert(lid.clone(), obj.clone());
            }
            let mut imgs = Vec::new();
            for (tid, _) in &compact_plan {
                let cache = &live.ps.layer_cache;
                if let Ok(Some(img)) = live
                    .ps
                    .core
                    .compact_timeline(tid, |id| cache.get(id).or_else(|| prefetched.get(id)))
                {
                    live.ps.cache_insert(img.id().to_string(), img.clone());
                    live.ps.dirty_layers.push(img.clone());
                    imgs.push(img);
                    flushed_tids.insert(tid.clone());
                }
            }
            imgs
        };

        if !img_batch.is_empty() {
            let (uploaded_ids2, uploaded_tids2, upload_err2) =
                s3_upload_layers(&target, &img_batch).await;
            flushed_tids.extend(uploaded_tids2);
            {
                let mut guard = shards.lock().await;
                if let Some(live) = guard.shards.get_mut(&shard) {
                    let _ = live.ps.remove_uploaded_layers(&uploaded_ids2);
                }
            }
            if let Some(e) = upload_err2 {
                return Err(e);
            }
        }

        let mut horizons = Vec::new();
        for tid in flushed_tids {
            let dcl = s3_publish_timeline_index(shards, shard, &tid, term).await?;
            if let Some(key) = ObjectKey::parse_str(&tid) {
                horizons.push((key, dcl));
            }
        }
        Ok(horizons)
    }

    /// Force-flush a single DO timeline to S3 and publish its index (used prior to `EvictDormant`)
    /// without ever holding the `DoShardManager` mutex across S3 network I/O.
    pub async fn flush_object_to_s3(
        shards: &tokio::sync::Mutex<Self>,
        shard: ShardId,
        key: &ObjectKey,
    ) -> io::Result<Lsn> {
        let tid = key.timeline_id();
        let (target, term, needs_refresh) = {
            let guard = shards.lock().await;
            let live = guard
                .shards
                .get(&shard)
                .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "shard not found"))?;
            if !live.group.can_serve_linearizable_read() {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "shard leader not yet ready for flush",
                ));
            }
            let term = live.group.raft.current_term();
            let (sk_committed, sk_flushed) = live
                .group
                .state
                .objects
                .get(key)
                .map_or((0, 0), |m| (m.committed_lsn, m.flushed_to_s3_lsn));
            let (local_last, local_dcl, missing_tl) = match live.ps.core.timelines.get(&tid) {
                Some(t) => (t.last_record_lsn, t.disk_consistent_lsn, false),
                None => (0, 0, true),
            };
            let init_tail = live.group.wal_since(key, local_last);
            let has_gap = init_tail
                .first()
                .is_some_and(|e| e.lsn > local_last.saturating_add(1))
                || (sk_committed > local_last && init_tail.is_empty());
            let needs_refresh =
                (sk_flushed > 0 && (missing_tl || local_dcl < sk_flushed)) || has_gap;
            (live.ps.target.clone(), term, needs_refresh)
        };

        let remote_opt = if needs_refresh {
            s3_fetch_timeline(&target, &tid).await?
        } else {
            None
        };

        let dirty_batch = {
            let mut guard = shards.lock().await;
            let live = guard
                .shards
                .get_mut(&shard)
                .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "shard not found"))?;
            if let Some(remote) = remote_opt {
                live.ps.merge_remote_timeline(remote);
            }
            let ps_last = live
                .ps
                .core
                .timelines
                .get(&tid)
                .map_or(0, |t| t.last_record_lsn);
            let tail = live.group.wal_since(key, ps_last);
            if !tail.is_empty() {
                if !live.ps.core.timelines.contains_key(&tid) {
                    let _ = live.ps.core.create_root_timeline(&tid);
                }
                for c in &tail {
                    let _ = live.ps.core.ingest_wal_with_flush(&tid, c, false);
                }
            }
            if let Ok(Some(delta)) = live.ps.core.flush_ephemeral(&tid) {
                live.ps.cache_insert(delta.id().to_string(), delta.clone());
                live.ps.dirty_layers.push(delta);
            }
            live.ps.dirty_layers.clone()
        };

        let (uploaded_ids, _, upload_err) = s3_upload_layers(&target, &dirty_batch).await;
        {
            let mut guard = shards.lock().await;
            if let Some(live) = guard.shards.get_mut(&shard) {
                let _ = live.ps.remove_uploaded_layers(&uploaded_ids);
            }
        }
        if let Some(e) = upload_err {
            return Err(e);
        }
        s3_publish_timeline_index(shards, shard, &tid, term).await
    }

    /// Evict a dormant timeline from the shard's in-memory `PageServerCore` (after S3 flush).
    pub fn evict_local_timeline(&mut self, shard: ShardId, key: &ObjectKey) -> bool {
        let Some(live) = self.shards.get_mut(&shard) else {
            return false;
        };
        live.ps.evict_dormant_timeline(&key.timeline_id())
    }

    /// Permanently delete a destroyed DO's timeline from RAM and S3 without holding the
    /// `DoShardManager` mutex across S3 network I/O.
    pub async fn delete_object_timeline(
        shards: &tokio::sync::Mutex<Self>,
        shard: ShardId,
        key: &ObjectKey,
    ) -> io::Result<()> {
        let tid = key.timeline_id();
        let Some((target, mut layer_ids)) = ({
            let mut guard = shards.lock().await;
            guard
                .shards
                .get_mut(&shard)
                .map(|live| live.ps.take_timeline_for_delete(&tid))
        }) else {
            return Ok(());
        };
        let idx_name = DoPageServer::timeline_index_key(&tid);
        if let Ok(Some(idx)) = s3_fetch_timeline(&target, &tid).await {
            for d in idx.delta_layers {
                if !layer_ids.contains(&d.id) {
                    layer_ids.push(d.id);
                }
            }
            for i in idx.image_layers {
                if !layer_ids.contains(&i.id) {
                    layer_ids.push(i.id);
                }
            }
        }
        for lid in &layer_ids {
            let _ = delete_object(&target, lid).await;
        }
        let _ = delete_object(&target, &idx_name).await;
        Ok(())
    }

    /// Run `ShardGroup::compact_flushed()` on `shard` and persist the resulting Raft snapshot.
    pub fn compact_shard_wal(&mut self, shard: ShardId) -> bool {
        let Some(live) = self.shards.get_mut(&shard) else {
            return false;
        };
        let Some(effects) = live.group.compact_flushed() else {
            return false;
        };
        let persists: Vec<_> = effects
            .into_iter()
            .filter_map(|e| match e {
                RaftEffect::Persist(p) => Some(p),
                _ => None,
            })
            .collect();
        if !persists.is_empty()
            && let Err(e) = live.wal.apply_batch(&persists)
        {
            eprintln!("alakir: do-shard {} compaction persist error: {e}", shard.0);
            return false;
        }
        true
    }

    /// Return structured observability snapshots for every shard hosted on this node.
    pub fn shard_statuses(&self) -> Vec<DoShardStatus> {
        self.shards
            .iter()
            .map(|(&shard_id, live)| {
                let objects = live
                    .group
                    .state
                    .objects
                    .iter()
                    .map(|(k, m)| DoObjectStatus {
                        key: k.clone(),
                        owner: m.owner,
                        fence_token: m.fence_token,
                        lease_expires_at_ms: m.lease_expires_at_ms,
                        committed_lsn: m.committed_lsn,
                        flushed_to_s3_lsn: m.flushed_to_s3_lsn,
                        inbox_len: m.inbox.len(),
                        outbox_len: m.outbox.len(),
                        alarms_len: m.alarms.len(),
                    })
                    .collect();
                DoShardStatus {
                    shard_id,
                    leader: live.group.leader_id(),
                    is_leader: live.group.can_serve_linearizable_read(),
                    term: live.group.raft.current_term(),
                    next_fence_token: live.group.state.next_fence_token,
                    active_objects: live.group.state.objects.len(),
                    cached_timelines: live.ps.core.timelines.len(),
                    cached_layers: live.ps.layer_cache.len(),
                    max_cached_layers: live.ps.max_cached_layers,
                    buffered_wal: live.group.buffered_wal_len(),
                    objects,
                }
            })
            .collect()
    }
}
