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
use alakir_core::pack::{
    ManifestMergeOutcome, PackRef, SHARD_MANIFEST_KEY, ShardManifest, encode_pack,
};
use alakir_core::pageserver::{LayerId, LayerObject, PageServerConfig, PageServerCore, Timeline};
use alakir_core::raft::{
    ConfigChange, MembershipConfig, PersistEffect, RaftConfig, RaftEffect, RaftEvent, RaftMsg,
};
use alakir_core::safekeeper::{Lsn, PAGE_SIZE, PageId, WalRecord};
use alakir_core::types::{CasDigest, DoShardSpec, NodeId, ShardId};
use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;

use crate::neon::{decode_layer_object, encode_layer_object};
use crate::peer::{PeerFrame, PeerTransport};
use crate::pg_archive::{ArchiveTarget, delete_object, get_object, get_object_range, put_object};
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

/// Filter & pagination parameters for `GET /v1/do/objects`.
#[derive(Debug, Clone, Default)]
pub struct DoObjectQuery {
    pub worker: Option<String>,
    pub class: Option<String>,
    pub q: Option<String>,
    pub state: Option<String>,
    pub offset: usize,
    pub limit: usize,
}

/// One row returned by the paginated `GET /v1/do/objects` endpoint (active or hibernated on S3).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DoObjectListItem {
    pub shard_id: ShardId,
    pub key: ObjectKey,
    pub worker: String,
    pub class: String,
    pub id: String,
    pub owner: Option<NodeId>,
    pub committed_lsn: Lsn,
    pub flushed_to_s3_lsn: Lsn,
    pub inbox_len: usize,
    pub outbox_len: usize,
    pub alarms_len: usize,
    pub hibernated: bool,
}

/// Paginated response for `GET /v1/do/objects` (keeps `GET /v1/do/shards` strictly O(active DOs)).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DoObjectsPage {
    pub total_all: usize,
    pub total: usize,
    pub active_count: usize,
    pub hibernated_count: usize,
    pub alarms_count: usize,
    pub classes: Vec<String>,
    pub offset: usize,
    pub limit: usize,
    pub items: Vec<DoObjectListItem>,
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
    #[serde(default)]
    pub hibernated_count: usize,
    pub cached_timelines: usize,
    pub cached_layers: usize,
    pub max_cached_layers: usize,
    pub buffered_wal: usize,
    #[serde(default)]
    pub packed_layers: usize,
    #[serde(default)]
    pub pack_files: usize,
    #[serde(default)]
    pub pack_bytes: u64,
    #[serde(default)]
    pub s3_manifest_gen: u64,
    pub objects: Vec<DoObjectStatus>,
}

/// Bounded-LRU S3 PageServer scoped to one Durable Object storage shard.
struct DoPageServer {
    core: PageServerCore,
    manifest: ShardManifest,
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
        let manifest_path = local_dir.join(SHARD_MANIFEST_KEY);
        let manifest = if manifest_path.is_file() {
            let raw = fs::read(&manifest_path)?;
            serde_json::from_slice(&raw).unwrap_or_default()
        } else {
            ShardManifest::new()
        };
        Ok(Self {
            core,
            manifest,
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
        atomic_write_file(&self.local_dir, "index.json", &bytes)?;
        let mbytes = serde_json::to_vec(&self.manifest).map_err(io::Error::other)?;
        atomic_write_file(&self.local_dir, SHARD_MANIFEST_KEY, &mbytes)
    }

    fn adopt_remote_manifest(
        &mut self,
        remote: &ShardManifest,
        my_term: u64,
    ) -> ManifestMergeOutcome {
        let outcome = self.manifest.merge_remote(remote, my_term);
        let active_tids: Vec<String> = self.core.timelines.keys().cloned().collect();
        let mut any_merged = outcome != ManifestMergeOutcome::KeptLocal;
        for tid in active_tids {
            if let Some(tl) = self.manifest.timelines.get(&tid)
                && self.core.merge_s3_timeline(tl.clone())
            {
                any_merged = true;
            }
        }
        if any_merged {
            // Drop any stale dirty layers already superseded by the adopted S3 manifest.
            let manifest = &self.manifest;
            self.dirty_layers.retain(|obj| {
                let (tid, end_lsn) = match obj {
                    LayerObject::Delta(d) => (&d.timeline_id, d.end_lsn),
                    LayerObject::Image(i) => (&i.timeline_id, i.lsn),
                };
                manifest
                    .timelines
                    .get(tid)
                    .is_none_or(|m_tl| end_lsn > m_tl.disk_consistent_lsn)
            });
            let _ = self.persist_local_index();
        }
        outcome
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

    fn has_dirty_layer(&self, id: &str) -> bool {
        self.dirty_layers.iter().any(|l| l.id() == id)
    }

    fn get_dirty_layer(&self, id: &str) -> Option<&LayerObject> {
        self.dirty_layers.iter().find(|l| l.id() == id)
    }

    /// Return immutable S3 layer IDs needed for `(tid, target_lsn)` that are neither in
    /// `layer_cache` nor still buffered in `dirty_layers`.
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
                    && !self.has_dirty_layer(&d.id)
                    && !needed.contains(&d.id)
                {
                    needed.push(d.id.clone());
                }
            }
            if let Some(img) = stop_img {
                if !self.layer_cache.contains_key(&img.id)
                    && !self.has_dirty_layer(&img.id)
                    && !needed.contains(&img.id)
                {
                    needed.push(img.id.clone());
                }
                break;
            }
            cur_lsn = tl.fork_lsn;
            cur = tl.parent.clone();
        }
        needed
    }

    /// Reconstruct full serialized DO `State` bytes at `target_lsn` using cached, dirty, and prefetched layers.
    fn read_state_at_lsn_cached(
        &self,
        tid: &str,
        target_lsn: Lsn,
        extra: &BTreeMap<LayerId, LayerObject>,
    ) -> io::Result<Vec<u8>> {
        if target_lsn == 0 {
            return Ok(Vec::new());
        }
        let lookup = |id: &str| {
            self.layer_cache
                .get(id)
                .or_else(|| self.get_dirty_layer(id))
                .or_else(|| extra.get(id))
        };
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
        let has_pending_dirty = self.dirty_layers.iter().any(|l| match l {
            LayerObject::Delta(d) => d.timeline_id == tid,
            LayerObject::Image(i) => i.timeline_id == tid,
        });
        let can_evict = !has_pending_dirty
            && self.core.timelines.get(tid).is_some_and(|tl| {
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

/// Maximum number of fragmented packfiles repacked during a single shard flush.
const MAX_REPACKS_PER_FLUSH: usize = 4;
/// Minimum dead bytes in a fragmented packfile before triggering repack (when live <= 50%).
const MIN_REPACK_DEAD_BYTES: u64 = 512;

async fn s3_fetch_manifest(target: &ArchiveTarget) -> io::Result<Option<ShardManifest>> {
    let raw = match get_object(target, SHARD_MANIFEST_KEY).await {
        Ok(b) => b,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    let remote: ShardManifest =
        serde_json::from_slice(&raw).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    Ok(Some(remote))
}

async fn s3_fetch_legacy_timeline(
    target: &ArchiveTarget,
    tid: &str,
) -> io::Result<Option<Timeline>> {
    let raw = match get_object(target, &DoPageServer::timeline_index_key(tid)).await {
        Ok(b) => b,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    let remote: Timeline =
        serde_json::from_slice(&raw).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    Ok(Some(remote))
}

/// Fetch a DO timeline from the shard `manifest.json` first, falling back to legacy per-DO
/// `timelines/<tid>/index.json` ONLY when no `manifest.json` exists yet (pre-packing buckets).
async fn s3_fetch_timeline_with_manifest(
    target: &ArchiveTarget,
    tid: &str,
) -> io::Result<(Option<ShardManifest>, Option<Timeline>)> {
    let manifest_opt = s3_fetch_manifest(target).await?;
    if let Some(ref m) = manifest_opt {
        let tl_opt = m.timelines.get(tid).cloned();
        return Ok((manifest_opt, tl_opt));
    }
    let legacy = s3_fetch_legacy_timeline(target, tid).await?;
    Ok((None, legacy))
}

/// Fetch missing layers from S3 using byte-range `GET` on packed `.bin` files when a `PackRef`
/// is known, transparently falling back to legacy unpacked individual S3 objects (and refreshing
/// `manifest.json` once on 404 in case local `layer_locs` was stale).
async fn s3_fetch_layers_packed(
    target: &ArchiveTarget,
    needed: &[(LayerId, Option<PackRef>)],
) -> io::Result<(BTreeMap<LayerId, LayerObject>, Option<ShardManifest>)> {
    let mut fetched = BTreeMap::new();
    let mut refreshed_manifest: Option<ShardManifest> = None;
    let mut tried_refresh = false;

    for (lid, loc_opt) in needed {
        let resolved_loc = loc_opt.clone().or_else(|| {
            refreshed_manifest
                .as_ref()
                .and_then(|m| m.layer_locs.get(lid).cloned())
        });
        let raw = if let Some(pref) = resolved_loc {
            get_object_range(target, &pref.pack_id, pref.offset, pref.len).await?
        } else {
            match get_object(target, lid).await {
                Ok(b) => b,
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    if !tried_refresh {
                        tried_refresh = true;
                        refreshed_manifest = s3_fetch_manifest(target).await?;
                    }
                    if let Some(pref) = refreshed_manifest
                        .as_ref()
                        .and_then(|m| m.layer_locs.get(lid))
                    {
                        get_object_range(target, &pref.pack_id, pref.offset, pref.len).await?
                    } else {
                        return Err(e);
                    }
                }
                Err(e) => return Err(e),
            }
        };
        let obj = decode_layer_object(&raw)?;
        fetched.insert(lid.clone(), obj);
    }
    Ok((fetched, refreshed_manifest))
}

/// Fetch and validate raw `ALKR\x01` payloads for surviving layers inside fragmented packfiles
/// so they can be folded into the next flush packfile (non-fatal on transient read error).
async fn s3_fetch_repack_entries(
    target: &ArchiveTarget,
    entries: &[(LayerId, PackRef)],
) -> Vec<(LayerId, Vec<u8>)> {
    let mut out = Vec::with_capacity(entries.len());
    for (lid, pref) in entries {
        let Ok(raw) = get_object_range(target, &pref.pack_id, pref.offset, pref.len).await else {
            continue;
        };
        let Ok(obj) = decode_layer_object(&raw) else {
            continue;
        };
        let bytes = if raw.starts_with(b"ALKR\x01") {
            raw
        } else {
            encode_layer_object(&obj)
        };
        out.push((lid.clone(), bytes));
    }
    out
}

/// Bounded negative-lookup cache cap on brand-new shards before their first `manifest.json` flush.
const MAX_ABSENT_S3_TIDS: usize = 4096;

enum ReadSyncAction {
    None,
    FullManifestAndLegacy(ArchiveTarget, u64),
    LegacyOnly(ArchiveTarget, u64),
}

struct LiveDoShard {
    group: ShardGroup,
    wal: DoShardWalStore,
    ps: DoPageServer,
    pending_proposals: BTreeMap<u64, oneshot::Sender<DoShardProposalResult>>,
    pending_reads: BTreeMap<u64, oneshot::Sender<Result<u64, String>>>,
    next_read_id: u64,
    /// Highest shard Raft term for which this leader has synced `manifest.json` from S3.
    leader_synced_s3_term: u64,
    /// Timelines confirmed absent from legacy `timelines/<tid>/index.json` during
    /// `leader_synced_s3_term` on shards that do not yet have a `manifest.json`.
    absent_s3_tids: BTreeSet<String>,
    /// Serializes S3 mutations (`flush_shard_to_s3`, `flush_object_to_s3`, `delete_object_timeline`)
    /// on this shard without holding the global `DoShardManager` mutex across network I/O.
    s3_op_lock: Arc<tokio::sync::Mutex<()>>,
}

impl LiveDoShard {
    fn is_leader_s3_synced(&self, term: u64) -> bool {
        term > 0 && self.group.can_serve_linearizable_read() && self.leader_synced_s3_term == term
    }

    fn mark_leader_s3_synced(&mut self, term: u64) {
        if term > 0 && term > self.leader_synced_s3_term {
            self.leader_synced_s3_term = term;
            self.absent_s3_tids.clear();
        }
    }

    fn record_absent_s3_tid(&mut self, tid: String) {
        if self.ps.manifest.leader_term > 0 {
            return;
        }
        if self.absent_s3_tids.len() >= MAX_ABSENT_S3_TIDS {
            self.absent_s3_tids.clear();
        }
        self.absent_s3_tids.insert(tid);
    }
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
                    leader_synced_s3_term: 0,
                    absent_s3_tids: BTreeSet::new(),
                    s3_op_lock: Arc::new(tokio::sync::Mutex::new(())),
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

    /// Total S3 packfile bytes owned by DO shards currently led by this node (avoids double-counting
    /// across RF=3 replicas when summing cluster-wide S3 storage).
    pub fn led_pack_bytes(&self) -> u64 {
        self.shards
            .values()
            .filter(|s| s.group.can_serve_linearizable_read())
            .map(|s| s.ps.manifest.total_pack_bytes())
            .sum()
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
            live.absent_s3_tids.remove(&tid);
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
        let sync_action = {
            let mut guard = shards.lock().await;
            let live = guard
                .shards
                .get_mut(&shard)
                .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "shard not found"))?;
            if let Some(meta) = live.group.state.objects.get(key) {
                return Ok(Some(meta.committed_lsn));
            }
            let term = live.group.raft.current_term();
            // Fast path: once this leader has synced `manifest.json` in this Raft term, it is the
            // sole S3 writer for this shard, so in-memory `manifest` is authoritative for both
            // hibernated DOs (positive hit) and absent DOs (negative hit -> 0 S3 GETs).
            if live.is_leader_s3_synced(term) {
                if let Some(tl) = live.ps.manifest.timelines.get(&tid).cloned() {
                    live.absent_s3_tids.remove(&tid);
                    let dcl = live.ps.merge_remote_timeline(tl);
                    return Ok(Some(dcl));
                }
                if live.ps.manifest.leader_term > 0 || live.absent_s3_tids.contains(&tid) {
                    return Ok(None);
                }
                ReadSyncAction::LegacyOnly(live.ps.target.clone(), term)
            } else {
                ReadSyncAction::FullManifestAndLegacy(live.ps.target.clone(), term)
            }
        };
        let (term, manifest_opt, remote_opt) = match sync_action {
            ReadSyncAction::None => return Ok(None),
            ReadSyncAction::FullManifestAndLegacy(target, term) => {
                let (m, r) = s3_fetch_timeline_with_manifest(&target, &tid).await?;
                (term, m, r)
            }
            ReadSyncAction::LegacyOnly(target, term) => {
                let r = s3_fetch_legacy_timeline(&target, &tid).await?;
                (term, None, r)
            }
        };
        let mut guard = shards.lock().await;
        if let Some(live) = guard.shards.get_mut(&shard) {
            let mut deposed = false;
            if let Some(remote_m) = manifest_opt {
                let outcome = live.ps.adopt_remote_manifest(&remote_m, 0);
                if matches!(outcome, ManifestMergeOutcome::Deposed { .. })
                    || remote_m.leader_term > term
                {
                    deposed = true;
                }
            }
            if !deposed
                && live.group.can_serve_linearizable_read()
                && live.group.raft.current_term() == term
            {
                live.mark_leader_s3_synced(term);
            }
            let Some(remote) = remote_opt else {
                if !deposed && live.is_leader_s3_synced(term) {
                    live.record_absent_s3_tid(tid);
                }
                return Ok(None);
            };
            live.absent_s3_tids.remove(&tid);
            let dcl = live.ps.merge_remote_timeline(remote);
            return Ok(Some(dcl));
        }
        Ok(remote_opt.map(|r| r.disk_consistent_lsn))
    }

    /// Read exact serialized DO `State` bytes at `lsn` (defaulting to current `committed_lsn`),
    /// seamlessly reloading evicted timelines from S3 (using shard `manifest.json` + byte-range
    /// `GET` on `.bin` packfiles, with legacy unpacked fallback) and replaying any unflushed
    /// local WAL tail — without ever holding the `DoShardManager` mutex across S3 network I/O.
    pub async fn read_state(
        shards: &tokio::sync::Mutex<Self>,
        shard: ShardId,
        key: &ObjectKey,
        lsn: Option<Lsn>,
    ) -> io::Result<(Lsn, Vec<u8>)> {
        let tid = key.timeline_id();
        let sync_action = {
            let mut guard = shards.lock().await;
            let live = guard
                .shards
                .get_mut(&shard)
                .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "shard not found"))?;
            let term = live.group.raft.current_term();
            let synced = live.is_leader_s3_synced(term);
            // If `tid` was evicted locally but is already in our term-synced `manifest`, restore it
            // in-memory immediately without an extra S3 manifest GET!
            if synced
                && !live.ps.core.timelines.contains_key(&tid)
                && let Some(tl) = live.ps.manifest.timelines.get(&tid).cloned()
            {
                live.absent_s3_tids.remove(&tid);
                live.ps.merge_remote_timeline(tl);
            }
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
            if !synced {
                if missing_obj
                    || missing_tl
                    || local_dcl < sk_flushed
                    || has_gap
                    || lsn.is_some_and(|t| t > local_last)
                {
                    ReadSyncAction::FullManifestAndLegacy(live.ps.target.clone(), term)
                } else {
                    ReadSyncAction::None
                }
            } else if local_dcl < sk_flushed || has_gap || lsn.is_some_and(|t| t > local_last) {
                ReadSyncAction::FullManifestAndLegacy(live.ps.target.clone(), term)
            } else if missing_obj
                && missing_tl
                && live.ps.manifest.leader_term == 0
                && !live.absent_s3_tids.contains(&tid)
            {
                ReadSyncAction::LegacyOnly(live.ps.target.clone(), term)
            } else {
                ReadSyncAction::None
            }
        };

        let (sync_term, did_sync, manifest_opt, remote_opt) = match sync_action {
            ReadSyncAction::None => (0, false, None, None),
            ReadSyncAction::FullManifestAndLegacy(target, term) => {
                let (m, r) = s3_fetch_timeline_with_manifest(&target, &tid).await?;
                (term, true, m, r)
            }
            ReadSyncAction::LegacyOnly(target, term) => {
                let r = s3_fetch_legacy_timeline(&target, &tid).await?;
                (term, true, None, r)
            }
        };

        let (target, target_lsn, needed_with_locs) = {
            let mut guard = shards.lock().await;
            let live = guard
                .shards
                .get_mut(&shard)
                .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "shard not found"))?;
            let mut deposed = false;
            if let Some(remote_m) = manifest_opt {
                let outcome = live.ps.adopt_remote_manifest(&remote_m, 0);
                if matches!(outcome, ManifestMergeOutcome::Deposed { .. })
                    || (did_sync && remote_m.leader_term > sync_term)
                {
                    deposed = true;
                }
            }
            if did_sync
                && !deposed
                && live.group.can_serve_linearizable_read()
                && live.group.raft.current_term() == sync_term
            {
                live.mark_leader_s3_synced(sync_term);
            }
            if let Some(remote) = remote_opt {
                live.absent_s3_tids.remove(&tid);
                live.ps.merge_remote_timeline(remote);
            } else if let Some(m_tl) = live.ps.manifest.timelines.get(&tid).cloned() {
                // Keep `core.timelines[tid]` aligned with any newer post-GC/compacted snapshot
                // already present in `manifest` (even when `disk_consistent_lsn` is unchanged!).
                live.absent_s3_tids.remove(&tid);
                live.ps.merge_remote_timeline(m_tl);
            } else if did_sync && !deposed && live.is_leader_s3_synced(sync_term) {
                live.record_absent_s3_tid(tid.clone());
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
            let needed_with_locs: Vec<(LayerId, Option<PackRef>)> = needed
                .into_iter()
                .map(|lid| {
                    let loc = live.ps.manifest.layer_locs.get(&lid).cloned();
                    (lid, loc)
                })
                .collect();
            (live.ps.target.clone(), target_lsn, needed_with_locs)
        };

        let (fetched, refreshed_m) = match s3_fetch_layers_packed(&target, &needed_with_locs).await
        {
            Ok(res) => res,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                // A referenced packfile was likely compacted/repacked/GC'd by a newer manifest!
                // Refresh `manifest.json` from S3, adopt the post-GC timeline + PackRefs, and retry ONCE.
                let Some(fresh_m) = s3_fetch_manifest(&target).await? else {
                    return Err(e);
                };
                let retry_needed: Vec<(LayerId, Option<PackRef>)> = {
                    let mut guard = shards.lock().await;
                    let live = guard.shards.get_mut(&shard).ok_or_else(|| {
                        io::Error::new(io::ErrorKind::NotFound, "shard not found")
                    })?;
                    live.ps.adopt_remote_manifest(&fresh_m, 0);
                    if let Some(m_tl) = live.ps.manifest.timelines.get(&tid).cloned() {
                        live.ps.merge_remote_timeline(m_tl);
                    }
                    let ps_last = live
                        .ps
                        .core
                        .timelines
                        .get(&tid)
                        .map_or(0, |t| t.last_record_lsn);
                    let replay = live.group.wal_since(key, ps_last);
                    if !replay.is_empty() && live.ps.core.timelines.contains_key(&tid) {
                        for c in &replay {
                            let _ = live.ps.core.ingest_wal_with_flush(&tid, c, false);
                        }
                    }
                    let needed = live.ps.missing_layers_for(&tid, target_lsn);
                    if needed.is_empty() {
                        let empty = BTreeMap::new();
                        let bytes = live.ps.read_state_at_lsn_cached(&tid, target_lsn, &empty)?;
                        return Ok((target_lsn, bytes));
                    }
                    needed
                        .into_iter()
                        .map(|lid| {
                            let loc = live.ps.manifest.layer_locs.get(&lid).cloned();
                            (lid, loc)
                        })
                        .collect()
                };
                let (f2, rm2) = s3_fetch_layers_packed(&target, &retry_needed).await?;
                (f2, rm2.or(Some(fresh_m)))
            }
            Err(e) => return Err(e),
        };
        let mut guard = shards.lock().await;
        let live = guard
            .shards
            .get_mut(&shard)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "shard not found"))?;
        if let Some(m) = refreshed_m {
            live.ps.adopt_remote_manifest(&m, 0);
        }
        // Reconstruct state BEFORE inserting `fetched` into the bounded LRU `layer_cache` so
        // inserting `fetched` can never self-evict a layer that was already in `layer_cache`!
        let bytes = live
            .ps
            .read_state_at_lsn_cached(&tid, target_lsn, &fetched)?;
        for (lid, obj) in fetched {
            live.ps.cache_insert(lid, obj);
        }
        Ok((target_lsn, bytes))
    }

    /// Flush all dirty ephemeral layers in `shard` into **one** immutable shard `.bin` packfile
    /// (`1 S3 PUT`), run delta→image compaction + branch-safe auto-GC + fragmented-pack compaction,
    /// publish the leader-fenced shard `manifest.json` (`1 S3 PUT`), delete dead packfiles ONLY
    /// AFTER manifest durability, and return `(ObjectKey, flushed_lsn)` pairs for the caller to
    /// propose `ShardCmd::AdvanceS3Horizon` — without ever holding the `DoShardManager` mutex
    /// across S3 network I/O.
    pub async fn flush_shard_to_s3(
        shards: &tokio::sync::Mutex<Self>,
        shard: ShardId,
    ) -> io::Result<Vec<(ObjectKey, Lsn)>> {
        Self::flush_shard_internal(shards, shard, None).await
    }

    /// Force-flush a single DO timeline to S3 (packing it alongside any other pending dirty layers
    /// in the shard) and publish the shard manifest — used prior to `EvictDormant`, without ever
    /// holding the `DoShardManager` mutex across S3 network I/O.
    pub async fn flush_object_to_s3(
        shards: &tokio::sync::Mutex<Self>,
        shard: ShardId,
        key: &ObjectKey,
    ) -> io::Result<Lsn> {
        let tid = key.timeline_id();
        // Fast path: if already flushed & durable in manifest with no pending WAL/ephemeral data,
        // avoid doing any S3 PUTs!
        {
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
            let sk_committed = live
                .group
                .state
                .objects
                .get(key)
                .map_or(0, |m| m.committed_lsn);
            if live.leader_synced_s3_term == term
                && let Some(tl) = live.ps.core.timelines.get(&tid)
                && tl.ephemeral.is_empty()
                && tl.disk_consistent_lsn >= sk_committed
                && live.group.wal_since(key, tl.last_record_lsn).is_empty()
                && live
                    .ps
                    .manifest
                    .timelines
                    .get(&tid)
                    .is_some_and(|m| m.disk_consistent_lsn >= tl.disk_consistent_lsn)
                && !live.ps.dirty_layers.iter().any(|l| match l {
                    LayerObject::Delta(d) => d.timeline_id == tid,
                    LayerObject::Image(i) => i.timeline_id == tid,
                })
            {
                return Ok(tl.disk_consistent_lsn);
            }
        }
        let _ = Self::flush_shard_internal(shards, shard, Some(key)).await?;
        let guard = shards.lock().await;
        let live = guard
            .shards
            .get(&shard)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "shard not found"))?;
        let dcl = live
            .ps
            .manifest
            .timelines
            .get(&tid)
            .map(|t| t.disk_consistent_lsn)
            .or_else(|| {
                live.ps
                    .core
                    .timelines
                    .get(&tid)
                    .map(|t| t.disk_consistent_lsn)
            })
            .unwrap_or(0);
        Ok(dcl)
    }

    async fn flush_shard_internal(
        shards: &tokio::sync::Mutex<Self>,
        shard: ShardId,
        force_key: Option<&ObjectKey>,
    ) -> io::Result<Vec<(ObjectKey, Lsn)>> {
        // Acquire per-shard S3 mutation lock without holding the global `DoShardManager` mutex.
        let s3_op_lock = {
            let guard = shards.lock().await;
            let live = guard
                .shards
                .get(&shard)
                .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "shard not found"))?;
            live.s3_op_lock.clone()
        };
        let _op_guard = s3_op_lock.lock().await;

        // Phase 1: Check leadership, whether there is any work, and whether we need a manifest sync.
        let (target, term, need_manifest_sync, legacy_refresh_candidates) = {
            let guard = shards.lock().await;
            let live = guard
                .shards
                .get(&shard)
                .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "shard not found"))?;
            if !live.group.can_serve_linearizable_read() {
                if force_key.is_some() {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "shard leader not yet ready for flush",
                    ));
                }
                return Ok(Vec::new());
            }
            let term = live.group.raft.current_term();

            let mut any_work = !live.ps.dirty_layers.is_empty()
                || force_key.is_some()
                || live.ps.core.timelines.values().any(|t| {
                    !t.ephemeral.is_empty()
                        || t.deltas_since_last_image()
                            >= live.ps.core.config.compaction_delta_threshold
                        || live
                            .ps
                            .manifest
                            .timelines
                            .get(&t.id)
                            .map_or(t.disk_consistent_lsn > 0, |m| {
                                t.disk_consistent_lsn > m.disk_consistent_lsn
                            })
                })
                || !live
                    .ps
                    .manifest
                    .fragmented_packs(1, 2, MIN_REPACK_DEAD_BYTES, 1)
                    .is_empty();

            let mut gap_tids = Vec::new();
            for (key, meta) in &live.group.state.objects {
                let tid = key.timeline_id();
                let (local_last, local_dcl, missing_tl) = match live.ps.core.timelines.get(&tid) {
                    Some(t) => (t.last_record_lsn, t.disk_consistent_lsn, false),
                    None => (0, 0, true),
                };
                let tail = live.group.wal_since(key, local_last);
                if !tail.is_empty() || meta.committed_lsn > meta.flushed_to_s3_lsn {
                    any_work = true;
                }
                let has_gap = tail
                    .first()
                    .is_some_and(|e| e.lsn > local_last.saturating_add(1))
                    || (meta.committed_lsn > local_last && tail.is_empty());
                if (meta.flushed_to_s3_lsn > 0
                    && (missing_tl || local_dcl < meta.flushed_to_s3_lsn))
                    || has_gap
                {
                    gap_tids.push(tid);
                    any_work = true;
                }
            }

            if !any_work {
                // Idle shard -> 0 S3 GETs and 0 S3 PUTs!
                return Ok(Vec::new());
            }

            let need_sync = live.leader_synced_s3_term < term || !gap_tids.is_empty();
            (live.ps.target.clone(), term, need_sync, gap_tids)
        };

        // Phase 2: Lock-free S3 manifest sync (once per leader term or when a gap is detected),
        // with legacy per-DO `timelines/<tid>/index.json` fallback for pre-packing buckets.
        let mut initial_manifest: Option<ShardManifest> = None;
        let mut legacy_timelines: Vec<Timeline> = Vec::new();
        if need_manifest_sync {
            initial_manifest = s3_fetch_manifest(&target).await?;
            for tid in &legacy_refresh_candidates {
                let in_manifest = initial_manifest
                    .as_ref()
                    .is_some_and(|m| m.timelines.contains_key(tid));
                if !in_manifest && let Some(remote) = s3_fetch_legacy_timeline(&target, tid).await?
                {
                    legacy_timelines.push(remote);
                }
            }
        }

        // Phase 3: Merge manifest/legacy timelines, replay committed WAL, flush ephemeral layers,
        // and plan compaction + fragmented-pack repacking under the shard lock.
        let (compact_plan, compact_needed, repack_plan, mut touched_tids) = {
            let mut guard = shards.lock().await;
            let live = guard
                .shards
                .get_mut(&shard)
                .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "shard not found"))?;
            if !live.group.can_serve_linearizable_read() || live.group.raft.current_term() != term {
                return Ok(Vec::new());
            }
            if let Some(remote_m) = initial_manifest {
                if let ManifestMergeOutcome::Deposed { remote_term } =
                    live.ps.adopt_remote_manifest(&remote_m, term)
                {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        format!(
                            "deposed shard leader (term {term} < remote {remote_term}) refused flush"
                        ),
                    ));
                }
                live.mark_leader_s3_synced(term);
            } else if need_manifest_sync {
                live.mark_leader_s3_synced(term);
            }
            for remote in legacy_timelines {
                live.ps.merge_remote_timeline(remote);
            }

            // Ensure any active object whose durable baseline is in `manifest.timelines` is loaded
            // into `core.timelines` (including post-GC/compacted timelines at the same `dcl`!)
            // before replaying its contiguous WAL tail.
            let active_keys: Vec<ObjectKey> = live.group.state.objects.keys().cloned().collect();
            for key in &active_keys {
                let tid = key.timeline_id();
                if let Some(m_tl) = live.ps.manifest.timelines.get(&tid).cloned() {
                    live.ps.merge_remote_timeline(m_tl);
                }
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
            let mut touched_tids = BTreeSet::new();
            for obj in &live.ps.dirty_layers {
                let tid = match obj {
                    LayerObject::Delta(d) => d.timeline_id.clone(),
                    LayerObject::Image(i) => i.timeline_id.clone(),
                };
                touched_tids.insert(tid);
            }
            for tid in &tids {
                if let Ok(Some(delta)) = live.ps.core.flush_ephemeral(tid) {
                    live.ps.cache_insert(delta.id().to_string(), delta.clone());
                    live.ps.dirty_layers.push(delta);
                    touched_tids.insert(tid.clone());
                } else if let Some(tl) = live.ps.core.timelines.get(tid) {
                    let m_dcl = live
                        .ps
                        .manifest
                        .timelines
                        .get(tid)
                        .map_or(0, |m| m.disk_consistent_lsn);
                    if tl.disk_consistent_lsn > m_dcl {
                        touched_tids.insert(tid.clone());
                    }
                }
            }

            // Plan delta -> image compaction for any active timeline at/above threshold.
            let mut compact_plan = Vec::new();
            let mut needed_ids = Vec::new();
            for tid in &tids {
                if let Some(tl) = live.ps.core.timelines.get(tid)
                    && tl.deltas_since_last_image()
                        >= live.ps.core.config.compaction_delta_threshold
                {
                    for lid in live.ps.missing_layers_for(tid, tl.disk_consistent_lsn) {
                        if !needed_ids.contains(&lid) {
                            needed_ids.push(lid);
                        }
                    }
                    compact_plan.push(tid.clone());
                }
            }
            let compact_needed: Vec<(LayerId, Option<PackRef>)> = needed_ids
                .into_iter()
                .map(|lid| {
                    let loc = live.ps.manifest.layer_locs.get(&lid).cloned();
                    (lid, loc)
                })
                .collect();

            // Plan fragmented-pack repacking (piggybacks on the flush packfile for 0 extra PUTs!).
            let repack_plan: Vec<(LayerId, PackRef)> = live
                .ps
                .manifest
                .fragmented_packs(1, 2, MIN_REPACK_DEAD_BYTES, MAX_REPACKS_PER_FLUSH)
                .into_iter()
                .flat_map(|(_, entries)| entries)
                .collect();

            (compact_plan, compact_needed, repack_plan, touched_tids)
        };

        // Phase 4: Lock-free S3 reads for compaction & fragmented-pack repacking (only when needed).
        let (prefetched, refreshed_m) = if compact_needed.is_empty() {
            (BTreeMap::new(), None)
        } else {
            match s3_fetch_layers_packed(&target, &compact_needed).await {
                Ok(res) => res,
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    // Stale pre-GC/pre-repack local manifest: refresh `manifest.json` from S3 and
                    // skip compaction on this tick if another leader already compacted/GC'd!
                    if let Some(fresh_m) = s3_fetch_manifest(&target).await? {
                        let mut guard = shards.lock().await;
                        if let Some(live) = guard.shards.get_mut(&shard) {
                            live.ps.adopt_remote_manifest(&fresh_m, term);
                        }
                        (BTreeMap::new(), Some(fresh_m))
                    } else {
                        return Err(e);
                    }
                }
                Err(e) => return Err(e),
            }
        };

        // Split repack entries into locally-cached (0 S3 GETs) vs uncached (range GET).
        let (cached_repacks, uncached_repacks) = if repack_plan.is_empty() {
            (Vec::new(), Vec::new())
        } else {
            let guard = shards.lock().await;
            let mut cached = Vec::new();
            let mut uncached = Vec::new();
            if let Some(live) = guard.shards.get(&shard) {
                for (lid, pref) in repack_plan {
                    if let Some(obj) = live
                        .ps
                        .layer_cache
                        .get(&lid)
                        .or_else(|| prefetched.get(&lid))
                    {
                        cached.push((lid, encode_layer_object(obj)));
                    } else {
                        uncached.push((lid, pref));
                    }
                }
            }
            (cached, uncached)
        };
        let mut repacked_items = cached_repacks;
        if !uncached_repacks.is_empty() {
            repacked_items.extend(s3_fetch_repack_entries(&target, &uncached_repacks).await);
        }

        // Phase 5: Run compaction + branch-safe DO auto-GC + build ONE immutable `.bin` packfile!
        let (
            pack_id,
            allocated_next_seq,
            pack_bytes,
            new_locs,
            uploaded_dirty_ids,
            legacy_layers_to_delete,
            had_gc_mutation,
        ) = {
            let mut guard = shards.lock().await;
            let live = guard
                .shards
                .get_mut(&shard)
                .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "shard not found"))?;
            if !live.group.can_serve_linearizable_read() || live.group.raft.current_term() != term {
                return Ok(Vec::new());
            }
            if let Some(m) = refreshed_m
                && let ManifestMergeOutcome::Deposed { remote_term } =
                    live.ps.adopt_remote_manifest(&m, term)
            {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    format!(
                        "deposed shard leader (term {term} < remote {remote_term}) refused compact"
                    ),
                ));
            }
            // 5a. Materialize ImageLayers BEFORE inserting `prefetched` into bounded `layer_cache`
            //     so prefetch insertion can never self-evict a layer needed by `compact_timeline`!
            let mut new_imgs = Vec::new();
            for tid in &compact_plan {
                let cache = &live.ps.layer_cache;
                let dirty = &live.ps.dirty_layers;
                if let Ok(Some(img)) = live.ps.core.compact_timeline(tid, |id| {
                    cache
                        .get(id)
                        .or_else(|| dirty.iter().find(|l| l.id() == id))
                        .or_else(|| prefetched.get(id))
                }) {
                    new_imgs.push((tid.clone(), img));
                }
            }
            for (lid, obj) in &prefetched {
                live.ps.cache_insert(lid.clone(), obj.clone());
            }
            for (tid, img) in new_imgs {
                live.ps.cache_insert(img.id().to_string(), img.clone());
                live.ps.dirty_layers.push(img);
                touched_tids.insert(tid);
            }

            // 5b. Branch-safe DO Auto-GC: once a timeline has a materialized `ImageLayer`,
            //     prune superseded deltas `<= latest_image.lsn` and older images `< latest_image.lsn`
            //     so long-lived DOs stay strictly bounded to `O(live state)` in S3!
            let mut pitr_horizons = BTreeMap::new();
            let mut gc_allowed = BTreeSet::new();
            for (tid, tl) in &live.ps.core.timelines {
                if let Some(latest_img) = tl.image_layers.last() {
                    let has_older_layers = tl.image_layers.len() > 1
                        || tl.delta_layers.iter().any(|d| d.end_lsn <= latest_img.lsn);
                    if has_older_layers {
                        pitr_horizons.insert(tid.clone(), latest_img.lsn);
                        gc_allowed.insert(tid.clone());
                    }
                }
            }
            let gc_deleted = if gc_allowed.is_empty() {
                Vec::new()
            } else {
                live.ps
                    .core
                    .run_gc_for_timelines(&pitr_horizons, Some(&gc_allowed))
            };
            let had_gc_mutation = !gc_deleted.is_empty();
            let gc_deleted_set: BTreeSet<LayerId> = gc_deleted.iter().cloned().collect();
            let mut dropped_dirty_ids = BTreeSet::new();
            if had_gc_mutation {
                for tid in &gc_allowed {
                    touched_tids.insert(tid.clone());
                }
                for lid in &gc_deleted {
                    live.ps.layer_cache.remove(lid);
                }
                live.ps.dirty_layers.retain(|obj| {
                    if gc_deleted_set.contains(obj.id()) {
                        dropped_dirty_ids.insert(obj.id().to_string());
                        false
                    } else {
                        true
                    }
                });
            }
            // Legacy unpacked S3 layers (not tracked in `layer_locs` and not never-uploaded dirty)
            // will be deleted strictly AFTER publishing the post-GC manifest.
            let legacy_layers_to_delete: Vec<LayerId> = gc_deleted
                .into_iter()
                .filter(|lid| {
                    !live.ps.manifest.layer_locs.contains_key(lid)
                        && !dropped_dirty_ids.contains(lid)
                })
                .collect();

            // 5c. Assemble ONE packfile combining all dirty layers + surviving repacked entries.
            let mut pack_items: Vec<(LayerId, Vec<u8>)> = Vec::new();
            let mut seen_pack_ids = BTreeSet::new();
            let mut uploaded_dirty_ids = BTreeSet::new();
            for obj in &live.ps.dirty_layers {
                let lid = obj.id().to_string();
                if seen_pack_ids.insert(lid.clone()) {
                    pack_items.push((lid.clone(), encode_layer_object(obj)));
                    uploaded_dirty_ids.insert(lid);
                }
            }
            for (lid, raw) in repacked_items {
                if !gc_deleted_set.contains(&lid) && seen_pack_ids.insert(lid.clone()) {
                    pack_items.push((lid, raw));
                }
            }

            let (pack_id, allocated_next_seq) = live.ps.manifest.peek_next_pack_id(term);
            let (pack_bytes, new_locs) = encode_pack(&pack_id, &pack_items);
            (
                pack_id,
                allocated_next_seq,
                pack_bytes,
                new_locs,
                uploaded_dirty_ids,
                legacy_layers_to_delete,
                had_gc_mutation,
            )
        };

        // If there is nothing new to upload or mutate in `manifest.json`, still report any active
        // objects whose durable S3 manifest LSN is already ahead of `meta.flushed_to_s3_lsn` (e.g.,
        // after a leader crash between manifest PUT and `AdvanceS3Horizon` commit) with 0 S3 PUTs!
        if pack_bytes.is_empty() && touched_tids.is_empty() && !had_gc_mutation {
            let guard = shards.lock().await;
            let Some(live) = guard.shards.get(&shard) else {
                return Ok(Vec::new());
            };
            let mut catchup_horizons = Vec::new();
            for (key, meta) in &live.group.state.objects {
                let tid = key.timeline_id();
                if let Some(m_tl) = live.ps.manifest.timelines.get(&tid)
                    && m_tl.disk_consistent_lsn > meta.flushed_to_s3_lsn
                {
                    catchup_horizons.push((key.clone(), m_tl.disk_consistent_lsn));
                }
            }
            return Ok(catchup_horizons);
        }

        // Phase 6 (Step 1 of 3): Upload the immutable `.bin` packfile FIRST (`1 S3 PUT`).
        // A crash before Phase 8 leaves only an unreferenced orphan pack; RPO = 0!
        if !pack_bytes.is_empty() {
            put_object(&target, &pack_id, pack_bytes.clone()).await?;
        }

        // Phase 7: Pre-publish leader fencing check (`1 S3 GET manifest.json`) + build candidate
        // manifest with updated timelines, new `PackRef`s, and pruned dead packfile list.
        let remote_before_publish = s3_fetch_manifest(&target).await?;
        let (candidate, manifest_bytes, dead_packs, horizons) = {
            let mut guard = shards.lock().await;
            let live = guard
                .shards
                .get_mut(&shard)
                .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "shard not found"))?;
            if !live.group.can_serve_linearizable_read() || live.group.raft.current_term() != term {
                return Ok(Vec::new());
            }
            let mut remote_gen = 0u64;
            if let Some(remote_m) = remote_before_publish {
                if remote_m.leader_term > term {
                    live.ps.adopt_remote_manifest(&remote_m, term);
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        format!(
                            "deposed shard leader (term {term} < remote {}) refused manifest overwrite",
                            remote_m.leader_term
                        ),
                    ));
                }
                remote_gen = remote_m.generation;
                if (remote_m.leader_term, remote_m.generation)
                    > (live.ps.manifest.leader_term, live.ps.manifest.generation)
                {
                    live.ps.adopt_remote_manifest(&remote_m, term);
                }
            }

            let mut candidate = live.ps.manifest.clone();
            candidate.leader_term = candidate.leader_term.max(term);
            candidate.generation = candidate.generation.max(remote_gen).saturating_add(1);
            if !pack_bytes.is_empty() {
                candidate.next_pack_seq = candidate.next_pack_seq.max(allocated_next_seq);
            }

            let mut horizons = Vec::new();
            let mut horizon_keys = BTreeSet::new();
            for tid in &touched_tids {
                if let Some(tl) = live.ps.core.timelines.get_mut(tid) {
                    tl.leader_term = tl.leader_term.max(term);
                    let snap = tl.durable_snapshot();
                    let dcl = snap.disk_consistent_lsn;
                    candidate.timelines.insert(tid.clone(), snap);
                    if dcl > 0
                        && let Some(key) = ObjectKey::parse_str(tid)
                        && horizon_keys.insert(key.clone())
                    {
                        horizons.push((key, dcl));
                    }
                }
            }
            for (key, meta) in &live.group.state.objects {
                let tid = key.timeline_id();
                if let Some(m_tl) = candidate.timelines.get(&tid)
                    && m_tl.disk_consistent_lsn > meta.flushed_to_s3_lsn
                    && horizon_keys.insert(key.clone())
                {
                    horizons.push((key.clone(), m_tl.disk_consistent_lsn));
                }
            }
            if !pack_bytes.is_empty() {
                let live_ids = candidate.live_layer_ids();
                let mut used_in_pack = false;
                for (lid, pref) in new_locs {
                    if live_ids.contains(&lid) {
                        candidate.layer_locs.insert(lid, pref);
                        used_in_pack = true;
                    }
                }
                if used_in_pack {
                    candidate
                        .pack_sizes
                        .insert(pack_id.clone(), pack_bytes.len() as u64);
                }
            }

            let dead_packs = candidate.prune_dead_refs();
            let manifest_bytes = serde_json::to_vec(&candidate).map_err(io::Error::other)?;
            (candidate, manifest_bytes, dead_packs, horizons)
        };

        // Phase 8 (Step 2 of 3): Publish fenced shard `manifest.json` SECOND (`1 S3 PUT`).
        put_object(&target, SHARD_MANIFEST_KEY, manifest_bytes).await?;

        // Commit locally only AFTER `manifest.json` is durable in S3.
        {
            let mut guard = shards.lock().await;
            if let Some(live) = guard.shards.get_mut(&shard) {
                live.ps.manifest = candidate;
                live.mark_leader_s3_synced(term);
                let _ = live.ps.remove_uploaded_layers(&uploaded_dirty_ids);
                let _ = live.ps.persist_local_index();
            }
        }

        // Phase 9 (Step 3 of 3): Delete dead packfiles & GC'd legacy layers STRICTLY AFTER
        // the updated `manifest.json` is durable in S3 (zero dangling references on crash!).
        for dead_pack in &dead_packs {
            let _ = delete_object(&target, dead_pack).await;
        }
        for legacy_lid in &legacy_layers_to_delete {
            let _ = delete_object(&target, legacy_lid).await;
        }

        Ok(horizons)
    }

    /// Evict a dormant timeline from the shard's in-memory `PageServerCore` (after S3 flush).
    pub fn evict_local_timeline(&mut self, shard: ShardId, key: &ObjectKey) -> bool {
        let Some(live) = self.shards.get_mut(&shard) else {
            return false;
        };
        live.ps.evict_dormant_timeline(&key.timeline_id())
    }

    /// Permanently delete a destroyed DO's timeline from RAM and S3 (removing it from the shard
    /// `manifest.json`, deleting any now-empty packfiles strictly after manifest publish, plus
    /// cleaning up legacy per-DO objects) without holding the `DoShardManager` mutex across I/O.
    pub async fn delete_object_timeline(
        shards: &tokio::sync::Mutex<Self>,
        shard: ShardId,
        key: &ObjectKey,
    ) -> io::Result<()> {
        let tid = key.timeline_id();
        let Some((s3_op_lock, target, term, mut legacy_layer_ids)) = ({
            let mut guard = shards.lock().await;
            guard.shards.get_mut(&shard).map(|live| {
                let lock = live.s3_op_lock.clone();
                let term = live.group.raft.current_term();
                let (target, layer_ids) = live.ps.take_timeline_for_delete(&tid);
                (lock, target, term, layer_ids)
            })
        }) else {
            return Ok(());
        };
        let _op_guard = s3_op_lock.lock().await;

        let mut dead_packs = Vec::new();
        let mut packed_ids = BTreeSet::new();
        if let Ok(Some(mut remote_m)) = s3_fetch_manifest(&target).await
            && remote_m.can_publish(term)
            && let Some(removed_tl) = remote_m.timelines.remove(&tid)
        {
            for d in &removed_tl.delta_layers {
                if remote_m.layer_locs.contains_key(&d.id) {
                    packed_ids.insert(d.id.clone());
                } else if !legacy_layer_ids.contains(&d.id) {
                    legacy_layer_ids.push(d.id.clone());
                }
            }
            for i in &removed_tl.image_layers {
                if remote_m.layer_locs.contains_key(&i.id) {
                    packed_ids.insert(i.id.clone());
                } else if !legacy_layer_ids.contains(&i.id) {
                    legacy_layer_ids.push(i.id.clone());
                }
            }
            remote_m.leader_term = remote_m.leader_term.max(term);
            remote_m.generation = remote_m.generation.saturating_add(1);
            dead_packs = remote_m.prune_dead_refs();
            if let Ok(bytes) = serde_json::to_vec(&remote_m)
                && put_object(&target, SHARD_MANIFEST_KEY, bytes).await.is_ok()
            {
                let mut guard = shards.lock().await;
                if let Some(live) = guard.shards.get_mut(&shard) {
                    live.ps.manifest = remote_m;
                    let _ = live.ps.persist_local_index();
                }
            } else {
                dead_packs.clear();
            }
        }

        // Delete now-empty packfiles strictly AFTER `manifest.json` was published!
        for dp in &dead_packs {
            let _ = delete_object(&target, dp).await;
        }

        // Best-effort cleanup for any legacy unpacked objects from before shard packing.
        let idx_name = DoPageServer::timeline_index_key(&tid);
        if let Ok(Some(idx)) = s3_fetch_legacy_timeline(&target, &tid).await {
            for d in idx.delta_layers {
                if !packed_ids.contains(&d.id) && !legacy_layer_ids.contains(&d.id) {
                    legacy_layer_ids.push(d.id);
                }
            }
            for i in idx.image_layers {
                if !packed_ids.contains(&i.id) && !legacy_layer_ids.contains(&i.id) {
                    legacy_layer_ids.push(i.id);
                }
            }
        }
        for lid in &legacy_layer_ids {
            if !packed_ids.contains(lid) {
                let _ = delete_object(&target, lid).await;
            }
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
                let mut hibernated_keys: BTreeSet<ObjectKey> = BTreeSet::new();
                for (tid, tl) in &live.ps.manifest.timelines {
                    if let Some(key) = ObjectKey::parse_str(tid)
                        && !live.group.state.objects.contains_key(&key)
                        && tl.disk_consistent_lsn > 0
                    {
                        hibernated_keys.insert(key);
                    }
                }
                for (tid, tl) in &live.ps.core.timelines {
                    if let Some(key) = ObjectKey::parse_str(tid)
                        && !live.group.state.objects.contains_key(&key)
                        && tl.disk_consistent_lsn > 0
                    {
                        hibernated_keys.insert(key);
                    }
                }
                DoShardStatus {
                    shard_id,
                    leader: live.group.leader_id(),
                    is_leader: live.group.can_serve_linearizable_read(),
                    term: live.group.raft.current_term(),
                    next_fence_token: live.group.state.next_fence_token,
                    active_objects: live.group.state.objects.len(),
                    hibernated_count: hibernated_keys.len(),
                    cached_timelines: live.ps.core.timelines.len(),
                    cached_layers: live.ps.layer_cache.len(),
                    max_cached_layers: live.ps.max_cached_layers,
                    buffered_wal: live.group.buffered_wal_len(),
                    packed_layers: live.ps.manifest.layer_locs.len(),
                    pack_files: live.ps.manifest.pack_sizes.len(),
                    pack_bytes: live.ps.manifest.total_pack_bytes(),
                    s3_manifest_gen: live.ps.manifest.generation,
                    objects,
                }
            })
            .collect()
    }

    /// Paginated, server-filtered listing of active + hibernated (S3 manifest) DOs across hosted shards.
    ///
    /// Performs zero S3 I/O: scans in-memory `ShardState.objects` and `ShardManifest.timelines`
    /// (`+ core.timelines` for pre-packing legacy DOs), returning at most `limit` rows per page.
    pub fn list_objects(&self, query: &DoObjectQuery) -> DoObjectsPage {
        let mut by_key: BTreeMap<ObjectKey, DoObjectListItem> = BTreeMap::new();
        for (&shard_id, live) in &self.shards {
            for (k, m) in &live.group.state.objects {
                by_key.insert(
                    k.clone(),
                    DoObjectListItem {
                        shard_id,
                        key: k.clone(),
                        worker: k.worker.0.clone(),
                        class: k.class.clone(),
                        id: k.id.clone(),
                        owner: m.owner,
                        committed_lsn: m.committed_lsn,
                        flushed_to_s3_lsn: m.flushed_to_s3_lsn,
                        inbox_len: m.inbox.len(),
                        outbox_len: m.outbox.len(),
                        alarms_len: m.alarms.len(),
                        hibernated: false,
                    },
                );
            }
            for (tid, tl) in live
                .ps
                .manifest
                .timelines
                .iter()
                .chain(live.ps.core.timelines.iter())
            {
                if tl.disk_consistent_lsn == 0 {
                    continue;
                }
                let Some(k) = ObjectKey::parse_str(tid) else {
                    continue;
                };
                by_key
                    .entry(k.clone())
                    .and_modify(|existing| {
                        if existing.hibernated && tl.disk_consistent_lsn > existing.committed_lsn {
                            existing.committed_lsn = tl.disk_consistent_lsn;
                            existing.flushed_to_s3_lsn = tl.disk_consistent_lsn;
                        }
                    })
                    .or_insert_with(|| DoObjectListItem {
                        shard_id,
                        worker: k.worker.0.clone(),
                        class: k.class.clone(),
                        id: k.id.clone(),
                        key: k,
                        owner: None,
                        committed_lsn: tl.disk_consistent_lsn,
                        flushed_to_s3_lsn: tl.disk_consistent_lsn,
                        inbox_len: 0,
                        outbox_len: 0,
                        alarms_len: 0,
                        hibernated: true,
                    });
            }
        }

        let worker_filter = query.worker.as_deref().filter(|w| !w.is_empty());
        let mut scoped: Vec<DoObjectListItem> = by_key
            .into_values()
            .filter(|item| worker_filter.is_none_or(|w| item.worker == w))
            .collect();

        let total_all = scoped.len();
        let mut active_count = 0usize;
        let mut hibernated_count = 0usize;
        let mut alarms_count = 0usize;
        let mut class_set: BTreeSet<String> = BTreeSet::new();
        for item in &scoped {
            if item.owner.is_some() {
                active_count += 1;
            } else {
                hibernated_count += 1;
            }
            alarms_count += item.alarms_len;
            class_set.insert(item.class.clone());
        }

        let class_filter = query
            .class
            .as_deref()
            .filter(|c| !c.is_empty() && *c != "ALL");
        let state_filter = query
            .state
            .as_deref()
            .map(str::to_ascii_lowercase)
            .filter(|s| !s.is_empty() && s != "all");
        let q_lower = query
            .q
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_ascii_lowercase);

        scoped.retain(|item| {
            if let Some(cls) = class_filter
                && item.class != cls
            {
                return false;
            }
            if let Some(ref st) = state_filter {
                match st.as_str() {
                    "active" if item.owner.is_none() => return false,
                    "alarms" if item.alarms_len == 0 => return false,
                    "hibernated" | "idle" if item.owner.is_some() => return false,
                    _ => {}
                }
            }
            if let Some(ref q) = q_lower
                && !item.id.to_ascii_lowercase().contains(q)
                && !item.class.to_ascii_lowercase().contains(q)
            {
                return false;
            }
            true
        });

        // Deterministic ordering: active & alarmed first, then lexicographical by key.
        scoped.sort_by(|a, b| {
            b.owner
                .is_some()
                .cmp(&a.owner.is_some())
                .then_with(|| (b.alarms_len > 0).cmp(&(a.alarms_len > 0)))
                .then_with(|| a.key.cmp(&b.key))
        });

        let total = scoped.len();
        let limit = if query.limit == 0 {
            25
        } else {
            query.limit.min(200)
        };
        let offset = query.offset.min(total);
        let items = scoped.into_iter().skip(offset).take(limit).collect();

        DoObjectsPage {
            total_all,
            total,
            active_count,
            hibernated_count,
            alarms_count,
            classes: class_set.into_iter().collect(),
            offset,
            limit,
            items,
        }
    }
}
