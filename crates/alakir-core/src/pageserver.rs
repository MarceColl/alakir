//! Pure sans-IO LSM PageServer for Mini-Neon separated-storage Postgres.
//!
//! Stores page mutations in a 2D `(PageId, Lsn)` log-structured merge tree backed by
//! immutable content-addressed layers on object storage (S3 / local disk):
//!
//! - **Ephemeral Layer:** Active in-memory write buffer per timeline ingesting committed WAL
//!   from the Multi-Raft Safekeeper.
//! - **Delta Layers:** Immutable flushed WAL-delta layers covering `[start_lsn, end_lsn]`.
//! - **Image Layers:** Immutable materialized full-page snapshots at an exact `lsn` produced
//!   by compaction, bounding `GetPage@LSN` read amplification to O(1) after compaction.
//! - **O(1) CoW Branching:** Forking a timeline at any `fork_lsn` creates only metadata;
//!   child reads transparently walk backward into parent layers at `fork_lsn`.
//! - **Reachability GC:** Deletes delta & old image layers strictly below the newest image
//!   layer that is `<= min(pitr_horizon, min_child_fork_lsn)` — never breaking any branch!

use std::collections::{BTreeMap, BTreeSet};

use crate::safekeeper::{CommittedWalEntry, Lsn, PAGE_SIZE, PageId, WalRecord};

/// Unique immutable object key for a persisted layer in S3 / object storage.
pub type LayerId = String;

/// Single page-level WAL operation stored inside an ephemeral or delta layer.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum PageOp {
    /// Replace full 4 KiB page with `data` (zero-padded to `PAGE_SIZE`).
    Image(Vec<u8>),
    /// Apply byte slice `patch` starting at `offset` within the page.
    Delta { offset: u16, patch: Vec<u8> },
    /// Zero out the page (e.g. due to relation truncation).
    Truncate,
}

/// Immutable flushed delta layer covering `[start_lsn, end_lsn]` on one timeline.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct DeltaLayer {
    pub id: LayerId,
    pub timeline_id: String,
    pub start_lsn: Lsn,
    pub end_lsn: Lsn,
    /// Per-page operations in ascending LSN order.
    pub ops: BTreeMap<PageId, Vec<(Lsn, PageOp)>>,
    /// Per-relation truncations `(lsn, new_nblocks)` in ascending LSN order.
    pub rel_truncations: BTreeMap<u32, Vec<(Lsn, u32)>>,
}

impl DeltaLayer {
    pub fn meta(&self) -> DeltaLayerMeta {
        DeltaLayerMeta {
            id: self.id.clone(),
            start_lsn: self.start_lsn,
            end_lsn: self.end_lsn,
            min_page: self.ops.keys().next().copied(),
            max_page: self.ops.keys().next_back().copied(),
            has_truncations: !self.rel_truncations.is_empty(),
            entry_count: self.ops.values().map(Vec::len).sum::<usize>()
                + self.rel_truncations.values().map(Vec::len).sum::<usize>(),
        }
    }
}

/// Lightweight index entry kept in memory for each persisted `DeltaLayer`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct DeltaLayerMeta {
    pub id: LayerId,
    pub start_lsn: Lsn,
    pub end_lsn: Lsn,
    pub min_page: Option<PageId>,
    pub max_page: Option<PageId>,
    pub has_truncations: bool,
    pub entry_count: usize,
}

impl DeltaLayerMeta {
    pub fn may_contain(&self, page_id: PageId) -> bool {
        if self.has_truncations {
            return true;
        }
        match (self.min_page, self.max_page) {
            (Some(lo), Some(hi)) => page_id >= lo && page_id <= hi,
            _ => false,
        }
    }
}

/// Immutable materialized snapshot of all non-zero pages on a timeline at exact `lsn`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ImageLayer {
    pub id: LayerId,
    pub timeline_id: String,
    pub lsn: Lsn,
    /// Complete map of all live non-zero 4 KiB pages at `lsn`.
    /// Any `PageId` absent from this map is provably all-zero at `lsn`.
    pub pages: BTreeMap<PageId, Vec<u8>>,
}

impl ImageLayer {
    pub fn meta(&self) -> ImageLayerMeta {
        ImageLayerMeta {
            id: self.id.clone(),
            lsn: self.lsn,
            page_count: self.pages.len(),
        }
    }
}

/// Lightweight index entry kept in memory for each persisted `ImageLayer`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ImageLayerMeta {
    pub id: LayerId,
    pub lsn: Lsn,
    pub page_count: usize,
}

/// Persisted object stored in S3 / object storage (either a Delta or an Image layer).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum LayerObject {
    Delta(DeltaLayer),
    Image(ImageLayer),
}

impl LayerObject {
    pub fn id(&self) -> &str {
        match self {
            Self::Delta(d) => &d.id,
            Self::Image(i) => &i.id,
        }
    }
}

/// Active in-memory write buffer for one timeline before flushing into an immutable `DeltaLayer`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct EphemeralLayer {
    pub start_lsn: Lsn,
    pub end_lsn: Lsn,
    pub ops: BTreeMap<PageId, Vec<(Lsn, PageOp)>>,
    pub rel_truncations: BTreeMap<u32, Vec<(Lsn, u32)>>,
    pub entry_count: usize,
}

impl EphemeralLayer {
    pub fn is_empty(&self) -> bool {
        self.start_lsn == 0 && self.end_lsn == 0
    }

    pub fn push_wal(&mut self, entry: &CommittedWalEntry) {
        if self.start_lsn == 0 {
            self.start_lsn = entry.lsn;
        }
        self.end_lsn = self.end_lsn.max(entry.lsn);
        for rec in &entry.records {
            match rec {
                WalRecord::PageImage { page_id, data } => {
                    let mut page = vec![0u8; PAGE_SIZE];
                    let n = data.len().min(PAGE_SIZE);
                    page[..n].copy_from_slice(&data[..n]);
                    self.ops
                        .entry(*page_id)
                        .or_default()
                        .push((entry.lsn, PageOp::Image(page)));
                    self.entry_count += 1;
                }
                WalRecord::PageDelta {
                    page_id,
                    offset,
                    patch,
                } => {
                    self.ops.entry(*page_id).or_default().push((
                        entry.lsn,
                        PageOp::Delta {
                            offset: *offset,
                            patch: patch.clone(),
                        },
                    ));
                    self.entry_count += 1;
                }
                WalRecord::TruncateRel { rel, new_nblocks } => {
                    // Record per-page Truncate for any already-buffered pages in this layer so
                    // intra-LSN ordering (e.g. PageImage followed by TruncateRel in the same tx)
                    // is preserved exactly during reverse scan.
                    for (&pid, ops) in self.ops.iter_mut() {
                        if pid.rel == *rel && pid.blkno >= *new_nblocks {
                            ops.push((entry.lsn, PageOp::Truncate));
                        }
                    }
                    self.rel_truncations
                        .entry(*rel)
                        .or_default()
                        .push((entry.lsn, *new_nblocks));
                    self.entry_count += 1;
                }
                WalRecord::EpochMarker { .. } => {}
            }
        }
    }
}

/// Timeline metadata & layer index maintained by the PageServer.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Timeline {
    pub id: String,
    pub parent: Option<String>,
    pub fork_lsn: Lsn,
    pub last_record_lsn: Lsn,
    pub disk_consistent_lsn: Lsn,
    pub ephemeral: EphemeralLayer,
    /// Persisted delta layers sorted by ascending `end_lsn`.
    pub delta_layers: Vec<DeltaLayerMeta>,
    /// Persisted image layers sorted by ascending `lsn`.
    pub image_layers: Vec<ImageLayerMeta>,
    /// Monotonic counter for unique layer object IDs within this timeline.
    pub next_layer_seq: u64,
    /// Monotonic generation bumped on every S3 layer mutation (flush, compact, GC).
    #[cfg_attr(feature = "serde", serde(default))]
    pub index_generation: u64,
    /// Safekeeper Raft term of the leader that last published this timeline's S3 index.
    #[cfg_attr(feature = "serde", serde(default))]
    pub leader_term: u64,
    /// Lowest LSN strictly preserved on this timeline after GC deleted older layers.
    /// Reads at `fork_lsn < lsn < gc_cutoff_lsn` fail closed (`LsnGarbageCollected`).
    #[cfg_attr(feature = "serde", serde(default))]
    pub gc_cutoff_lsn: Lsn,
}

impl Timeline {
    pub fn new_root(id: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            parent: None,
            fork_lsn: 0,
            last_record_lsn: 0,
            disk_consistent_lsn: 0,
            ephemeral: EphemeralLayer::default(),
            delta_layers: Vec::new(),
            image_layers: Vec::new(),
            next_layer_seq: 1,
            index_generation: 0,
            leader_term: 0,
            gc_cutoff_lsn: 0,
        }
    }

    pub fn new_branch(id: impl Into<String>, parent: impl Into<String>, fork_lsn: Lsn) -> Self {
        Self {
            id: id.into(),
            parent: Some(parent.into()),
            fork_lsn,
            last_record_lsn: fork_lsn,
            disk_consistent_lsn: fork_lsn,
            ephemeral: EphemeralLayer::default(),
            delta_layers: Vec::new(),
            image_layers: Vec::new(),
            next_layer_seq: 1,
            index_generation: 0,
            leader_term: 0,
            gc_cutoff_lsn: 0,
        }
    }

    /// Number of delta layers accumulated since the latest image layer.
    pub fn deltas_since_last_image(&self) -> usize {
        let last_img_lsn = self.image_layers.last().map_or(self.fork_lsn, |i| i.lsn);
        self.delta_layers
            .iter()
            .filter(|d| d.end_lsn > last_img_lsn)
            .count()
    }

    /// Return a clean durable snapshot of this timeline containing ONLY S3-persisted layers
    /// (with empty ephemeral memory and `last_record_lsn == disk_consistent_lsn`).
    pub fn durable_snapshot(&self) -> Self {
        Self {
            id: self.id.clone(),
            parent: self.parent.clone(),
            fork_lsn: self.fork_lsn,
            last_record_lsn: self.disk_consistent_lsn,
            disk_consistent_lsn: self.disk_consistent_lsn,
            ephemeral: EphemeralLayer::default(),
            delta_layers: self.delta_layers.clone(),
            image_layers: self.image_layers.clone(),
            next_layer_seq: self.next_layer_seq,
            index_generation: self.index_generation,
            leader_term: self.leader_term,
            gc_cutoff_lsn: self.gc_cutoff_lsn,
        }
    }

    /// Effective minimum reconstructible LSN on this timeline (explicit `gc_cutoff_lsn` or
    /// inferred from missing base delta layers for backwards compatibility with older S3 indexes).
    pub fn effective_gc_cutoff(&self) -> Lsn {
        let inferred = if self.disk_consistent_lsn > self.fork_lsn {
            let has_base_delta = self
                .delta_layers
                .first()
                .is_some_and(|d| d.start_lsn <= self.fork_lsn.saturating_add(1));
            if !has_base_delta {
                self.image_layers.first().map_or(0, |i| i.lsn)
            } else {
                0
            }
        } else {
            0
        };
        self.gc_cutoff_lsn.max(inferred)
    }
}

/// Error returned by pure PageServer operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PageServerError {
    TimelineNotFound(String),
    TimelineAlreadyExists(String),
    TimelineHasChildren(String),
    InvalidForkLsn {
        requested: Lsn,
        max_available: Lsn,
    },
    LsnNotYetAvailable {
        requested: Lsn,
        available: Lsn,
    },
    LsnGarbageCollected {
        timeline: String,
        requested: Lsn,
        gc_cutoff_lsn: Lsn,
    },
    NonMonotonicLsn {
        got: Lsn,
        expected_gt: Lsn,
    },
    MissingWalGap {
        timeline: String,
        expected: Lsn,
        got: Lsn,
    },
    MissingLayerObject(LayerId),
}

impl std::fmt::Display for PageServerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TimelineNotFound(t) => write!(f, "timeline not found: {t}"),
            Self::TimelineAlreadyExists(t) => write!(f, "timeline already exists: {t}"),
            Self::TimelineHasChildren(t) => write!(f, "timeline still has child branches: {t}"),
            Self::InvalidForkLsn {
                requested,
                max_available,
            } => write!(
                f,
                "invalid fork_lsn {requested} > parent last_record_lsn {max_available}"
            ),
            Self::LsnNotYetAvailable {
                requested,
                available,
            } => write!(
                f,
                "requested LSN {requested} > timeline last_record_lsn {available}"
            ),
            Self::LsnGarbageCollected {
                timeline,
                requested,
                gc_cutoff_lsn,
            } => write!(
                f,
                "lsn_gc: requested LSN {requested} on timeline {timeline} was garbage collected (min available LSN {gc_cutoff_lsn})"
            ),
            Self::NonMonotonicLsn { got, expected_gt } => {
                write!(f, "non-monotonic WAL LSN {got} <= {expected_gt}")
            }
            Self::MissingWalGap {
                timeline,
                expected,
                got,
            } => write!(
                f,
                "missing WAL gap on timeline {timeline}: expected LSN {expected}, got {got}"
            ),
            Self::MissingLayerObject(id) => write!(f, "missing layer object in store: {id}"),
        }
    }
}

impl std::error::Error for PageServerError {}

/// Configuration knobs for flushing and compaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct PageServerConfig {
    /// Flush the in-memory ephemeral layer to S3 once it reaches this many page ops.
    pub flush_threshold_entries: usize,
    /// Trigger image-layer compaction once this many delta layers pile up since the last image.
    pub compaction_delta_threshold: usize,
}

impl Default for PageServerConfig {
    fn default() -> Self {
        Self {
            flush_threshold_entries: 32,
            compaction_delta_threshold: 4,
        }
    }
}

/// Pure sans-IO LSM PageServer managing multiple CoW-branched timelines.
///
/// Actual layer bytes live in an external object store (in-memory `BTreeMap` in PBTs,
/// or S3 / local disk cache in `alakir`), passed to read/compact calls via closures.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct PageServerCore {
    pub config: PageServerConfig,
    pub timelines: BTreeMap<String, Timeline>,
}

impl PageServerCore {
    pub fn new(config: PageServerConfig) -> Self {
        Self {
            config,
            timelines: BTreeMap::new(),
        }
    }

    pub fn create_root_timeline(&mut self, id: impl Into<String>) -> Result<(), PageServerError> {
        let id = id.into();
        if self.timelines.contains_key(&id) {
            return Err(PageServerError::TimelineAlreadyExists(id));
        }
        self.timelines.insert(id.clone(), Timeline::new_root(id));
        Ok(())
    }

    /// O(1) Copy-on-Write branch creation: creates zero layer copies on S3!
    /// If `fork_lsn` is `None`, forks at the parent's current `last_record_lsn`.
    pub fn branch_timeline(
        &mut self,
        new_id: impl Into<String>,
        parent_id: &str,
        fork_lsn: Option<Lsn>,
    ) -> Result<Lsn, PageServerError> {
        let new_id = new_id.into();
        if self.timelines.contains_key(&new_id) {
            return Err(PageServerError::TimelineAlreadyExists(new_id));
        }
        let parent = self
            .timelines
            .get(parent_id)
            .ok_or_else(|| PageServerError::TimelineNotFound(parent_id.to_string()))?;
        let chosen_lsn = fork_lsn.unwrap_or(parent.last_record_lsn);
        if chosen_lsn > parent.last_record_lsn {
            return Err(PageServerError::InvalidForkLsn {
                requested: chosen_lsn,
                max_available: parent.last_record_lsn,
            });
        }
        let parent_cutoff = parent.effective_gc_cutoff();
        if chosen_lsn > parent.fork_lsn && parent_cutoff > 0 && chosen_lsn < parent_cutoff {
            return Err(PageServerError::LsnGarbageCollected {
                timeline: parent_id.to_string(),
                requested: chosen_lsn,
                gc_cutoff_lsn: parent_cutoff,
            });
        }
        self.timelines.insert(
            new_id.clone(),
            Timeline::new_branch(new_id, parent_id.to_string(), chosen_lsn),
        );
        Ok(chosen_lsn)
    }

    /// Delete a leaf timeline (refuses to delete a timeline that still has child branches),
    /// returning all layer object IDs owned exclusively by that timeline for immediate cleanup.
    pub fn delete_timeline(&mut self, id: &str) -> Result<Vec<LayerId>, PageServerError> {
        if !self.timelines.contains_key(id) {
            return Err(PageServerError::TimelineNotFound(id.to_string()));
        }
        let has_children = self
            .timelines
            .values()
            .any(|t| t.parent.as_deref() == Some(id));
        if has_children {
            return Err(PageServerError::TimelineHasChildren(id.to_string()));
        }
        let removed = self.timelines.remove(id).unwrap();
        let mut owned: Vec<LayerId> = removed.delta_layers.into_iter().map(|d| d.id).collect();
        owned.extend(removed.image_layers.into_iter().map(|i| i.id));
        Ok(owned)
    }

    /// Ingest one committed WAL entry into `timeline_id`'s ephemeral layer.
    /// Returns `Some(LayerObject::Delta(...))` if the ephemeral layer reached `flush_threshold_entries`
    /// and was automatically frozen for S3 upload!
    pub fn ingest_wal(
        &mut self,
        timeline_id: &str,
        entry: &CommittedWalEntry,
    ) -> Result<Option<LayerObject>, PageServerError> {
        self.ingest_wal_with_flush(timeline_id, entry, true)
    }

    /// Ingest one committed WAL entry into `timeline_id`'s ephemeral layer, enforcing strict
    /// gapless LSN continuity (`entry.lsn == tl.last_record_lsn + 1`). When `allow_auto_flush`
    /// is false (follower PageServers), committed WAL stays buffered until the leader publishes
    /// immutable S3 layers and `merge_s3_timeline` adopts them.
    pub fn ingest_wal_with_flush(
        &mut self,
        timeline_id: &str,
        entry: &CommittedWalEntry,
        allow_auto_flush: bool,
    ) -> Result<Option<LayerObject>, PageServerError> {
        let threshold = self.config.flush_threshold_entries;
        let tl = self
            .timelines
            .get_mut(timeline_id)
            .ok_or_else(|| PageServerError::TimelineNotFound(timeline_id.to_string()))?;
        // Idempotent skip for already-ingested LSNs (safe across Safekeeper reconnects).
        if entry.lsn <= tl.last_record_lsn {
            return Ok(None);
        }
        let expected = tl.last_record_lsn.saturating_add(1);
        if entry.lsn != expected {
            return Err(PageServerError::MissingWalGap {
                timeline: timeline_id.to_string(),
                expected,
                got: entry.lsn,
            });
        }
        tl.ephemeral.push_wal(entry);
        tl.last_record_lsn = entry.lsn;
        if allow_auto_flush && tl.ephemeral.entry_count >= threshold {
            return self.flush_ephemeral(timeline_id);
        }
        Ok(None)
    }

    /// Merge a durable S3 timeline index (`disk_consistent_lsn`, `delta_layers`, `image_layers`)
    /// into this PageServer, preserving any strictly-contiguous local ephemeral tail above
    /// `remote.disk_consistent_lsn` and dropping stale/gapped ephemeral state so Safekeeper WAL
    /// can replay gaplessly right on top.
    ///
    /// Orders authority strictly by `(leader_term, index_generation, disk_consistent_lsn)` so a
    /// restarted leader with stale pre-GC local metadata ALWAYS adopts a newer term's post-GC S3
    /// layer list and never resurrects deleted S3 layer references!
    pub fn merge_s3_timeline(&mut self, remote: Timeline) -> bool {
        let durable = remote.durable_snapshot();
        match self.timelines.get_mut(&durable.id) {
            None => {
                self.timelines.insert(durable.id.clone(), durable);
                true
            }
            Some(local) => {
                let newer_term = durable.leader_term > local.leader_term;
                let same_term_newer = durable.leader_term == local.leader_term
                    && (durable.index_generation > local.index_generation
                        || durable.disk_consistent_lsn > local.disk_consistent_lsn
                        || (durable.disk_consistent_lsn == local.disk_consistent_lsn
                            && (durable.delta_layers != local.delta_layers
                                || durable.image_layers != local.image_layers)));
                if !newer_term && !same_term_newer {
                    return false;
                }
                local.parent = durable.parent;
                local.fork_lsn = durable.fork_lsn;
                local.disk_consistent_lsn = durable.disk_consistent_lsn;
                local.delta_layers = durable.delta_layers;
                local.image_layers = durable.image_layers;
                local.next_layer_seq = local.next_layer_seq.max(durable.next_layer_seq);
                local.index_generation = local.index_generation.max(durable.index_generation);
                local.leader_term = local.leader_term.max(durable.leader_term);
                local.gc_cutoff_lsn = durable.gc_cutoff_lsn;

                // Keep local ephemeral tail ONLY if it extends contiguously above `disk_consistent_lsn`.
                let contiguous_tail = !local.ephemeral.is_empty()
                    && local.ephemeral.end_lsn > local.disk_consistent_lsn
                    && local.ephemeral.start_lsn <= local.disk_consistent_lsn.saturating_add(1);
                if contiguous_tail {
                    local.last_record_lsn = local.ephemeral.end_lsn;
                } else {
                    local.ephemeral = EphemeralLayer::default();
                    local.last_record_lsn = local.disk_consistent_lsn;
                }
                true
            }
        }
    }

    /// Force-flush `timeline_id`'s in-memory ephemeral layer into an immutable `DeltaLayer`
    /// ready to upload to S3 (called on threshold, explicit checkpoint, or scale-to-zero suspend).
    pub fn flush_ephemeral(
        &mut self,
        timeline_id: &str,
    ) -> Result<Option<LayerObject>, PageServerError> {
        let tl = self
            .timelines
            .get_mut(timeline_id)
            .ok_or_else(|| PageServerError::TimelineNotFound(timeline_id.to_string()))?;
        if tl.ephemeral.is_empty() {
            return Ok(None);
        }
        let eph = std::mem::take(&mut tl.ephemeral);
        let seq = tl.next_layer_seq;
        tl.next_layer_seq = tl.next_layer_seq.saturating_add(1);
        let id = format!(
            "delta/{}/{:016x}-{:016x}-{:06}.json",
            tl.id, eph.start_lsn, eph.end_lsn, seq
        );
        let delta = DeltaLayer {
            id,
            timeline_id: tl.id.clone(),
            start_lsn: eph.start_lsn,
            end_lsn: eph.end_lsn,
            ops: eph.ops,
            rel_truncations: eph.rel_truncations,
        };
        let meta = delta.meta();
        tl.disk_consistent_lsn = tl.disk_consistent_lsn.max(delta.end_lsn);
        tl.delta_layers.push(meta);
        tl.index_generation = tl.index_generation.saturating_add(1);
        Ok(Some(LayerObject::Delta(delta)))
    }

    /// Core Neon `GetPage@LSN`: reconstruct the exact 4 KiB page for `(timeline_id, page_id)` at `lsn`.
    ///
    /// Walks backward through ephemeral → delta → image layers (and across parent timelines at
    /// `fork_lsn` for CoW branches), stopping at the first full page image, truncation, or
    /// `ImageLayer`, then replays collected byte deltas forward in LSN order.
    pub fn get_page_at_lsn<'a, F>(
        &self,
        timeline_id: &str,
        page_id: PageId,
        target_lsn: Lsn,
        mut load_layer: F,
    ) -> Result<Vec<u8>, PageServerError>
    where
        F: FnMut(&str) -> Option<&'a LayerObject>,
    {
        let start_tl = self
            .timelines
            .get(timeline_id)
            .ok_or_else(|| PageServerError::TimelineNotFound(timeline_id.to_string()))?;
        if target_lsn > start_tl.last_record_lsn {
            return Err(PageServerError::LsnNotYetAvailable {
                requested: target_lsn,
                available: start_tl.last_record_lsn,
            });
        }
        if target_lsn == 0 {
            return Ok(vec![0u8; PAGE_SIZE]);
        }

        let mut cur_tl_id = timeline_id.to_string();
        let mut cur_lsn = target_lsn;
        let mut deltas_rev: Vec<(u16, Vec<u8>)> = Vec::new();
        let mut base_image: Option<Vec<u8>> = None;

        'walk: while cur_lsn > 0 {
            let tl = self
                .timelines
                .get(&cur_tl_id)
                .ok_or_else(|| PageServerError::TimelineNotFound(cur_tl_id.clone()))?;

            // Fail closed if GC already pruned the deltas/images required to reconstruct `cur_lsn`!
            // Reads at `cur_lsn == tl.fork_lsn` hop directly into the parent timeline unaffected.
            let gc_cutoff = tl.effective_gc_cutoff();
            if cur_lsn > tl.fork_lsn && gc_cutoff > 0 && cur_lsn < gc_cutoff {
                return Err(PageServerError::LsnGarbageCollected {
                    timeline: cur_tl_id,
                    requested: cur_lsn,
                    gc_cutoff_lsn: gc_cutoff,
                });
            }

            // 1. Scan in-memory ephemeral layer for ops in (fork_lsn, cur_lsn].
            if !tl.ephemeral.is_empty()
                && cur_lsn > tl.fork_lsn
                && let Some(img) = scan_ops_descending(
                    tl.ephemeral.ops.get(&page_id),
                    tl.ephemeral.rel_truncations.get(&page_id.rel),
                    page_id.blkno,
                    tl.fork_lsn,
                    cur_lsn,
                    &mut deltas_rev,
                )
            {
                base_image = Some(img);
                break 'walk;
            }

            // 2. Locate the newest persisted ImageLayer on this timeline with fork_lsn < img.lsn <= cur_lsn.
            let stop_img = tl
                .image_layers
                .iter()
                .rev()
                .find(|i| i.lsn <= cur_lsn && i.lsn > tl.fork_lsn);
            let floor_lsn = stop_img.map_or(tl.fork_lsn, |i| i.lsn);

            // 3. Walk persisted DeltaLayers overlapping (floor_lsn, cur_lsn] in descending LSN order.
            for dmeta in tl.delta_layers.iter().rev() {
                if dmeta.end_lsn <= floor_lsn {
                    break;
                }
                if dmeta.start_lsn > cur_lsn || !dmeta.may_contain(page_id) {
                    continue;
                }
                let obj = load_layer(&dmeta.id)
                    .ok_or_else(|| PageServerError::MissingLayerObject(dmeta.id.clone()))?;
                let LayerObject::Delta(delta) = obj else {
                    return Err(PageServerError::MissingLayerObject(dmeta.id.clone()));
                };
                if let Some(img) = scan_ops_descending(
                    delta.ops.get(&page_id),
                    delta.rel_truncations.get(&page_id.rel),
                    page_id.blkno,
                    floor_lsn,
                    cur_lsn,
                    &mut deltas_rev,
                ) {
                    base_image = Some(img);
                    break 'walk;
                }
            }

            // 4. If an ImageLayer sits at `floor_lsn`, it is a complete snapshot of all live pages!
            if let Some(img_meta) = stop_img {
                let obj = load_layer(&img_meta.id)
                    .ok_or_else(|| PageServerError::MissingLayerObject(img_meta.id.clone()))?;
                let LayerObject::Image(img) = obj else {
                    return Err(PageServerError::MissingLayerObject(img_meta.id.clone()));
                };
                base_image = Some(
                    img.pages
                        .get(&page_id)
                        .cloned()
                        .unwrap_or_else(|| vec![0u8; PAGE_SIZE]),
                );
                break 'walk;
            }

            // 5. Reached fork_lsn with no base image: hop seamlessly into parent timeline at fork_lsn!
            if let Some(parent_id) = &tl.parent {
                cur_lsn = tl.fork_lsn;
                cur_tl_id = parent_id.clone();
            } else {
                base_image = Some(vec![0u8; PAGE_SIZE]);
                break 'walk;
            }
        }

        let mut page = base_image.unwrap_or_else(|| vec![0u8; PAGE_SIZE]);
        for (offset, patch) in deltas_rev.into_iter().rev() {
            let start = offset as usize;
            if start < PAGE_SIZE {
                let end = (start + patch.len()).min(PAGE_SIZE);
                page[start..end].copy_from_slice(&patch[..end - start]);
            }
        }
        Ok(page)
    }

    /// Collect all `PageId`s ever referenced on `timeline_id` (and its ancestor chain) up to `lsn`.
    pub fn collect_known_pages<'a, F>(
        &self,
        timeline_id: &str,
        target_lsn: Lsn,
        mut load_layer: F,
    ) -> Result<BTreeSet<PageId>, PageServerError>
    where
        F: FnMut(&str) -> Option<&'a LayerObject>,
    {
        let mut pages = BTreeSet::new();
        let mut cur_tl_id = timeline_id.to_string();
        let mut cur_lsn = target_lsn;

        while cur_lsn > 0 {
            let tl = self
                .timelines
                .get(&cur_tl_id)
                .ok_or_else(|| PageServerError::TimelineNotFound(cur_tl_id.clone()))?;

            if !tl.ephemeral.is_empty() && cur_lsn > tl.fork_lsn {
                for (&pid, ops) in &tl.ephemeral.ops {
                    if ops.iter().any(|(l, _)| *l > tl.fork_lsn && *l <= cur_lsn) {
                        pages.insert(pid);
                    }
                }
            }

            let stop_img = tl
                .image_layers
                .iter()
                .rev()
                .find(|i| i.lsn <= cur_lsn && i.lsn > tl.fork_lsn);
            let floor_lsn = stop_img.map_or(tl.fork_lsn, |i| i.lsn);

            for dmeta in tl.delta_layers.iter().rev() {
                if dmeta.end_lsn <= floor_lsn {
                    break;
                }
                if dmeta.start_lsn > cur_lsn {
                    continue;
                }
                let obj = load_layer(&dmeta.id)
                    .ok_or_else(|| PageServerError::MissingLayerObject(dmeta.id.clone()))?;
                if let LayerObject::Delta(delta) = obj {
                    for (&pid, ops) in &delta.ops {
                        if ops.iter().any(|(l, _)| *l > floor_lsn && *l <= cur_lsn) {
                            pages.insert(pid);
                        }
                    }
                }
            }

            if let Some(img_meta) = stop_img {
                let obj = load_layer(&img_meta.id)
                    .ok_or_else(|| PageServerError::MissingLayerObject(img_meta.id.clone()))?;
                if let LayerObject::Image(img) = obj {
                    pages.extend(img.pages.keys().copied());
                }
                break;
            }

            if let Some(parent_id) = &tl.parent {
                cur_lsn = tl.fork_lsn;
                cur_tl_id = parent_id.clone();
            } else {
                break;
            }
        }
        Ok(pages)
    }

    /// Materialize a new immutable `ImageLayer` at `timeline.disk_consistent_lsn` to collapse
    /// accumulated delta layers into an O(1) read boundary.
    pub fn compact_timeline<'a, F>(
        &mut self,
        timeline_id: &str,
        mut load_layer: F,
    ) -> Result<Option<LayerObject>, PageServerError>
    where
        F: FnMut(&str) -> Option<&'a LayerObject>,
    {
        let (target_lsn, already_has_img) = {
            let tl = self
                .timelines
                .get(timeline_id)
                .ok_or_else(|| PageServerError::TimelineNotFound(timeline_id.to_string()))?;
            let target = tl.disk_consistent_lsn;
            let already = target == 0
                || target <= tl.fork_lsn
                || tl.image_layers.last().is_some_and(|i| i.lsn >= target);
            (target, already)
        };
        if already_has_img {
            return Ok(None);
        }

        let known_pages = self.collect_known_pages(timeline_id, target_lsn, &mut load_layer)?;
        let mut materialized = BTreeMap::new();
        for pid in known_pages {
            let page = self.get_page_at_lsn(timeline_id, pid, target_lsn, &mut load_layer)?;
            if page.iter().any(|&b| b != 0) {
                materialized.insert(pid, page);
            }
        }

        let tl = self.timelines.get_mut(timeline_id).unwrap();
        let seq = tl.next_layer_seq;
        tl.next_layer_seq = tl.next_layer_seq.saturating_add(1);
        let id = format!("image/{}/{:016x}-{:06}.json", tl.id, target_lsn, seq);
        let img = ImageLayer {
            id,
            timeline_id: tl.id.clone(),
            lsn: target_lsn,
            pages: materialized,
        };
        tl.image_layers.push(img.meta());
        tl.index_generation = tl.index_generation.saturating_add(1);
        Ok(Some(LayerObject::Image(img)))
    }

    /// Plan & apply branch-safe reachability GC across all timelines!
    ///
    /// For each timeline `T`, `pitr_horizons[T]` specifies the oldest LSN that time-travel
    /// queries may still read (defaults to `T.disk_consistent_lsn` if omitted).
    /// Any active child branch's `fork_lsn` automatically pins `T` so GC NEVER deletes a
    /// layer still needed by a descendant branch.
    ///
    /// Returns the list of unreachable S3 layer object IDs that are now safe to delete.
    pub fn run_gc(&mut self, pitr_horizons: &BTreeMap<String, Lsn>) -> Vec<LayerId> {
        self.run_gc_for_timelines(pitr_horizons, None)
    }

    /// Same as [`Self::run_gc`], optionally restricting mutations to timelines in `allowed_timelines`
    /// (so a node only garbage-collects timelines for which it is the Safekeeper leader, while still
    /// honoring child-branch `fork_lsn` pins across ALL timelines!).
    pub fn run_gc_for_timelines(
        &mut self,
        pitr_horizons: &BTreeMap<String, Lsn>,
        allowed_timelines: Option<&BTreeSet<String>>,
    ) -> Vec<LayerId> {
        // Compute minimum child fork_lsn pinning each parent timeline.
        let mut min_child_fork: BTreeMap<String, Lsn> = BTreeMap::new();
        for tl in self.timelines.values() {
            if let Some(parent) = &tl.parent {
                min_child_fork
                    .entry(parent.clone())
                    .and_modify(|m| *m = (*m).min(tl.fork_lsn))
                    .or_insert(tl.fork_lsn);
            }
        }

        let mut to_delete = Vec::new();
        for tl in self.timelines.values_mut() {
            if let Some(allowed) = allowed_timelines
                && !allowed.contains(&tl.id)
            {
                continue;
            }
            let mut pin_lsn = pitr_horizons
                .get(&tl.id)
                .copied()
                .unwrap_or(tl.disk_consistent_lsn)
                .min(tl.disk_consistent_lsn);
            if let Some(&child_fork) = min_child_fork.get(&tl.id) {
                pin_lsn = pin_lsn.min(child_fork);
            }

            // Find the newest ImageLayer with `img.lsn <= pin_lsn`: every query at `>= pin_lsn`
            // is guaranteed to stop at or after this ImageLayer, so anything strictly older is dead!
            let Some(cutoff_lsn) = tl
                .image_layers
                .iter()
                .rev()
                .find(|i| i.lsn <= pin_lsn)
                .map(|i| i.lsn)
            else {
                continue;
            };

            let before_del = to_delete.len();
            let mut kept_deltas = Vec::with_capacity(tl.delta_layers.len());
            for d in tl.delta_layers.drain(..) {
                if d.end_lsn <= cutoff_lsn {
                    to_delete.push(d.id);
                } else {
                    kept_deltas.push(d);
                }
            }
            tl.delta_layers = kept_deltas;

            let mut kept_images = Vec::with_capacity(tl.image_layers.len());
            for i in tl.image_layers.drain(..) {
                if i.lsn < cutoff_lsn {
                    to_delete.push(i.id);
                } else {
                    kept_images.push(i);
                }
            }
            tl.image_layers = kept_images;
            if to_delete.len() > before_del {
                tl.gc_cutoff_lsn = tl.gc_cutoff_lsn.max(cutoff_lsn);
                tl.index_generation = tl.index_generation.saturating_add(1);
            }
        }
        to_delete
    }
}

/// Scan a single layer's page operations & relation truncations in `(floor_lsn, ceil_lsn]`
/// in descending LSN order. Pushes delta patches onto `deltas_rev` and returns `Some(base_image)`
/// as soon as a full `Image` or `Truncate` is encountered.
fn scan_ops_descending(
    page_ops: Option<&Vec<(Lsn, PageOp)>>,
    rel_truncs: Option<&Vec<(Lsn, u32)>>,
    blkno: u32,
    floor_lsn: Lsn,
    ceil_lsn: Lsn,
    deltas_rev: &mut Vec<(u16, Vec<u8>)>,
) -> Option<Vec<u8>> {
    // Find highest relevant TruncateRel LSN in (floor_lsn, ceil_lsn] that wipes `blkno`.
    let trunc_lsn = rel_truncs.and_then(|ts| {
        ts.iter()
            .rev()
            .find(|(l, nblocks)| *l > floor_lsn && *l <= ceil_lsn && blkno >= *nblocks)
            .map(|(l, _)| *l)
    });

    if let Some(ops) = page_ops {
        for (op_lsn, op) in ops.iter().rev() {
            if *op_lsn > ceil_lsn {
                continue;
            }
            if *op_lsn <= floor_lsn {
                break;
            }
            if let Some(tl) = trunc_lsn
                && *op_lsn < tl
            {
                return Some(vec![0u8; PAGE_SIZE]);
            }
            match op {
                PageOp::Image(bytes) => return Some(bytes.clone()),
                PageOp::Truncate => return Some(vec![0u8; PAGE_SIZE]),
                PageOp::Delta { offset, patch } => deltas_rev.push((*offset, patch.clone())),
            }
        }
    }

    if trunc_lsn.is_some() {
        return Some(vec![0u8; PAGE_SIZE]);
    }
    None
}
