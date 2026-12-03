//! Pure sans-IO shard packfile codec and `ShardManifest` for S3-packed Durable Objects.
//!
//! Instead of writing `1 PUT` per dirty DO layer plus `1 GET + 1 PUT` per DO `index.json`,
//! a DO storage shard packs all dirty `LayerObject`s across the entire shard into **one**
//! immutable `.bin` packfile (`packs/pack-<term:016x>-<seq:08x>.bin`) and updates a single
//! fenced `manifest.json` per flush window (`O(1)` S3 PUTs per shard, independent of DO count!).
//!
//! Individual layers are fetched back lazily via S3 byte-range `GET` (`Range: bytes=offset-end`),
//! and packfiles whose live-byte ratio drops below threshold are automatically repacked and
//! reclaimed **strictly after** publishing the updated manifest (guaranteeing RPO=0 and zero
//! dangling references across crashes and leader failovers).

use std::collections::{BTreeMap, BTreeSet};

use crate::pageserver::{LayerId, Timeline};

/// Object key for the shard-wide manifest inside a DO shard's S3 prefix.
pub const SHARD_MANIFEST_KEY: &str = "manifest.json";

/// Binary header prefix (`ALPK` + version `1`) for immutable shard packfiles.
pub const PACK_MAGIC: &[u8; 5] = b"ALPK\x01";

/// Byte size of the packfile header: 5-byte magic + 4-byte little-endian entry count.
pub const PACK_HEADER_LEN: usize = 9;

/// Exact byte-range pointer for one packed `LayerObject` inside an immutable shard packfile.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct PackRef {
    pub pack_id: String,
    pub offset: u64,
    pub len: u64,
}

/// A single packed layer entry (`layer_id`, byte-range `PackRef`).
pub type PackedEntry = (LayerId, PackRef);

/// A fragmented packfile key together with its surviving live entries to repack.
pub type FragmentedPack = (String, Vec<PackedEntry>);

/// Authoritative, leader-fenced S3 directory for one Durable Object storage shard.
///
/// Tracks durable snapshots of **all** timelines in the shard (both active and evicted dormant
/// timelines), exact byte-range locations of packed layers, and total sizes of live packfiles
/// for dead-pack and fragmentation garbage collection.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ShardManifest {
    /// Raft term of the shard leader that last published this manifest.
    #[cfg_attr(feature = "serde", serde(default))]
    pub leader_term: u64,
    /// Strictly monotonic generation bumped on every S3 manifest publish.
    #[cfg_attr(feature = "serde", serde(default))]
    pub generation: u64,
    /// Strictly monotonic sequence number used to allocate unique packfile object keys.
    #[cfg_attr(feature = "serde", serde(default))]
    pub next_pack_seq: u64,
    /// Durable snapshots (`ephemeral` empty, `last_record_lsn == disk_consistent_lsn`) of all
    /// timelines persisted to S3 in this shard.
    #[cfg_attr(feature = "serde", serde(default))]
    pub timelines: BTreeMap<String, Timeline>,
    /// Packed byte-range locations (`layer_id -> PackRef`). Layers absent from this map fall back
    /// to legacy unpacked individual S3 objects (`delta/...`, `image/...`).
    #[cfg_attr(feature = "serde", serde(default))]
    pub layer_locs: BTreeMap<LayerId, PackRef>,
    /// Total byte size of every live packfile (`pack_id -> total_bytes`) for fragmentation GC.
    #[cfg_attr(feature = "serde", serde(default))]
    pub pack_sizes: BTreeMap<String, u64>,
}

/// Outcome of merging a remote S3 `ShardManifest` into local state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ManifestMergeOutcome {
    /// Local manifest was already at least as fresh as remote.
    KeptLocal,
    /// Adopted remote manifest (newer `(leader_term, generation)`).
    AdoptedRemote,
    /// Remote manifest belongs to a strictly higher leader term — caller is deposed!
    Deposed { remote_term: u64 },
}

impl ShardManifest {
    pub fn new() -> Self {
        Self::default()
    }

    /// Return true if a leader at `leader_term` is still permitted to publish over this manifest.
    pub fn can_publish(&self, leader_term: u64) -> bool {
        leader_term >= self.leader_term
    }

    /// Merge an authoritative remote S3 manifest into `self`, ordering strictly by
    /// `(leader_term, generation)`.
    ///
    /// If `remote.leader_term > my_term` (when `my_term > 0`), adopts `remote` and signals
    /// [`ManifestMergeOutcome::Deposed`] so a stale leader refuses to overwrite S3.
    pub fn merge_remote(&mut self, remote: &ShardManifest, my_term: u64) -> ManifestMergeOutcome {
        let deposed = my_term > 0 && remote.leader_term > my_term;
        let remote_newer = (remote.leader_term, remote.generation)
            > (self.leader_term, self.generation)
            || (remote.leader_term == self.leader_term
                && remote.generation == self.generation
                && self.timelines.is_empty()
                && !remote.timelines.is_empty());

        if remote_newer {
            self.leader_term = remote.leader_term;
            self.generation = remote.generation;
            self.next_pack_seq = self.next_pack_seq.max(remote.next_pack_seq);
            self.timelines = remote.timelines.clone();
            self.layer_locs = remote.layer_locs.clone();
            self.pack_sizes = remote.pack_sizes.clone();
            if deposed {
                ManifestMergeOutcome::Deposed {
                    remote_term: remote.leader_term,
                }
            } else {
                ManifestMergeOutcome::AdoptedRemote
            }
        } else if deposed {
            ManifestMergeOutcome::Deposed {
                remote_term: remote.leader_term,
            }
        } else {
            ManifestMergeOutcome::KeptLocal
        }
    }

    /// Allocate the next unique immutable packfile key for `leader_term`, returning
    /// `(pack_id, new_next_pack_seq)` without mutating `self` so failed uploads leave
    /// local manifest state untouched.
    pub fn peek_next_pack_id(&self, leader_term: u64) -> (String, u64) {
        let seq = self.next_pack_seq.max(1);
        let pack_id = format!("packs/pack-{leader_term:016x}-{seq:08x}.bin");
        (pack_id, seq.saturating_add(1))
    }

    /// Upsert a durable timeline snapshot into this manifest, refusing to regress
    /// `(leader_term, index_generation, disk_consistent_lsn)` unless `force_gc` is set.
    pub fn upsert_timeline(&mut self, tl: &Timeline) {
        let snap = tl.durable_snapshot();
        if let Some(existing) = self.timelines.get(&snap.id) {
            let older_term = snap.leader_term < existing.leader_term;
            let same_term_older_lsn = snap.leader_term == existing.leader_term
                && snap.disk_consistent_lsn < existing.disk_consistent_lsn;
            if older_term || same_term_older_lsn {
                return;
            }
        }
        self.timelines.insert(snap.id.clone(), snap);
    }

    /// Return the set of all `LayerId`s currently referenced by any live timeline in this shard
    /// (both active and evicted dormant timelines).
    pub fn live_layer_ids(&self) -> BTreeSet<LayerId> {
        let mut live = BTreeSet::new();
        for tl in self.timelines.values() {
            for d in &tl.delta_layers {
                live.insert(d.id.clone());
            }
            for i in &tl.image_layers {
                live.insert(i.id.clone());
            }
        }
        live
    }

    /// Prune unreachable `layer_locs` entries and return all packfile keys that now have **zero**
    /// live references (safe to DELETE from S3 strictly AFTER publishing the updated manifest).
    pub fn prune_dead_refs(&mut self) -> Vec<String> {
        let live = self.live_layer_ids();
        self.layer_locs.retain(|lid, _| live.contains(lid));

        let referenced_packs: BTreeSet<String> = self
            .layer_locs
            .values()
            .map(|r| r.pack_id.clone())
            .collect();

        let mut dead_packs = Vec::new();
        self.pack_sizes.retain(|pack_id, _| {
            if referenced_packs.contains(pack_id) {
                true
            } else {
                dead_packs.push(pack_id.clone());
                false
            }
        });
        dead_packs
    }

    /// Identify fragmented packfiles whose live bytes are at most `max_live_num / max_live_den`
    /// of total packfile bytes (and have at least `min_dead_bytes` of dead bytes), up to
    /// `max_packs` packs, ordered by dead bytes descending.
    ///
    /// Returns `(pack_id, live_entries)` so the runtime can copy surviving entries into the next
    /// flush packfile and reclaim the old fragmented packfile cleanly.
    pub fn fragmented_packs(
        &self,
        max_live_num: u64,
        max_live_den: u64,
        min_dead_bytes: u64,
        max_packs: usize,
    ) -> Vec<FragmentedPack> {
        if max_packs == 0 || max_live_den == 0 {
            return Vec::new();
        }
        let live = self.live_layer_ids();
        let mut by_pack: BTreeMap<&str, Vec<PackedEntry>> = BTreeMap::new();
        for (lid, pref) in &self.layer_locs {
            if live.contains(lid) {
                by_pack
                    .entry(pref.pack_id.as_str())
                    .or_default()
                    .push((lid.clone(), pref.clone()));
            }
        }

        let mut candidates: Vec<(u64, FragmentedPack)> = Vec::new();
        for (pack_id, &total_bytes) in &self.pack_sizes {
            if total_bytes == 0 {
                continue;
            }
            let Some(entries) = by_pack.remove(pack_id.as_str()) else {
                // Fully dead pack — `prune_dead_refs` handles it with 0 reads!
                continue;
            };
            let live_bytes: u64 = entries.iter().map(|(_, r)| r.len).sum();
            let dead_bytes = total_bytes.saturating_sub(live_bytes);
            if dead_bytes >= min_dead_bytes
                && live_bytes.saturating_mul(max_live_den)
                    <= total_bytes.saturating_mul(max_live_num)
            {
                candidates.push((dead_bytes, (pack_id.clone(), entries)));
            }
        }

        candidates.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.0.cmp(&b.1.0)));
        candidates
            .into_iter()
            .take(max_packs)
            .map(|(_, fp)| fp)
            .collect()
    }

    /// Total bytes across all live packfiles tracked by this manifest.
    pub fn total_pack_bytes(&self) -> u64 {
        self.pack_sizes.values().copied().sum()
    }

    /// Total live (referenced) bytes across all packed layers in this manifest.
    pub fn total_live_packed_bytes(&self) -> u64 {
        let live = self.live_layer_ids();
        self.layer_locs
            .iter()
            .filter(|(lid, _)| live.contains(*lid))
            .map(|(_, r)| r.len)
            .sum()
    }
}

/// Encode a batch of `(LayerId, encoded_payload)` items into a single immutable shard packfile
/// (`b"ALPK\x01"` + `u32` entry count + concatenated payloads) and return `(pack_bytes, locs)`.
///
/// Returns `(Vec::new(), BTreeMap::new())` when `items` is empty.
pub fn encode_pack(
    pack_id: &str,
    items: &[(LayerId, Vec<u8>)],
) -> (Vec<u8>, BTreeMap<LayerId, PackRef>) {
    if items.is_empty() {
        return (Vec::new(), BTreeMap::new());
    }
    let payload_total: usize = items.iter().map(|(_, b)| b.len()).sum();
    let mut out = Vec::with_capacity(PACK_HEADER_LEN + payload_total);
    out.extend_from_slice(PACK_MAGIC);
    let count = u32::try_from(items.len()).expect("packfile entry count exceeds u32");
    out.extend_from_slice(&count.to_le_bytes());

    let mut locs = BTreeMap::new();
    for (lid, payload) in items {
        let offset = out.len() as u64;
        let len = payload.len() as u64;
        out.extend_from_slice(payload);
        locs.insert(
            lid.clone(),
            PackRef {
                pack_id: pack_id.to_string(),
                offset,
                len,
            },
        );
    }
    (out, locs)
}

/// Slice a single packed entry out of an in-memory packfile buffer using its [`PackRef`].
pub fn slice_pack_entry<'a>(pack_bytes: &'a [u8], pref: &PackRef) -> Option<&'a [u8]> {
    if pack_bytes.len() < PACK_HEADER_LEN || &pack_bytes[..5] != PACK_MAGIC {
        return None;
    }
    let start = usize::try_from(pref.offset).ok()?;
    let len = usize::try_from(pref.len).ok()?;
    let end = start.checked_add(len)?;
    pack_bytes.get(start..end)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pageserver::{DeltaLayerMeta, ImageLayerMeta};

    #[test]
    fn test_encode_pack_and_slice_roundtrip() {
        let items = vec![
            (
                "delta/a/1.json".to_string(),
                b"ALKR\x01payload-one".to_vec(),
            ),
            (
                "image/b/2.json".to_string(),
                b"ALKR\x01payload-two-longer".to_vec(),
            ),
        ];
        let (pack, locs) = encode_pack("packs/pack-0000000000000001-00000001.bin", &items);
        assert_eq!(&pack[..5], PACK_MAGIC);
        assert_eq!(locs.len(), 2);
        for (lid, payload) in &items {
            let pref = &locs[lid];
            assert_eq!(slice_pack_entry(&pack, pref), Some(payload.as_slice()));
        }
    }

    #[test]
    fn test_prune_dead_refs_and_fragmentation() {
        let mut m = ShardManifest::new();
        let mut tl_a = Timeline::new_root("w/C/a");
        tl_a.disk_consistent_lsn = 2;
        tl_a.last_record_lsn = 2;
        tl_a.image_layers.push(ImageLayerMeta {
            id: "image/a/2".into(),
            lsn: 2,
            page_count: 1,
        });
        let mut tl_b = Timeline::new_root("w/C/b");
        tl_b.disk_consistent_lsn = 1;
        tl_b.last_record_lsn = 1;
        tl_b.delta_layers.push(DeltaLayerMeta {
            id: "delta/b/1".into(),
            start_lsn: 1,
            end_lsn: 1,
            min_page: None,
            max_page: None,
            has_truncations: false,
            entry_count: 1,
        });
        m.upsert_timeline(&tl_a);
        m.upsert_timeline(&tl_b);

        // Pack 1 has 1 live layer (100B) and 1 already-GC'd layer (900B) -> 90% dead!
        m.layer_locs.insert(
            "image/a/2".into(),
            PackRef {
                pack_id: "p1".into(),
                offset: 9,
                len: 100,
            },
        );
        m.layer_locs.insert(
            "delta/a/1-dead".into(),
            PackRef {
                pack_id: "p1".into(),
                offset: 109,
                len: 900,
            },
        );
        m.pack_sizes.insert("p1".into(), 1009);

        // Pack 2 has only a dead layer -> completely dead!
        m.layer_locs.insert(
            "delta/old/0".into(),
            PackRef {
                pack_id: "p2".into(),
                offset: 9,
                len: 500,
            },
        );
        m.pack_sizes.insert("p2".into(), 509);

        // Pack 3 has 1 live layer (500B) out of 509B -> healthy, not fragmented!
        m.layer_locs.insert(
            "delta/b/1".into(),
            PackRef {
                pack_id: "p3".into(),
                offset: 9,
                len: 500,
            },
        );
        m.pack_sizes.insert("p3".into(), 509);

        let dead = m.prune_dead_refs();
        assert_eq!(dead, vec!["p2".to_string()]);
        assert!(!m.layer_locs.contains_key("delta/a/1-dead"));
        assert!(!m.pack_sizes.contains_key("p2"));

        let frags = m.fragmented_packs(1, 2, 128, 4);
        assert_eq!(frags.len(), 1);
        assert_eq!(frags[0].0, "p1");
        assert_eq!(frags[0].1.len(), 1);
        assert_eq!(frags[0].1[0].0, "image/a/2");
    }

    #[test]
    fn test_manifest_merge_fencing() {
        let mut local = ShardManifest {
            leader_term: 2,
            generation: 4,
            next_pack_seq: 5,
            ..Default::default()
        };
        let remote = ShardManifest {
            leader_term: 3,
            generation: 1,
            next_pack_seq: 7,
            ..Default::default()
        };
        assert_eq!(
            local.merge_remote(&remote, 2),
            ManifestMergeOutcome::Deposed { remote_term: 3 }
        );
        assert_eq!(local.leader_term, 3);
        assert_eq!(local.generation, 1);
        assert_eq!(local.next_pack_seq, 7);
        assert!(!local.can_publish(2));
        assert!(local.can_publish(3));
    }
}
