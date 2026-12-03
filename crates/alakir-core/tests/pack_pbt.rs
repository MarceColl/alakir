//! Deterministic Property-Based Tests for `alakir_core::pack` (`ShardManifest` + `encode_pack`)
//! paired with `PageServerCore` compaction, branch-safe auto-GC, dormant eviction, leader fencing,
//! partial-flush crash recovery, and `DestroySelf` deletion.
//!
//! Pure, zero-dependency, deterministic across all seeds.

use std::collections::{BTreeMap, BTreeSet};

use alakir_core::pack::{ManifestMergeOutcome, ShardManifest, encode_pack, slice_pack_entry};
use alakir_core::pageserver::{LayerId, LayerObject, PageServerConfig, PageServerCore};
use alakir_core::safekeeper::{CommittedWalEntry, Lsn, PAGE_SIZE, PageId, WalRecord};

struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed ^ 0x9E37_79B9_7F4A_7C15)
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
        (self.next_u64() as usize) % upper
    }
}

fn page_with_byte(tag: u8) -> Vec<u8> {
    let mut p = vec![0u8; PAGE_SIZE];
    p[0] = tag;
    p[1] = tag.wrapping_mul(3);
    p[PAGE_SIZE - 1] = tag ^ 0xA5;
    p
}

/// Pure, deterministic payload bytes for a `LayerObject` used to verify byte-range slicing
/// inside `.bin` packfiles without external serialization dependencies.
fn encode_test_payload(layer_seq: u64, size_hint: usize) -> Vec<u8> {
    let len = size_hint.clamp(16, 512);
    let mut buf = vec![0x5Au8; len];
    buf[..8].copy_from_slice(&layer_seq.to_le_bytes());
    buf[len - 8..].copy_from_slice(&(!layer_seq).to_le_bytes());
    buf
}

fn decode_test_payload_seq(slice: &[u8]) -> Option<u64> {
    if slice.len() < 16 {
        return None;
    }
    let head = u64::from_le_bytes(slice[..8].try_into().ok()?);
    let tail = u64::from_le_bytes(slice[slice.len() - 8..].try_into().ok()?);
    if head == !tail { Some(head) } else { None }
}

#[test]
fn pbt_shard_packing_gc_repack_eviction_and_fencing() {
    for seed in 1..=100u64 {
        let mut rng = Rng::new(seed);

        // Simulated S3 object store (immutable `.bin` packfiles + fenced `ShardManifest`).
        let mut s3_packs: BTreeMap<String, Vec<u8>> = BTreeMap::new();
        let mut s3_manifest: Option<ShardManifest> = None;
        // Side table mapping deterministic payload sequence -> LayerObject (verifies exact slice).
        let mut payload_table: BTreeMap<u64, LayerObject> = BTreeMap::new();
        let mut layer_seq_by_id: BTreeMap<LayerId, u64> = BTreeMap::new();
        let mut next_payload_seq: u64 = 1;

        let mut s3_pack_puts = 0usize;
        let mut s3_manifest_puts = 0usize;
        let mut s3_pack_deletes = 0usize;
        let mut total_flushed_layers = 0usize;

        let cfg = PageServerConfig {
            flush_threshold_entries: 8,
            compaction_delta_threshold: 3,
        };
        let mut core = PageServerCore::new(cfg);
        let mut manifest = ShardManifest::new();
        let mut dirty_layers: Vec<LayerObject> = Vec::new();
        let mut layer_cache: BTreeMap<LayerId, LayerObject> = BTreeMap::new();
        let mut leader_term: u64 = 1;

        // Ground-truth oracle: tid -> (latest_lsn, page0_tag)
        let mut oracle: BTreeMap<String, (Lsn, u8)> = BTreeMap::new();
        let tids: Vec<String> = (0..6).map(|i| format!("app/Room/r-{i}")).collect();

        for _step in 0..60 {
            let action = rng.gen_range(100);
            if action < 48 {
                // Multi-DO write batch (1..=4 DOs).
                let n_writes = 1 + rng.gen_range(4);
                for _ in 0..n_writes {
                    let tid = tids[rng.gen_range(tids.len())].clone();
                    if !core.timelines.contains_key(&tid) {
                        if let Some(m_tl) = manifest.timelines.get(&tid) {
                            core.merge_s3_timeline(m_tl.clone());
                        } else {
                            core.create_root_timeline(&tid).unwrap();
                        }
                    }
                    let next_lsn = core.timelines[&tid].last_record_lsn + 1;
                    let tag = (rng.next_u64() as u8).max(1);
                    let entry = CommittedWalEntry {
                        lsn: next_lsn,
                        tx_id: next_lsn,
                        fence_token: leader_term,
                        records: vec![WalRecord::PageImage {
                            page_id: PageId::new(1, 0),
                            data: page_with_byte(tag),
                        }],
                    };
                    if let Some(delta) = core.ingest_wal_with_flush(&tid, &entry, true).unwrap() {
                        layer_cache.insert(delta.id().to_string(), delta.clone());
                        dirty_layers.push(delta);
                    }
                    oracle.insert(tid, (next_lsn, tag));
                }
            } else if action < 76 {
                // Packed shard flush + compaction + auto-GC + fragmented-pack repacking!
                let active_tids: Vec<String> = core.timelines.keys().cloned().collect();
                let mut touched = BTreeSet::new();
                for obj in &dirty_layers {
                    let tid = match obj {
                        LayerObject::Delta(d) => d.timeline_id.clone(),
                        LayerObject::Image(i) => i.timeline_id.clone(),
                    };
                    touched.insert(tid);
                }
                for tid in &active_tids {
                    if let Ok(Some(delta)) = core.flush_ephemeral(tid) {
                        layer_cache.insert(delta.id().to_string(), delta.clone());
                        dirty_layers.push(delta);
                        touched.insert(tid.clone());
                    }
                }

                // Compact any timeline over delta threshold, loading missing layers from S3 packs.
                for tid in &active_tids {
                    if let Some(tl) = core.timelines.get(tid)
                        && tl.deltas_since_last_image() >= cfg.compaction_delta_threshold
                    {
                        let needed: Vec<LayerId> = tl
                            .delta_layers
                            .iter()
                            .map(|d| d.id.clone())
                            .chain(tl.image_layers.iter().map(|i| i.id.clone()))
                            .collect();
                        for lid in needed {
                            if let std::collections::btree_map::Entry::Vacant(e) =
                                layer_cache.entry(lid.clone())
                            {
                                let pref = manifest.layer_locs.get(&lid).unwrap_or_else(|| {
                                    panic!("seed {seed}: missing PackRef {lid}")
                                });
                                let pack = s3_packs.get(&pref.pack_id).expect("pack exists in s3");
                                let slice = slice_pack_entry(pack, pref).expect("valid pack slice");
                                let seq = decode_test_payload_seq(slice).expect("valid payload");
                                let obj = payload_table[&seq].clone();
                                assert_eq!(obj.id(), lid);
                                e.insert(obj);
                            }
                        }
                        if let Ok(Some(img)) = core.compact_timeline(tid, |id| layer_cache.get(id))
                        {
                            layer_cache.insert(img.id().to_string(), img.clone());
                            dirty_layers.push(img);
                            touched.insert(tid.clone());
                        }
                    }
                }

                // Auto-GC: prune superseded layers <= latest ImageLayer.
                let mut pitr = BTreeMap::new();
                let mut allowed = BTreeSet::new();
                for (tid, tl) in &core.timelines {
                    if let Some(img) = tl.image_layers.last() {
                        pitr.insert(tid.clone(), img.lsn);
                        allowed.insert(tid.clone());
                    }
                }
                let gc_deleted = core.run_gc_for_timelines(&pitr, Some(&allowed));
                let gc_set: BTreeSet<LayerId> = gc_deleted.iter().cloned().collect();
                if !gc_deleted.is_empty() {
                    touched.extend(allowed);
                    dirty_layers.retain(|l| !gc_set.contains(l.id()));
                }

                // Build ONE single packfile for all dirty layers + fragmented pack survivors.
                let mut pack_items: Vec<(LayerId, Vec<u8>)> = Vec::new();
                let mut seen = BTreeSet::new();
                for obj in &dirty_layers {
                    let lid = obj.id().to_string();
                    if seen.insert(lid.clone()) {
                        let s = next_payload_seq;
                        next_payload_seq += 1;
                        payload_table.insert(s, obj.clone());
                        layer_seq_by_id.insert(lid.clone(), s);
                        let sz = 64 + (rng.gen_range(256));
                        pack_items.push((lid, encode_test_payload(s, sz)));
                    }
                }
                for (_, entries) in manifest.fragmented_packs(1, 2, 1, 4) {
                    for (lid, pref) in entries {
                        if !gc_set.contains(&lid) && seen.insert(lid.clone()) {
                            let pack = s3_packs.get(&pref.pack_id).expect("fragmented pack exists");
                            let raw = slice_pack_entry(pack, &pref).expect("valid entry").to_vec();
                            pack_items.push((lid, raw));
                        }
                    }
                }

                if pack_items.is_empty() && touched.is_empty() {
                    continue;
                }

                let (pack_id, next_seq) = manifest.peek_next_pack_id(leader_term);
                let (pack_bytes, new_locs) = encode_pack(&pack_id, &pack_items);

                // Step 1: Upload ONE immutable packfile.
                if !pack_bytes.is_empty() {
                    s3_packs.insert(pack_id.clone(), pack_bytes.clone());
                    s3_pack_puts += 1;
                    total_flushed_layers += pack_items.len();
                }

                // Inject occasional simulated crash AFTER pack PUT and BEFORE manifest PUT!
                if rng.gen_range(10) == 0 {
                    continue;
                }

                // Step 2: Publish ONE fenced manifest.json.
                let mut candidate = manifest.clone();
                candidate.leader_term = leader_term;
                candidate.generation += 1;
                if !pack_bytes.is_empty() {
                    candidate.next_pack_seq = candidate.next_pack_seq.max(next_seq);
                }
                for tid in &touched {
                    if let Some(tl) = core.timelines.get_mut(tid) {
                        tl.leader_term = leader_term;
                        candidate
                            .timelines
                            .insert(tid.clone(), tl.durable_snapshot());
                    }
                }
                let live_ids = candidate.live_layer_ids();
                let mut used = false;
                for (lid, pref) in new_locs {
                    if live_ids.contains(&lid) {
                        candidate.layer_locs.insert(lid, pref);
                        used = true;
                    }
                }
                if used {
                    candidate
                        .pack_sizes
                        .insert(pack_id.clone(), pack_bytes.len() as u64);
                }
                let dead_packs = candidate.prune_dead_refs();

                s3_manifest = Some(candidate.clone());
                s3_manifest_puts += 1;
                manifest = candidate;
                dirty_layers.clear();

                // Step 3: Delete dead packs strictly AFTER manifest durability.
                for dp in dead_packs {
                    s3_packs.remove(&dp);
                    s3_pack_deletes += 1;
                }

                // Drop local cache occasionally to force cold S3 byte-range reads!
                if rng.gen_range(3) == 0 {
                    layer_cache.clear();
                }
            } else if action < 86 {
                // Evict clean dormant timelines from RAM (`PageServerCore`), keeping them in manifest.
                let evictable: Vec<String> =
                    core.timelines
                        .iter()
                        .filter(|(tid, tl)| {
                            let has_dirty = dirty_layers.iter().any(|l| match l {
                                LayerObject::Delta(d) => d.timeline_id == **tid,
                                LayerObject::Image(i) => i.timeline_id == **tid,
                            });
                            !has_dirty
                                && tl.ephemeral.is_empty()
                                && tl.last_record_lsn == tl.disk_consistent_lsn
                                && manifest.timelines.get(&tl.id).is_some_and(|m| {
                                    m.disk_consistent_lsn >= tl.disk_consistent_lsn
                                })
                        })
                        .map(|(tid, _)| tid.clone())
                        .collect();
                for tid in evictable {
                    core.timelines.remove(&tid);
                }
            } else if action < 94 {
                // Simulate leader election (bump term) & verify deposed old leader is fenced!
                let stale_term = leader_term;
                leader_term += 1;
                if let Some(remote) = &s3_manifest {
                    let mut stale_leader = ShardManifest::new();
                    stale_leader.leader_term = stale_term;
                    let mut newer_remote = remote.clone();
                    newer_remote.leader_term = leader_term;
                    assert_eq!(
                        stale_leader.merge_remote(&newer_remote, stale_term),
                        ManifestMergeOutcome::Deposed {
                            remote_term: leader_term
                        }
                    );
                    assert!(!stale_leader.can_publish(stale_term));
                }
            } else {
                // DestroySelf one DO cleanly without corrupting siblings sharing its packfiles!
                let tid = tids[rng.gen_range(tids.len())].clone();
                if dirty_layers.is_empty()
                    && (core.timelines.contains_key(&tid) || manifest.timelines.contains_key(&tid))
                {
                    if let Some(rm) = core.timelines.remove(&tid) {
                        for d in rm.delta_layers {
                            layer_cache.remove(&d.id);
                        }
                        for i in rm.image_layers {
                            layer_cache.remove(&i.id);
                        }
                    }
                    oracle.remove(&tid);
                    if let Some(rm) = manifest.timelines.remove(&tid) {
                        for d in rm.delta_layers {
                            layer_cache.remove(&d.id);
                        }
                        for i in rm.image_layers {
                            layer_cache.remove(&i.id);
                        }
                        manifest.leader_term = leader_term;
                        manifest.generation += 1;
                        let dead_packs = manifest.prune_dead_refs();
                        s3_manifest = Some(manifest.clone());
                        s3_manifest_puts += 1;
                        for dp in dead_packs {
                            s3_packs.remove(&dp);
                            s3_pack_deletes += 1;
                        }
                    }
                }
            }

            // INVARIANT 1: Every layer referenced by durable `s3_manifest` resolves cleanly via
            // `slice_pack_entry` to its exact LayerObject inside a live packfile in `s3_packs`!
            if let Some(durable_m) = &s3_manifest {
                for lid in durable_m.live_layer_ids() {
                    let pref = durable_m
                        .layer_locs
                        .get(&lid)
                        .unwrap_or_else(|| panic!("seed {seed}: missing PackRef for live {lid}"));
                    let pack = s3_packs.get(&pref.pack_id).unwrap_or_else(|| {
                        panic!("seed {seed}: dangling pack {} for {lid}", pref.pack_id)
                    });
                    let sz = durable_m
                        .pack_sizes
                        .get(&pref.pack_id)
                        .copied()
                        .unwrap_or(0);
                    assert_eq!(sz, pack.len() as u64);
                    let slice = slice_pack_entry(pack, pref)
                        .unwrap_or_else(|| panic!("seed {seed}: out-of-bounds PackRef {pref:?}"));
                    let seq = decode_test_payload_seq(slice)
                        .unwrap_or_else(|| panic!("seed {seed}: corrupt pack slice for {lid}"));
                    assert_eq!(payload_table[&seq].id(), lid);
                }
            }

            // INVARIANT 2: Reconstruct every live DO's latest page0 and match against oracle!
            for (tid, &(want_lsn, want_tag)) in &oracle {
                let mut reader = core.clone();
                if !reader.timelines.contains_key(tid) {
                    let tl = manifest.timelines.get(tid).unwrap_or_else(|| {
                        panic!("seed {seed}: evicted {tid} missing from manifest")
                    });
                    reader.merge_s3_timeline(tl.clone());
                }
                let mut loaded: BTreeMap<LayerId, LayerObject> = layer_cache.clone();
                if let Some(tl) = reader.timelines.get(tid) {
                    for lid in tl
                        .delta_layers
                        .iter()
                        .map(|d| d.id.clone())
                        .chain(tl.image_layers.iter().map(|i| i.id.clone()))
                    {
                        if let std::collections::btree_map::Entry::Vacant(e) =
                            loaded.entry(lid.clone())
                        {
                            if let Some(pref) = manifest.layer_locs.get(&lid) {
                                let pack = s3_packs.get(&pref.pack_id).expect("pack in s3");
                                let slice = slice_pack_entry(pack, pref).expect("slice");
                                let seq = decode_test_payload_seq(slice).expect("valid payload");
                                e.insert(payload_table[&seq].clone());
                            } else if let Some(obj) = dirty_layers.iter().find(|o| o.id() == lid) {
                                e.insert(obj.clone());
                            }
                        }
                    }
                }
                let page = reader
                    .get_page_at_lsn(tid, PageId::new(1, 0), want_lsn, |id| loaded.get(id))
                    .unwrap_or_else(|e| panic!("seed {seed}: failed read {tid}@{want_lsn}: {e}"));
                assert_eq!(
                    page,
                    page_with_byte(want_tag),
                    "seed {seed}: page mismatch for {tid}"
                );
            }
        }

        // Verify packing amortized S3 PUTs and reclaimed dead packs cleanly!
        assert!(total_flushed_layers > 0);
        assert!(
            s3_pack_puts <= total_flushed_layers,
            "seed {seed}: pack PUTs ({s3_pack_puts}) > flushed layers ({total_flushed_layers})"
        );
        assert!(s3_manifest_puts > 0);
        let _ = s3_pack_deletes;
    }
}
