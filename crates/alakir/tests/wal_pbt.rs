mod common;

use std::collections::BTreeMap;
use std::fs::OpenOptions;
use std::io::Write;

use alakir::wal::WalStore;
use alakir_core::raft::{HardState, LogEntry, LogPayload, MembershipConfig, Snapshot};
use alakir_core::state::{ClusterState, Command};
use alakir_core::types::{NodeId, NodeRole, Resources, SecretName};
use common::TempDir;

struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_add(0x9e37_79b9_7f4a_7c15))
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn range(&mut self, lo: u64, hi: u64) -> u64 {
        lo + (self.next_u64() % (hi - lo))
    }
}

#[test]
fn pbt_wal_crash_truncate_snapshot_recovery() {
    for seed in 0..40u64 {
        let mut rng = Rng::new(seed ^ 0x57A1_0001);
        let tmp = TempDir::new(&format!("pbt-{seed}"));
        let (mut wal, initial) = WalStore::open(&tmp.0).unwrap();
        assert_eq!(initial.hard_state.current_term, 0);
        assert!(initial.snapshot.is_none());
        assert!(initial.entries.is_empty());

        let mut model_hs = HardState {
            current_term: 0,
            voted_for: None,
        };
        let mut model_snap: Option<Snapshot<ClusterState>> = None;
        let mut model_entries: Vec<LogEntry<Command>> = Vec::new();
        let mut model_state = ClusterState::new();
        let mut snap_idx = 0u64;

        for step in 0..40u64 {
            match rng.range(0, 6) {
                0 => {
                    // Persist HardState.
                    model_hs.current_term += rng.range(0, 2);
                    model_hs.voted_for = if rng.range(0, 2) == 0 {
                        None
                    } else {
                        Some(NodeId(rng.range(1, 4)))
                    };
                    wal.persist_hard_state(&model_hs).unwrap();
                }
                1 | 2 => {
                    // Append 1..4 entries.
                    let count = rng.range(1, 4);
                    let mut batch = Vec::new();
                    for _ in 0..count {
                        let next_idx = model_entries.last().map_or(snap_idx + 1, |e| e.index + 1);
                        let cmd = if next_idx == 1 {
                            Command::AddNode {
                                id: NodeId(1),
                                role: NodeRole::Voter,
                                wg_pubkey: "pub-1".into(),
                                control_addr: "127.0.0.1:7400".into(),
                                labels: BTreeMap::new(),
                                capacity: Resources::new(2048, 2000),
                            }
                        } else {
                            Command::SetSecret {
                                name: SecretName(format!("k-{next_idx}")),
                                encrypted_blob: vec![next_idx as u8; 4],
                            }
                        };
                        let entry = LogEntry {
                            index: next_idx,
                            term: model_hs.current_term.max(1),
                            payload: LogPayload::Command(cmd),
                        };
                        model_entries.push(entry.clone());
                        batch.push(entry);
                    }
                    wal.persist_entries(&batch).unwrap();
                }
                3 => {
                    // Truncate tail entries (simulating Raft log conflict rollback).
                    if let Some(last) = model_entries.last() {
                        let cut = rng.range(snap_idx + 1, last.index + 1);
                        wal.truncate_from(cut).unwrap();
                        model_entries.retain(|e| e.index < cut);
                    }
                }
                4 => {
                    // Persist snapshot at a random live entry.
                    if !model_entries.is_empty() {
                        let pick_pos = rng.range(0, model_entries.len() as u64) as usize;
                        for e in &model_entries[..=pick_pos] {
                            if let LogPayload::Command(c) = &e.payload {
                                model_state = model_state.apply(c);
                            }
                        }
                        let chosen = &model_entries[pick_pos];
                        let snap = Snapshot {
                            last_included_index: chosen.index,
                            last_included_term: chosen.term,
                            config: MembershipConfig::new([NodeId(1)]),
                            data: model_state.clone(),
                        };
                        wal.persist_snapshot(&snap).unwrap();
                        snap_idx = snap.last_included_index;
                        model_snap = Some(snap);
                        model_entries.retain(|e| e.index > snap_idx);
                    }
                }
                _ => {
                    // Simulate power loss: drop WAL, optionally inject a torn tail record, reopen!
                    drop(wal);
                    let wal_path = tmp.0.join("raft.wal");
                    match rng.range(0, 3) {
                        0 => {
                            // Partial JSON line without newline.
                            let mut f = OpenOptions::new()
                                .create(true)
                                .append(true)
                                .open(&wal_path)
                                .unwrap();
                            f.write_all(b"deadbeef {\"Entry\":{\"index\":999").unwrap();
                        }
                        1 => {
                            // Complete line with corrupted CRC.
                            let mut f = OpenOptions::new()
                                .create(true)
                                .append(true)
                                .open(&wal_path)
                                .unwrap();
                            writeln!(f, "00000000 {{\"TruncateFrom\":1}}").unwrap();
                        }
                        _ => {}
                    }

                    let (reopened, loaded) = WalStore::open(&tmp.0).unwrap();
                    assert_eq!(loaded.hard_state, model_hs, "seed={seed} step={step} hs");
                    assert_eq!(loaded.snapshot, model_snap, "seed={seed} step={step} snap");
                    assert_eq!(
                        loaded.entries, model_entries,
                        "seed={seed} step={step} entries"
                    );
                    wal = reopened;
                }
            }
        }

        // Final reopen check.
        drop(wal);
        let (_wal, loaded) = WalStore::open(&tmp.0).unwrap();
        assert_eq!(loaded.hard_state, model_hs, "seed={seed} final hs");
        assert_eq!(loaded.snapshot, model_snap, "seed={seed} final snap");
        assert_eq!(loaded.entries, model_entries, "seed={seed} final entries");
    }
}

#[test]
fn test_wal_rejects_mid_file_corruption() {
    let tmp = TempDir::new("mid-corrupt");
    let (mut wal, _) = WalStore::open(&tmp.0).unwrap();
    let e1 = LogEntry {
        index: 1,
        term: 1,
        payload: LogPayload::Noop,
    };
    let e2 = LogEntry {
        index: 2,
        term: 1,
        payload: LogPayload::Noop,
    };
    wal.persist_entries(&[e1, e2]).unwrap();
    drop(wal);

    // Corrupt a byte in the FIRST binary WAL record (not EOF!).
    let wal_path = tmp.0.join("raft.wal");
    let mut contents = std::fs::read(&wal_path).unwrap();
    contents[0] ^= 0xFF;
    std::fs::write(&wal_path, contents).unwrap();

    let err = WalStore::open(&tmp.0)
        .err()
        .expect("must fail on mid-file corruption");
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
}

#[test]
fn test_wal_binary_cbor_compaction_and_legacy_json_compat() {
    use alakir::wal::GenericWalStore;
    use alakir_core::safekeeper::{PageId, SafekeeperCmd, WalEntry, WalHorizon, WalRecord};

    // 1. Binary CBOR WAL encodes a 4 KiB PageImage in ~4.2 KiB (vs ~14.5 KiB JSON!).
    let tmp = TempDir::new("wal-bin-size");
    let (mut sk_wal, _) = GenericWalStore::<SafekeeperCmd, WalHorizon>::open(&tmp.0).unwrap();
    let page = (0..4096u32).map(|i| (i % 251) as u8).collect::<Vec<u8>>();
    sk_wal
        .persist_entries(&[LogEntry {
            index: 1,
            term: 1,
            payload: LogPayload::Command(SafekeeperCmd::Append(WalEntry {
                fence_token: 1,
                tx_id: 1,
                expected_lsn: Some(0),
                records: vec![WalRecord::PageImage {
                    page_id: PageId::new(1, 0),
                    data: page.clone(),
                }],
            })),
        }])
        .unwrap();
    let wal_len = std::fs::metadata(tmp.0.join("raft.wal")).unwrap().len();
    assert!(
        wal_len < 4_400,
        "binary CBOR WAL for 4 KiB PageImage should be < 4400 bytes, got {wal_len}"
    );
    drop(sk_wal);

    // Reopen and verify exact byte-for-byte round-trip.
    let (_sk_wal, loaded) = GenericWalStore::<SafekeeperCmd, WalHorizon>::open(&tmp.0).unwrap();
    assert_eq!(loaded.entries.len(), 1);
    match &loaded.entries[0].payload {
        LogPayload::Command(SafekeeperCmd::Append(we)) => match &we.records[0] {
            WalRecord::PageImage { data, .. } => assert_eq!(data, &page),
            other => panic!("unexpected record: {other:?}"),
        },
        other => panic!("unexpected payload: {other:?}"),
    }

    // 2. Legacy `snapshot.json` + JSON-line `raft.wal` upgrades seamlessly on open!
    let leg = TempDir::new("wal-legacy-json");
    let snap = Snapshot {
        last_included_index: 5,
        last_included_term: 2,
        config: MembershipConfig::new([NodeId(1)]),
        data: ClusterState::new(),
    };
    std::fs::write(
        leg.0.join("snapshot.json"),
        serde_json::to_vec(&snap).unwrap(),
    )
    .unwrap();
    let (_w, loaded_leg) = WalStore::open(&leg.0).unwrap();
    assert_eq!(loaded_leg.snapshot, Some(snap));
}
