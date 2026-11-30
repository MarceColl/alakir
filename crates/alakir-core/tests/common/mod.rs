#![allow(dead_code)]

use alakir_core::raft::{HardState, LogEntry, PersistEffect, Snapshot};

/// In-memory durable WAL + snapshot mirror for deterministic Raft & cluster simulation tests.
#[derive(Clone)]
pub struct MemWal<C, S> {
    pub hard_state: HardState,
    pub snapshot: Option<Snapshot<S>>,
    pub entries: Vec<LogEntry<C>>,
}

impl<C: Clone, S: Clone> MemWal<C, S> {
    pub fn new() -> Self {
        Self {
            hard_state: HardState::default(),
            snapshot: None,
            entries: Vec::new(),
        }
    }

    pub fn apply(&mut self, eff: &PersistEffect<C, S>) {
        match eff {
            PersistEffect::HardState(hs) => self.hard_state = hs.clone(),
            PersistEffect::TruncateEntriesFrom(idx) => {
                self.entries.retain(|e| e.index < *idx);
            }
            PersistEffect::Entries(new_entries) => {
                for e in new_entries {
                    if let Some(pos) = self.entries.iter().position(|x| x.index == e.index) {
                        self.entries[pos] = e.clone();
                    } else {
                        self.entries.push(e.clone());
                    }
                }
                self.entries.sort_by_key(|e| e.index);
            }
            PersistEffect::Snapshot(snap) => {
                self.entries.retain(|e| e.index > snap.last_included_index);
                self.snapshot = Some(snap.clone());
            }
        }
    }
}

/// Deterministic SplitMix64 PRNG with swarm-testing helpers.
#[derive(Debug, Clone)]
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Self(seed.wrapping_add(0x9e37_79b9_7f4a_7c15))
    }

    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    pub fn range(&mut self, lo: u64, hi_exclusive: u64) -> u64 {
        debug_assert!(lo < hi_exclusive);
        lo + (self.next_u64() % (hi_exclusive - lo))
    }

    pub fn chance(&mut self, num: u64, den: u64) -> bool {
        self.range(0, den) < num
    }

    pub fn coin(&mut self) -> bool {
        (self.next_u64() & 1) == 1
    }

    pub fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        let idx = self.range(0, items.len() as u64) as usize;
        &items[idx]
    }

    /// Swarm-testing weight sampler: either disables a feature (0) with 50% probability,
    /// or assigns a randomized positive weight in `1..=max_weight`.
    pub fn swarm_weight(&mut self, max_weight: u64) -> u64 {
        if self.coin() {
            0
        } else {
            self.range(1, max_weight + 1)
        }
    }

    /// Weighted choice over `(tag, weight)` pairs; returns `None` if all weights are 0.
    pub fn weighted_pick<T: Copy>(&mut self, choices: &[(T, u64)]) -> Option<T> {
        let total: u64 = choices.iter().map(|&(_, w)| w).sum();
        if total == 0 {
            return None;
        }
        let mut target = self.range(0, total);
        for &(item, w) in choices {
            if w == 0 {
                continue;
            }
            if target < w {
                return Some(item);
            }
            target -= w;
        }
        None
    }
}
