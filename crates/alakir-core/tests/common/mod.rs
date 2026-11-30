#![allow(dead_code)]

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
