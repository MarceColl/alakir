//! Pure, deterministic core of Alakir.
//!
//! Zero I/O, zero clocks, zero external dependencies.

pub mod capabilities;
pub mod ci;
pub mod cron;
pub mod diff;
pub mod do_shard;
pub mod engine;
pub mod nix_cache;
pub mod pack;
pub mod pageserver;
pub mod pg;
pub mod raft;
pub mod safekeeper;
pub mod schedule;
pub mod state;
pub mod types;
