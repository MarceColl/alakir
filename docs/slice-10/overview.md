# Slice 10 — Workers & Durable Objects (Elm-Wasm on Mini-Neon)

Serverless **Workers** + single-writer stateful **Durable Objects** built directly on Alakir's Raft, Mini-Neon storage (`PageServerCore` + S3), and in-process Ingress — powered by a pure Elm-like Rust/Wasm actor runtime (`update :: (State, Msg) -> (State', Vec<Cmd>)`, `view :: (&State, HttpRequest) -> HttpResponse`).

## Key Boundaries & Scaling Invariants

- **Pure Elm-Wasm ABI (`alakir-sdk` + `wasmtime`):** Plain `wasm32-unknown-unknown` modules with zero host imports during `update`/`view`, precompiled once per generation (`Arc<Module>`) and strictly fuel/memory-capped. Preemptible/migratable between any two updates.
- **Shard-backed Inbox / Outbox / Alarms (`alakir-core::do_shard`):** Fixed RF=3 range-sharded Multi-Raft groups (`[start_hash, end_hash)`) own per-DO claims, durable `inbox`, durable `outbox` (`HttpFetch`, `QueryDb`, cross-shard `SendDo`), and `alarms`. One atomic `CommitStep` pops input, writes 4 KiB page diffs, and queues effects.
- **O(active DOs) RAM & Raft snapshots:** Dormant DOs (empty inbox/outbox/alarms + flushed to S3) are evicted from both `ShardState.objects` and `PageServerCore.timelines`. A single monotonic `next_fence_token: u64` per shard preserves strict fencing across evictions and cold S3 wakes.
- **Bounded PageServer + Group Commit:** Bounded LRU `layer_cache`, dormant timeline eviction, and batched Shard WAL `fsync` + `AppendEntries`.
- **Locality-first scheduling:** Shard leaders execute `update` locally (0-hop `CommitStep`) with spillover to stateless `Worker` nodes via `ClusterState` `free_resources()` and `PeerFrame::WakeDo`. Lock-free `view()` runs on any edge node (supporting `AT LSN` time-travel and LiveView).

## Stack Order

1. `mcoll/slice10-00-plan` — Slice 10 overview and `PROPERTIES.md` §9 (PBT + Kinoko spec).
2. `mcoll/slice10-01-shard-core` — `alakir-sdk` crate (`Actor`, `Msg`, `Cmd`, `export_actor!`), `WorkerSpec` + `DoShardSpec` in `ClusterState`, pure sans-IO `ShardGroup` (`do_shard.rs`), and chaos swarm PBTs (`do_shard_pbt.rs`).
3. `mcoll/slice10-02-shard-runtime` — `DoShardManager` in `alakir`, group-committed WAL, `PeerFrame::DoShardRaft`/`WakeDo`, bounded-LRU S3 `PageServerCore`, 4 KiB page-diff state codec, dormant eviction + cold S3 reload, and multi-node storage/failover tests.
4. `mcoll/slice10-03-wasm-scheduler` — `wasmtime` engine (precompiled cache, fuel/memory caps), `DoScheduler` (locality-first + worker offload, 1-RTT HTTP, `view`), and async `EffectRunner` (`HttpFetch`, `QueryDb`, cross-shard `SendDo`, alarms, idle hibernation).
5. `mcoll/slice10-04-ingress-cli-e2e` — `IngressSnapshot` Worker/DO routing, peer forwarding, observability/fault-test HTTP APIs, CLI (`alakir worker`, `alakir do`), sample `alakir-sdk` Wasm actors, and 3-node E2E test.
6. `mcoll/slice10-05-kinoko` — Full-VM Kinoko DST suite (`kinoko/durable-objects/`) with `BankAccount` and `Workflow` Wasm actors under container kills, `SIGSTOP` pauses, node/S3 partitions, and latency.
