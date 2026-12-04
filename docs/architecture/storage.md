# Alakir Storage Architecture ("What Lives Where")

Alakir enforces a strict separation between **coordination state**, **immutable content**, and **mutable application data**. Every new feature must place each piece of data in the lowest-overhead store that satisfies its consistency and durability requirements.

---

## 1. The Four Stores

| Store | Backing Mechanism | Consistency / Durability | Purpose | Target Size |
|---|---|---|---|---|
| **1. Core Raft (`ClusterState`)** | Control-plane `RaftNode<Command, ClusterState>` + binary WAL + encrypted immutable S3 backups (`raft/backup-<term>-<idx>.enc`) | Linearizable quorum (`ReadIndex`), replicated to all voters/learners, dirty-only AES-256-GCM S3 DR snapshots | Cluster coordination, leases/fencing, active scheduling/routing, encrypted secrets, **CAS digest pointers** | **Tiny** (KBs–low MBs in RAM) |
| **2. Local Cache → S3 CAS** | `s3://<bucket>/cas/sha256/<hex>` + bounded local LRU disk cache | Immutable write-once content-addressed blobs | Wasm modules, static asset bundles, workload revision manifests, large DO inbox/outbox spills, immutable app blobs | **Unbounded** (S3) |
| **3. DO Shard Multi-Raft + PageServer** | 8 RF=3 `ShardGroup`s + 4 KiB `PageServerCore` + S3 `ALPK\x01`/`ALKR\x01` shard packfiles + `manifest.json` | Single-writer fenced Raft quorum (`RPO = 0`), batched 30s S3 packing (`O(1)` PUTs/shard), idle S3 hibernation | Mutable Durable Object & Workflow actor states, inbox/outbox metadata, durable alarms | `O(active DOs)` RAM; `O(live state)` in S3 via auto-GC + packfile compaction |
| **4. Safekeeper Multi-Raft + Mini-Neon PageServer** | Per-branch `SafekeeperGroup` (40 B `WalHorizon`) + `PageServerCore` + S3 | Fenced Multi-Raft WAL quorum (`RPO = 0`), O(1) CoW branches | Managed Postgres relational tables, secondary indexes, PITR history | `O(hot pages)` RAM; unbounded in S3 |

*(Plus the **Nix Store** for native binary closures.)*

---

## 2. Exact Placement Map (Feature by Feature)

| Feature / Data | Where It Lives | What Stays in Core Raft | Notes & Status |
|---|---|---|---|
| **Nodes & WireGuard mesh** | Core Raft | `nodes`, `next_node_id`, `next_wg_host` | Essential coordination; strictly monotonic `NodeId`. |
| **Leases & Fencing Tokens** | Core Raft | `leases`, `next_fence_token` | Core Chubby primitive powering PG & cluster leadership. |
| **Encrypted Secrets & TLS Certs** | Core Raft | `secrets`, `certs`, `acme_challenges` | Tiny (<64 KiB cap), needed at bootstrap without S3; AES-256-GCM encrypted at rest. |
| **Workload Definitions & History** *(Services, Jobs, Workers, DOs, Workflows)* | **S3 CAS** (target) | `name`, `generation`, `current_digest: CasDigest`, `history: Vec<(gen, CasDigest)>` | *Migration in progress:* move `WorkerSpec.wasm_bytes` and full `ServiceSpec`/`WorkerSpec` histories out of Raft into immutable CAS manifests. |
| **Static Assets (`public/`)** | **S3 CAS** (target) | Manifest digest inside Worker Definition | Content-addressed per file (`assets.manifest.json`); deduped on deploy; cached on edge nodes. |
| **Active Allocations, Routes & Crons** | Core Raft | `allocs` (by ref, not full spec copy), active `jobs`, `crons`, active routes | Active scheduling state only; prune terminal jobs & avoid duplicating full specs per alloc. |
| **App KV** | **Mini-Neon / System DO** (target) | None (or strictly capped tiny coordination pointers) | General tenant KV must not contend with Core Raft scheduling. |
| **Durable Object State** | **DO Shard PageServer → S3** | Shard range map (`do_shards`) only | 4 KiB page diffs; dormant DOs evict from RAM (`O(active DOs)`). Large cold blobs (e.g. story bodies) use **CAS** (`CasDigest` in DO state). |
| **DO Inbox / Outbox Payloads** | **DO Shard Raft → S3 CAS spill** (target) | Metadata + inline payload if `<= 16 KiB`, else `CasDigest` | Prevents large LLM prompts/responses from bloating shard Raft WAL/snapshots. |
| **Managed Postgres Data** | **Safekeeper Raft → PageServer → S3** | `databases` metadata & branch tree (`PgBranch`) | `WalHorizon` snapshot is 40 B; WAL compacts aggressively once flushed to S3 `ALKR\x01` layers. |
| **Native Binaries & Dependencies** | **Nix Store** (`/nix/store/...`) | `StorePath` string in Definition | Pinned via systemd `gcroots` while active, unpinned on stop. |

---

## 3. Core Invariants & Rules

### Raft Minimalism Rule
Before adding **any** field to `ClusterState`, `Command`, `ShardState`, or `ShardCmd`, verify:
1. **Is this strictly required for consensus, fencing, or active scheduling/routing?** If not, it does not belong in Raft.
2. **Is its size strictly bounded?** Any variable-sized blob (`> 16 KiB` in DO shards, `> 64 KiB` in Core Raft, or any Wasm/asset/revision artifact) MUST be stored in **S3 CAS** and referenced by a 32-byte `CasDigest`.
3. **Never JSON-encode `Vec<u8>` in Raft WAL or snapshots.** JSON encodes byte slices as integer arrays (`[0, 97, ...]`), inflating size by ~3.5×. Raft WALs, peer frames, and Wasm ABI envelopes must use compact binary encoding.

### S3 CAS Contract & Garbage Collection
- **Addressing:** `cas/sha256/<64-hex-chars>`. Writes verify SHA-256 on ingest and are idempotent (`PUT` of an existing digest is a no-op).
- **Local Caching:** Every node caches fetched CAS objects under `<data-dir>/cas/<hex>` with a bounded LRU eviction policy. Because objects are immutable, cache entries never go stale.
- **Safe Mark-and-Sweep GC:**
  1. **Grace window (default 24h):** GC NEVER deletes a CAS object newer than `now - grace_window`. This makes in-flight deploys, uncommitted DO steps, and concurrent uploads completely race-free without distributed locking.
  2. **Root set:** All `CasDigest`s reachable from:
     - `ClusterState` (active workload definitions, revision histories, asset manifests),
     - Active DO shard `inbox`/`outbox` spilled payloads, and
     - Per-DO `cas_pins` (for actor-created immutable blobs via `Cmd::CasPut`).
  3. **Sweep:** Periodic leader background pass lists `cas/sha256/`, skips roots and objects within the grace window, and deletes unreachable objects.

### Built-in Signed Nix Binary Cache (`nix-cache/`)
- **Addressing:**
  - `nix-cache/narinfo/<32-char-nixbase32>.narinfo`: small (~400 B) metadata read/deleted directly against S3 so explicit invalidation (`DELETE /nix-cache/<hash>.narinfo` or `POST /nix-cache/invalidate`, used to retry flaky pure CI checks) is immediately visible across all nodes.
  - `nix-cache/nar/<filename>`: immutable content-addressed NAR blobs cached in a bounded per-node local disk LRU (`<data-dir>/nix-cache-nar`, default 512 MiB, `ALAKIR_NIX_CACHE_BYTES`) and deduplicated on upload.
- **Zero-config Signing:** Every node deterministically derives the same Ed25519 signing keypair (`alakir-1:<b64>`) from the cluster `SecretKey` via HMAC-SHA256 (`alakir-nix-cache-ed25519-v1:alakir-1`) — zero extra Raft state or join ceremony.
- **Auth & Wire Protocol:** Enforces Bearer or Basic (`netrc-file`) API token auth on all `/nix-cache/*` routes, supports `Expect: 100-continue` and `Transfer-Encoding: chunked` (up to 512 MiB NARs), and tracks all S3 ops under the `nix_cache` subsystem in `/v1/costs`.

### PageServer GC & Fail-Closed `gc_cutoff_lsn`
- Applies to both Mini-Neon Postgres and DO Shard PageServers:
  1. Compaction computes the safe GC cutoff honoring **all active child branches' `fork_lsn`** and the retained PITR window.
  2. The post-GC timeline index (carrying `gc_cutoff_lsn`) is published to S3 **before** deleting obsolete layer objects.
  3. Any `GetPage@LSN` strictly below `gc_cutoff_lsn` **fails closed** with `LsnGarbageCollected` (never silently returning zero pages).

---

## 4. Target Cleanups (Audit Action Items)

Tracked from the current codebase audit:
- [ ] Introduce S3 CAS (`cas/sha256/<hex>`) + local LRU disk cache + grace-window mark-and-sweep GC.
- [ ] Replace `WorkerSpec.wasm_bytes` and inline revision `history` specs in `ClusterState` with `CasDigest` references.
- [ ] Switch `GenericWalStore` (`raft.wal` / `snapshot`) and `StepInput`/`StepOutput` to compact binary serialization (eliminating ~3.5× JSON byte-array inflation).
- [ ] Spill DO `inbox`/`outbox` payloads `> 16 KiB` to CAS.
- [ ] Cap `ClusterState.secrets` size (`<= 64 KiB`), deduplicate `Alloc.spec` references, and move general app KV off Core Raft onto Mini-Neon.
