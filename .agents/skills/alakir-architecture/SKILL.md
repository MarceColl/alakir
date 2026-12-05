---
name: alakir-architecture
description: Core architectural principles, storage placement rules, capability model, and verification standards for evolving Alakir. Read before designing or implementing any new feature, Raft command, storage layer, runtime primitive, or CLI command in this repository.
---

# Evolving Alakir — Architectural Rules

Before adding a feature, state machine field, storage mechanism, or CLI subcommand, read [docs/architecture/overview.md](../../../docs/architecture/overview.md), [docs/architecture/storage.md](../../../docs/architecture/storage.md), [docs/architecture/workloads-and-capabilities.md](../../../docs/architecture/workloads-and-capabilities.md), and [docs/architecture/wasm-abi.md](../../../docs/architecture/wasm-abi.md), and apply these rules.

---

## 1. Layering First — Compose, Don't Bolt On
Alakir is a strict layered stack:
- **Layer 0:** WireGuard mesh, mTLS peer transport, Nix store, **Local Cache → S3 CAS**.
- **Layer 1:** One sans-IO `RaftNode<C, S>` + monotonic Chubby **Leases**.
- **Layer 2:** **Mini-Neon** separated storage (Multi-Raft WAL → 4 KiB LSM PageServer → S3).
- **Layer 3:** Nix+systemd Supervisor + Elm-Wasm Runtime + Edge Ingress / `.alakir` VIPs.
- **Layer 4:** Declarative Nix Definitions vs Deployments + Capability Graph + single `alakir deploy` / `alakir run`.

When building a new feature, ask: *Which existing layer solves this?* (e.g., durable Workflows are ephemeral DOs with `Cmd::DestroySelf`, not a brand-new workflow orchestrator; immutable artifacts go to CAS, not a bespoke blob uploader).

---

## 2. Keep Core Raft Minimal
Core Raft (`ClusterState`) is **only** for strongly consistent coordination & consensus pointers:
- **Allowed in Core Raft:** membership, leases/fencing tokens, active allocations/routes/crons, small encrypted secrets (`<= 64 KiB`), and 32-byte `CasDigest` pointers (`current` + `history`).
- **Forbidden in Core Raft:** `.wasm` binaries, static assets, full historical specs, unbounded app KV, or large payloads.
- **Forbidden in DO Shard Raft:** inline `inbox`/`outbox` payloads above the spill threshold (`16 KiB`) — spill to **S3 CAS** and pass the `CasDigest`.
- **No JSON byte arrays (`Vec<u8>`)** in new WAL, snapshot, or Wasm ABI formats — use compact binary encoding.

---

## 3. Unified Primitives & Deny-by-Default Capabilities
- Every new core primitive (CAS, Leases, Databases, DO `call`/`cast`, Services, Secrets) must be accessible uniformly by **all** workload types:
  - **Wasm (Workers / DOs / Workflows):** via pure `Ctx` / `Cmd` (`alakir-sdk`) — zero host/WASI imports.
  - **Nix Services & Jobs:** via the identity-bound per-allocation daemon socket (`ALAKIR_SOCK`).
- Every cross-resource access must be declared in the workload's **Capabilities**, validated fail-closed on deploy, enforced at runtime by the daemon, and reflected in the live Capability Graph.

---

## 4. Separate Definition from Deployment; Keep CLI Tiny
- Register immutable **Definitions** (code/wasm digests, limits, capabilities) separately from **Deployments / Runs** (replicas, routes, cron triggers, manual runs) so operators and APIs can trigger Jobs/Workflows by name without re-sending build specs.
- Keep the CLI surface minimal: extend `alakir deploy` (single Nix-driven deploy entry point) and `alakir run` rather than multiplying `deploy-*` subcommands.

---

## 5. Pure Core + Kinoko DST Properties Are Mandatory
- Keep consensus, scheduling, storage (`PageServerCore`), SQL planning, and Elm-Wasm actor logic pure/sans-IO in `alakir-core` (or deterministic via `Ctx` inputs `now_ms`/`rng_seed`).
- Every new storage invariant, Raft transition, fencing rule, GC path, or runtime primitive **must** add:
  1. Its safety/liveness property in [PROPERTIES.md](../../../PROPERTIES.md).
  2. Fast deterministic property-based tests (PBTs) in `alakir-core` / `alakir`.
  3. Real fault-injection checks in the relevant `kinoko/` DST suite (crashes, partitions, clock skew, S3 failures).

---

## 6. Keep Docs Living
When a change alters what lives in a store, adds a primitive, or changes an invariant, update the corresponding file in `docs/architecture/` and `PROPERTIES.md` in the same slice.

---

## 7. Kinoko DST Driver & Model Pitfalls
When writing or evolving `kinoko/` drivers, shims, and `model.py` suites, avoid these recurring false-positive traps:
- **Dynamic-node leadership blindness:** Never gate polling dynamic nodes (`n4`) on local join-action bookkeeping — a node killed mid-`/join` can recover and win Core Raft leadership. Always poll dynamic nodes and derive membership/leadership from Raft `/v1/state` across all nodes.
- **Internal workflow timers shorter than Kinoko branches:** Long runs (e.g. 30m global DST) reach 90s+ virtual time. Set internal test timeouts (such as Temporal workflow timers) well above max branch length (e.g. `5m`) and never classify legitimate timeouts as data corruption.
- **Sequential `/observe` fan-out & pool starvation:** Under `down`/`pause` faults, sequential node or per-run polling can exceed Kinoko's `/observe` timeout and trigger `could not be judged`. Always parallelize `/observe` fan-out with tight per-call timeouts (~1s), size thread pools generously (`>= 32`), and single-flight coalesce `/observe` (~150ms TTL) so `obs()` and `@quiet` never stampede sub-drivers.
- **Unscoped assertions in multi-subsystem clusters:** Scope S3 path checks (e.g. `/shards/` vs Postgres `/timelines/`), Core Raft KV checks (subsystem keys only), node-count checks (`>= 3`, not `== 3`), and Raft backup sync slack (account for background Postgres lease renewals during settle).
- **CLI shim URL parsing:** Strip/parse query parameters (e.g. `?compression=zstd...`) in CLI shims like `fake_nix.py` before appending paths.
- **`model.py` AST & state-space hygiene:** Keep `@*.sometimes` assertions single-line (avoid multi-line parenthesized `assert (...)`) and focused (1–3 related clauses rather than mega-conjunctions), and cap reachability counters in `obs` at their guard/property thresholds to avoid cartesian state-space blowup.

---

## 8. Mixed-Version Rolling Upgrades & Schema Evolution
Alakir rolls upgrades one node at a time across a live cluster, so `N-1` and `N` binaries coexist and mid-rollout rollbacks (`N → N-1`) can happen at any time.

### Expand-and-Contract Rules
Applies to Core Raft (`Command`, `ClusterState`, WAL/snapshots), DO Shards (`DoCommand`, `DoShardState`, native actor calls like `CiRunCall`/`CiRunState`), `PeerFrame` wire codecs, Mini-Neon WAL/PageServer/S3 formats, and S3 packfile/manifest schemas:
- **Release N (Expand):** Add new fields with `#[serde(default)]`; keep accepting/handling legacy enum variants and wire formats (e.g., decode both JSON and CBOR before switching the sender); avoid `#[serde(deny_unknown_fields)]` on persisted/replicated types so rollbacks (`N → N-1`) never fail to deserialize state written by `N`.
- **Release N+1 (Contract):** Delete deprecated variants, legacy wire decoders, or old orchestration paths only *after* all production nodes have rolled onto Release N.
- **No silent protocol breaks:** If a native DO actor changes how callers drive it (e.g. caller-driven → DO-driven), either keep backward-compatible handlers during Release N or explicitly coordinate a drained cutover.

### Mandatory Verification Before Merging Wire / Storage / State Changes
Run the mixed-version global Kinoko DST suite against live `origin/main`:
```bash
./kinoko/global/build-binaries.sh origin/main
kinoko check kinoko/global
kinoko push kinoko/global --system alakir --name global
kinoko run <workload-id> --minutes 30
```
Confirm `PASS` with `mixed_version_live_ops_reached`, `full_rolling_upgrade_reached`, `rolling_rollback_reached`, and zero violations across all 5 subsystems before merging to `main`.
