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
