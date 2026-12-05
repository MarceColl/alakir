# Alakir Architecture Overview

Alakir is a single-binary, pure-Rust cluster orchestrator and cloud runtime built by **strictly layering a small set of general primitives**. Higher-level features (Managed Postgres, Durable Objects, Workflows, Ingress, Jobs) are not bolted-on subsystems with separate consensus or storage stacks — each layer is composed directly out of the primitives below it.

---

## The Layered Stack

```
┌─────────────────────────────────────────────────────────────────────────────┐
│ Layer 4 · Declarative Apps & Capability Graph                               │
│   Nix Definitions (mkApp/mkService/mkWorker/mkDo/mkWorkflow/mkJob)          │
│   Definition vs Deployment/Run · Single `alakir deploy` / `alakir run`      │
│   Deny-by-default Capability Graph enforced across ALL workloads            │
├─────────────────────────────────────────────────────────────────────────────┤
│ Layer 3 · Execution Runtimes & Edge                                         │
│   Nix + systemd Supervisor (Services, Jobs, Crons)                          │
│   Elm-Wasm Actor Runtime (Request Workers, Durable Objects, Workflows)      │
│   In-Process Edge Ingress (ACME TLS, dynamic SNI) & `.alakir` VIP/DNS       │
│   Unified Primitive Surface: Wasm `Ctx`/`Cmd`  ≡  Nix `ALAKIR_SOCK`         │
├─────────────────────────────────────────────────────────────────────────────┤
│ Layer 2 · Separated Storage Engine (Mini-Neon)                              │
│   Multi-Raft Safekeeper / Shard WAL Quorum  →  4 KiB LSM PageServer  →  S3  │
│   `ALKR\x01` binary layers · O(1) CoW branching · `AT LSN` · auto-GC        │
│   Powers BOTH Managed Postgres (`pgwire` SQL) AND Durable Objects           │
├─────────────────────────────────────────────────────────────────────────────┤
│ Layer 1 · Coordination & Consensus Core (Sans-IO Raft + Chubby)             │
│   One generic `RaftNode<C, S>` state machine (Control Plane, Shards, WALs)  │
│   Distributed Leases with strictly monotonic fencing tokens (`fence_token`) │
│   Minimal `ClusterState`: membership, leases, active allocs/routes, digests │
├─────────────────────────────────────────────────────────────────────────────┤
│ Layer 0 · Substrate (Mesh, Immutable Artifacts, CAS)                        │
│   Kernel WireGuard overlay (`alakir0`) · mTLS peer transport                │
│   Nix Store closures (binaries/deps) · Local Disk Cache → S3 CAS (`sha256`) │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## How Each Layer Builds on the One Below

### Layer 0 — Substrate: Immutable Artifacts & Zero-Config Mesh
- **Networking:** Every node joins a kernel WireGuard mesh (`alakir0`) alongside an mTLS control transport so Raft stays reachable even if the overlay is disrupted.
- **Immutable Data:** Native binaries and system dependencies travel as **Nix store closures**. Immutable blobs (Wasm modules, static asset trees, revision manifests, large runtime spills, immutable app blobs) live in a **Local Cache → S3 Content-Addressable Store (`cas/sha256/<hex>`)**.
- **Why:** Immutability eliminates cache invalidation across nodes and lets every layer above pass 32-byte digests instead of megabytes of payload.

### Layer 1 — Coordination Core: One Sans-IO Raft + Monotonic Fencing
- **One Raft implementation (`alakir-core::raft`)** drives three distinct roles:
  1. Control-plane `ClusterState` (scheduling, membership, leases, routes, encrypted secrets, digest pointers).
  2. Mini-Neon Safekeeper WAL groups (`SafekeeperGroup`, 40-byte `WalHorizon` snapshot).
  3. Durable Object storage shards (`ShardGroup`, 8 RF=3 range shards).
- **Fencing everywhere:** Distributed leases issue strictly monotonic `fence_token`s. Combined with local `CLOCK_MONOTONIC` self-fencing (`ttl - margin`), stale leaders/owners are rejected deterministically by Raft before they can corrupt state — whether that owner is a Postgres primary, a Mini-Neon compute node, or a Durable Object actor.
- **Why:** Writing and verifying Raft once — as a pure sans-IO state machine — gives every storage and runtime feature linearizable leadership and split-brain immunity for free.

### Layer 2 — Separated Storage Engine: Mini-Neon
- Built directly from **Layer 0 (S3)** + **Layer 1 (Multi-Raft + Fencing)**:
  - Writes commit to a fenced Multi-Raft WAL quorum (`RPO = 0`).
  - A 4 KiB page-based LSM `PageServer` compacts WAL into immutable `ALKR\x01` binary Delta/Image layers in S3, enabling **O(1) CoW branching**, **`AT LSN` time-travel**, **branch-safe auto-GC**, and **scale-to-zero hibernation**.
- **Two consumers, one engine:**
  - **Managed Postgres:** Stateless `pgwire` v3 SQL compute reading/writing 4 KiB table pages.
  - **Durable Objects & Workflows:** Elm-Wasm actor states stored as 4 KiB page diffs (`diff_state_pages`), sharing the exact same durability, hibernation, time-travel, and fork machinery.
- **Why:** Instead of maintaining separate persistence engines for databases, actors, and workflows, one battle-tested page engine handles all mutable state in the platform.

### Layer 3 — Execution Runtimes & Unified Primitives
- **Two complementary runtimes in one binary:**
  - **Nix + systemd Supervisor** for heavy native processes, stateful daemons, C/Rust libraries (e.g., Sudachi morphology), one-shot Jobs, and Crons.
  - **Elm-Wasm Actor Runtime (`wasmtime`)** for fine-grained, hibernating, zero-cold-start workloads: Request Workers (multi-turn edge handlers), Durable Objects (single-writer state machines), and Workflows (ephemeral self-deleting DOs).
- **Pure Elm-style actors:** `Actor::update(state, msg, ctx) -> (state', Vec<Cmd>)` has zero host imports; `ctx` supplies deterministic `now_ms`, seeded entropy, resolved secrets/env, and log collection, while `Cmd` describes durable side effects (`CallDo`, `CastDo`, `HttpFetch`, `QueryDb`, `CasPut`/`CasGet`, `SetAlarm`, `DestroySelf`).
- **Primitive parity:** Every Layer 0–2 primitive (CAS, Leases, Databases, DO `call`/`cast`, Services, Secrets) is exposed equally to **both** Wasm actors (`Ctx`/`Cmd`) and Nix services (per-allocation Unix socket `ALAKIR_SOCK`).
- **Edge ingress:** An in-process HTTP/HTTPS proxy with dynamic SNI and per-hop `Host` preservation. Optionally, a **node-local Tailscale Services reconciler** (`--tailscale-ingress`) maps exact `<service>.<tailnet>.ts.net` route hosts to `svc:<service>` endpoints that terminate TLS at 443 and proxy to the loopback ingress — out-of-band from Raft, with policy-only approval.
- **Why:** You never have to pick between "serverless ergonomics" and "real Linux processes" — an app can run a Rust Sudachi service alongside Wasm Durable Objects and a Mini-Neon database on the same 3-node cluster with one mental model.

### Layer 4 — Declarative Apps, Definition vs Deployment & Capability Graph
- **Separation of Definition and Deployment:** Immutable workload *definitions* (code/wasm digests, resource limits, capabilities) are stored in CAS and registered by name + generation in Raft; *deployments/runs* (replicas, routes, cron schedules, manual triggers) reference registered definitions by name.
- **Deny-by-default Capability Graph:** Every workload declares exactly which secrets, databases, DO classes, services, lease prefixes, CAS scopes, and egress hosts it may touch. The daemon validates the graph on deploy and enforces it at runtime for both Wasm and Nix workloads.
- **Tiny UX:** One command — `alakir deploy` — evaluates a Nix app bundle, uploads missing CAS blobs & Nix closures, validates capabilities, and reconciles everything. `alakir run` triggers registered Jobs or Workflows on demand.

---

## Why Build a Cloud Platform This Way?

1. **Minimalism by composition:** One Raft core, one S3 CAS, one page-based storage engine, one capability model, one binary. Complexity grows *additively* with features instead of multiplicatively.
2. **Deterministic Simulation Testing (DST) from bottom to top:** Keeping Raft, scheduling, PageServer, SQL execution, and Elm-Wasm actors pure and sans-IO allows both fast in-process property tests (`alakir-core`) and full-VM Linux fault injection in **Kinoko** (crashes, partitions, clock skew, S3 outages) — see [PROPERTIES.md](../../PROPERTIES.md).
3. **Tiny Raft, infinite cold storage:** Core Raft stays kilobytes-to-megabytes in RAM forever; cold DOs, historical revisions, assets, and database history hibernate to S3 at zero RAM cost.
4. **Local-first & self-hosted:** Runs identically on 3 bare AWS Graviton NixOS VMs, a single laptop, or inside Kinoko virtual clusters with zero external SaaS control planes.

---

## Architecture Documents

- **[storage.md](./storage.md)** — Complete map of every store in Alakir, what lives where, Raft minimalism rules, and CAS/PageServer GC invariants.
- **[workloads-and-capabilities.md](./workloads-and-capabilities.md)** — Definition vs Deployment, Unified Primitives (`Ctx`/`Cmd` & `ALAKIR_SOCK`), Elixir `call`/`cast`, Capability Graph, and `alakir deploy`.
- **[wasm-abi.md](./wasm-abi.md)** — Language-agnostic Wasm ABI specification so any language targeting `wasm32-unknown-unknown` can build a Workers/DO SDK.
- **[mini-neon.md](./mini-neon.md)** — Managed Postgres (Mini-Neon) separated storage and SQL engine internals.
- **[tailscale-services.md](./tailscale-services.md)** — Opt-in native Tailscale Services ingress: exact host matching, ownership/adoption rules, Serve preservation, policy-only approval, and OAuth credential containment.
- **[PROPERTIES.md](../../PROPERTIES.md)** — Safety and liveness invariants continuously verified by PBTs and Kinoko DST.
