# Alakir Properties & Verification Spec

Properties to verify continuously via **pure swarm PBTs** (`alakir-core`) and **full-VM fault-injection testing in Kinoko** (real Linux kernel, `systemd`, WireGuard, disk crashes, clock skew, and network partitions).

---

## 1. Raft Consensus

* **Election safety:** At most one leader per term across the entire run history.
* **Log matching:** If two logs contain an entry with the same index and term, all preceding entries are identical.
* **Leader completeness:** Any entry committed in term $T$ is present in the log (or snapshot) of every leader elected in term $\ge T$.
* **State-machine safety:** No two nodes ever apply different entries at the same log index.
* **Persist-before-send:** HardState, log entries, truncations, and snapshots are durably fsynced before any RPC response depending on them leaves the node.
* **PreVote stability:** A partitioned minority voter does not inflate `current_term` and does not disrupt a healthy leader upon rejoining.
* **Stateless learner recovery:** A wiped worker (zero local Raft disk) catches up to the exact cluster state via `InstallSnapshot` + `AppendEntries`, never votes, and never leads.
* **Dynamic membership safety:** Single-server `AddVoter` / `AddLearner` / `RemoveMember` (including removing the active leader) preserves safety and liveness under packet loss, duplication, reordering, and crashes.
* **WAL crash durability (Kinoko):** Power-loss mid-write leaves a torn tail that truncates cleanly on restart; mid-file corruption is rejected loudly (never silently skipped).

---

## 2. Cluster State, Scheduling & Workloads

* **Pure free capacity:** `used_resources(node) + free_resources(node) == node.capacity` always; never overcommit a node beyond capacity.
* **No port collisions:** No two live allocations on the same node share a port.
* **Zero-downtime rolling deploys & rollbacks:** During a rolling deploy/rollback of a healthy service (while nodes remain up), routable healthy backends never drop below `min(prev_replicas, new_replicas)`.
* **Zero-downtime node drain:** Draining a node keeps its existing healthy allocations routable until replacements on `Ready` nodes become healthy.
* **Bad-deploy safety:** A new generation whose binary crashes or fails health checks never drains or disturbs the previous healthy generation, and retries are strictly bounded.
* **Spread placement:** Replicas of the same service spread across distinct `Ready` nodes whenever available.
* **Zombie cleanup after partition:** When a partitioned/crashed node reconnects, `diff_units` immediately stops and unpins (`gcroots`) any stale `systemd` units no longer owned by that node.
* **Idempotent node differs:** Applying `diff_units` or `diff_wg` once and running it again immediately produces an empty action list.

---

## 3. One-Shot Jobs, Pre-Deploy Migrations & Cron (Kinoko Focus)

* **Cluster-wide cron firing (no missed slots on leader death):** If a cron slot falls due and the leader crashes before committing the `JobRun`, the newly elected leader fires that slot once the cluster stabilizes.
* **No duplicate cron firing on leader failover:** If the leader commits `(cron, slot)` to Raft and immediately crashes, the new leader sees `last_scheduled_slot >= slot` and does not schedule a second run for the same slot.
* **Concurrency policy respected:** Under `Forbid`, a new cron run is never scheduled while a previous run for that cron is still active; under `Replace`, the prior run is stopped before starting the new one.
* **One-shot failover on node loss:** If the node running a `OneShot` job dies or is partitioned before `Succeeded` is committed, the cluster marks the old allocation `Stop` and reschedules a replacement attempt on a healthy `Ready` node (up to `max_retries`).
* **One-shot zombie kill:** If a partitioned node that was still running an old `OneShot` attempt reconnects after failover, `diff_units` kills the stale `systemd` unit immediately.
* **Bounded retries:** A permanently failing `OneShot` stops after `max_retries` and transitions to `Failed` without looping infinitely.
* **Pre-deploy migration gate:** When `spec.pre_deploy` is set for generation $G$, no serving allocations of generation $G$ start until the migration `OneShot` for $(service, G)$ reaches `Succeeded`; a failed migration leaves generation $G-1$ untouched and serving.
* **Systemd oneshot completion reporting (Kinoko):** `Type=oneshot` + `RemainAfterExit=yes` distinguishes clean exit (`0` -> `Succeeded`) from non-zero exit (`Failed`) and cleans up units + `gcroots` + credentials after terminal status is committed.

---

## 4. Secrets

* **Encrypted at rest:** Plaintext secret values and TLS private keys never appear in `raft.wal`, `snapshot.json`, `/nix/store`, or world-readable `systemd` unit files/args.
* **Shared secret fan-out:** A secret referenced by multiple services is delivered to every referencing allocation (and never delivered to non-referencing allocations).
* **Rotation rollout:** Updating a secret triggers a zero-downtime rolling update of every service referencing that secret; if the rotated config fails health checks, previous healthy allocations keep serving.
* **Credential cleanup:** Stopping an allocation removes its `/run/alakir/creds/<alloc_id>/` files from tmpfs.

---

## 5. Networking, WireGuard Mesh & Service Discovery

* **Control-plane isolation:** Raft/heartbeats over mTLS remain functional even if the WireGuard `alakir0` interface is broken or torn down.
* **Full-mesh convergence:** Every node reconciles `alakir0` to the exact set of peer pubkeys, WireGuard IPs, and endpoints without spurious re-upserts (idempotent `diff_wg`).
* **Internal DNS & VIP liveness:** Resolving `<service>.alakir` returns the service's deterministic VIP (`10.101.x.y`), and L4 forwarding routes exclusively to `desired == Run && observed == Healthy && node.status != Down` backends across the mesh.
* **Zero-downtime L4 cutover:** During rolling deploys or node failures, internal TCP connections (`redis://`, `postgres://`) route to surviving healthy backends without requiring client DNS TTL expiry.

---

## 6. In-Process Ingress & Raft-Backed ACME

* **Atomic route cutover:** Flipping an alloc to `Drain` immediately removes it from every edge node's `IngressSnapshot` while keeping the backend process alive through `drain_grace_ms`.
* **Dynamic SNI across all edge nodes:** A TLS certificate committed by the leader is served via SNI by every voter and stateless worker with zero restarts.
* **Leader-only ACME issuance:** Only the Raft leader initiates ACME orders; edge nodes never race Let's Encrypt rate limits.
* **Multi-node HTTP-01:** Any edge node answers `/.well-known/acme-challenge/<token>` from replicated Raft state, and tokens are always cleaned up from Raft even on ACME failure.
* **HTTPS control-plane ingress (`system/control_host`):** Setting Raft CAS-KV `system/control_host` routes that host through the in-process TLS ingress to each node's local control-plane API, automatically enrolls it in leader-only Let's Encrypt ACME issuance/renewal, and enforces mandatory `308 Permanent Redirect` from plaintext HTTP (after `/.well-known/acme-challenge/`) so API tokens and GitHub webhooks never traverse plaintext HTTP.
* **Non-blocking Tailscale edge reconciliation:** `--tailscale-ingress` runs in a separate task with bounded API/CLI timeouts. A Tailscale outage or misconfiguration never delays or fails a Raft commit, scheduler action, or `alakir deploy` response.
* **Bounded service ownership:** The reconciler mutates only Tailscale Services carrying the ownership tag (`tag:alakir-svc`) whose host is an exact single-label `<service>.<MagicDNSSuffix>` route (plus Alakir's own configured `--tailscale-self-service`, default `svc:alakir`, which is never drained on route churn). Untagged workload Services, unrelated Serve handlers/ports, and Service definitions are never modified or deleted; route removal only drains this node's own proxy.
* **Loopback-only Tailscale identity auth:** `Tailscale-User-Login` headers are trusted exclusively on loopback TCP connections from local `tailscaled` Serve (never on non-loopback sockets), admitting only configured `--tailscale-owner` logins or — when no owners list is set — active tailnet admins (`owner`/`admin`/`it-admin`/`network-admin` from `GET /tailnet/-/users`), failing closed if the admin list cannot be fetched.
* **Policy-only approval:** The daemon never calls device-attribute or approval APIs. Service-host approval is exclusively enforced by tailnet `autoApprovers.services` policy; no access grants are created or broadened.
* **Credential containment:** Tailscale API keys (`tskey-api-...`, explicitly rejecting `tskey-auth-...` node auth keys) and OAuth credentials come from the process environment, `*_FILE` paths, or mode-`0600` `<data-dir>/tailscale.env`, live only in memory, and never appear in Raft state, CAS, logs, diagnostics, or child-process arguments.

---

## 7. Coordination Core — Leases, Fencing Tokens & CAS-KV (Chubby)

* **Lease mutual exclusion:** At any committed Raft log index and logical timestamp `now_ms`, at most one holder owns an unexpired lease for a given `name`.
* **Strictly monotonic fencing tokens:** Every successful `AcquireLease` across the entire cluster lifetime allocates a `fence_token` strictly greater than every previously issued `fence_token` (never reused across releases, expirations, or leader elections).
* **No stale-holder hijacking:** `RenewLease` and `ReleaseLease` succeed if and only if both `holder` and `fence_token` match the active, unexpired lease; an expired lease cannot be renewed even by its previous holder.
* **Linearizable CAS-KV:** `KvCas { key, expected_version, value }` succeeds if and only if the committed version at apply time matches `expected_version` (`Some(0)` = create-if-absent, `Some(v)` = exact match, `None` = unconditional upsert), strictly incrementing `version` by 1 on every mutation.
* **Clock-margin self-fencing (Kinoko):** Any lease holder using local `CLOCK_MONOTONIC` deadline `T_send + ttl - margin` always self-fences strictly before Raft permits another node to acquire `fence_token + 1` under bounded clock drift.

---

## 8. Managed Postgres — Mini-Neon Storage & SQL Engine (PBT + Kinoko)

* **Fenced Multi-Raft WAL durability (`RPO = 0`):** Every acknowledged SQL commit is replicated to a Safekeeper Raft quorum tagged with the compute's strictly monotonic Chubby `fence_token`; partitioned or superseded zombie computes are deterministically rejected.
* **Credential & `DATABASE_URL` isolation:** Declaring `databases: [db]` provisions encrypted credentials in Raft and injects `DATABASE_URL` exclusively into referencing services, `pre_deploy` migrations, and cron jobs.
* **Compact binary layer codec (`ALKR\x01`) + legacy JSON compatibility:** Encoding and decoding `DeltaLayer` / `ImageLayer` objects with zero-trimmed binary framing is lossless across all `PageOp` variants, and timelines containing mixed legacy JSON and `ALKR\x01` binary layers reconstruct byte-identical 4 KiB pages at every LSN.
* **Branch-safe auto-GC, fail-closed `gc_cutoff_lsn`, & dropped-table reclamation (PBT + Kinoko):** Automatic background GC in `sync_s3_and_compact` publishes the post-GC timeline index before deleting unreachable objects, honors every active child branch's `fork_lsn` and the retained 2-`ImageLayer` PITR window, and zeroed pages from `DROP TABLE` / `DROP SCHEMA` are omitted on compaction so storage stays bounded by `O(live_data)`. Any `GetPage@LSN` request strictly below `gc_cutoff_lsn` fails closed with `LsnGarbageCollected` (never silently returning all-zero pages), while autocommit compute reads transparently retry on the latest snapshot.
* **Linearizable dynamic `/v1/join` & monotonic `NodeId` allocation (Kinoko):** `POST /v1/join` commits `Command::AddNode` (and `AddLearner` for workers) through Raft quorum before replying `200 OK`, ensuring `next_node_id` is durably advanced and deposed/partitioned leaders can never issue phantom `NodeId`s that get reused on later joins.
* **LSN-versioned PK/UNIQUE `IndexScan` ≡ `SeqScan` equivalence (PBT + Kinoko):** Every committed-snapshot `IndexScan` point lookup keyed by `(db, branch, rel_id, read_lsn)` returns the exact same rows as an unindexed `SeqScan`, never serving stale pre-write rows, cross-branch rows, or uncommitted writes (and bypassing the cache inside dirty transactions and after `wipe_buffer_pool`).
* **Hash Join + `WHERE` pushdown ≡ nested-loop equivalence (PBT + Kinoko):** Equi-join `HashJoin` (`INNER`, `LEFT`, `RIGHT`, `FULL`, `NATURAL`, `USING`) and greedy connected comma-join ordering with single-table `WHERE` pushdown produce the exact same row multiset and `FROM`-clause column order as naive nested-loop + post-`WHERE` evaluation, including under `NULL` keys, duplicate keys, and residual predicates.

---

## 9. Workers & Durable Objects (Elm-Wasm on Mini-Neon)

* **Single-writer DO ownership (no split-brain):** At any committed shard Raft index and `now_ms`, at most one node holds an unexpired claim for `(worker, class, id)`.
* **Strictly monotonic fencing across eviction:** Per-shard `next_fence_token` strictly increases across every takeover, `EvictDormant`, and cold S3 wake; stale-token `CommitStep` proposals are deterministically rejected (`zombie_accepted == 0`).
* **Atomic step invariant:** Consuming an `inbox` `Msg` (or due alarm), committing dirty 4 KiB `State'` page diffs, and recording new `outbox` `Cmd`s / `alarms` succeed or fail atomically in one Shard Raft entry.
* **RPO = 0 across crashes, compaction & hibernation (Kinoko):** Zero acknowledged `update` transitions are lost across shard leader kills, `SIGSTOP` pauses, S3 cuts, WAL compaction, hibernation, and cold S3 wakes on another node.
* **Strict linearizability (`update` + `view`):** Per-DO version/LSN history is strictly serializable; no stale reads after acknowledged writes, no divergent states at the same LSN, and no phantom state.
* **Cross-shard Conservation of Money & Dedup (Kinoko):** Across multi-shard `Cmd::SendDo` transfers (`BankAccount`), `SUM(balances) + SUM(unacked_outbox_debits) == INITIAL_TOTAL` always, and dedup keys guarantee zero double-applied credits across retries and failovers.
* **Durable outbox & alarm liveness (Kinoko):** Committed `HttpFetch` / `QueryDb` / `SendDo` effects and scheduled alarms complete/fire even if both the DO owner and shard leader crash mid-flight, and `ClearDueAlarm` never clobbers a newer alarm scheduled inside `alarm()`.
* **Time-travel & fork immutability:** `view(AT LSN k)` and forked DOs at `fork_lsn = k` reproduce exact historical state across subsequent writes, compaction, and S3 GC.
* **Wasm fault isolation (Kinoko):** Fuel exhaustion, traps, or memory-limit violations abort only the single failing step without crashing the daemon, mutating committed state, or blocking sibling DOs on the same shard.
* **Bounded memory (`O(active DOs)`):** Evicted dormant DOs leave zero entries in `ShardState.objects` and `PageServerCore.timelines`, and `layer_cache` never exceeds its configured cap.
* **Shard-level S3 packing, byte-range reads, zero idle GETs & packfile GC (PBT + Kinoko):** Every DO shard packs all dirty `DeltaLayer` and compacted `ImageLayer` objects (`ALKR\x01` binary) into **one** immutable `.bin` packfile (`packs/pack-<term>-<seq>.bin`, `ALPK\x01`) plus **one** leader-fenced `manifest.json` per flush window (`O(1)` S3 PUTs per shard independent of DO count; 0 PUTs when idle; configurable via `ALAKIR_DO_S3_FLUSH_SECS`, default 30s). Once a shard leader has synced `manifest.json` in its current Raft term (`leader_synced_s3_term == term`), reads (`read_state` / `fetch_s3_lsn`) of hibernated or absent DOs trust the authoritative in-memory manifest with **0 S3 manifest/legacy GETs**. Cold wakes read individual layers via S3 byte-range `GET` (`Range: bytes=start-end` → `206 Partial Content`) with transparent legacy unpacked fallback on pre-packing buckets; auto-GC prunes superseded deltas/images (`LsnGarbageCollected` fail-closed), repacks fragmented packs (`<= 50%` live), and deletes dead packs **strictly after** publishing the updated manifest (`RPO = 0`, zero dangling `PackRef`s).
* **Single-flight outbox execution:** In-flight external effects (`EffectFlight::Running`) are never duplicate-fired across shard pump ticks regardless of execution duration (e.g., multi-second HTTPS/LLM calls); retries occur only after termination plus `EFFECT_RETRY_COOLDOWN_MS`, and `detached` (`waitUntil`) fetches ack the outbox without waking the actor.
* **Ephemeral `DestroySelf` lifecycle & GC (PBT):** A DO committing `Cmd::DestroySelf` rejects all subsequent `Claim`, `EnqueueMsg`, and `CommitStep` operations, drops any late `DeliverEffect` inbox replies, pins its CAS roots until remaining outbox effects drain, and then purges itself from `ShardState.objects`, buffered WAL, and S3 timeline storage via `ShardCmd::PurgeDestroyed`.
* **Wasm ABI v1 CBOR determinism & compatibility:** Guests exporting `alakir_abi_version() -> 1` communicate over CBOR with native byte strings and deterministic host-supplied `Ctx` (`now_ms`, `rng_seed`/`uuid_v4`, resolved `env`/`secret_env`, structured `logs` captured off-state), producing bit-identical `(state', cmds, logs)` for identical inputs while preserving v0 JSON fallback for legacy bundles.
* **Multi-turn Request Workers (0 Raft writes):** Stateless Request Workers execute up to `MAX_REQUEST_WORKER_TURNS` in-memory transitions per HTTP request, fanning out concurrent `HttpFetch`, `CallDo`, parameterized `QueryDb`, `CasPut`/`CasGet`, and `ReadAsset` effects without writing worker state to Raft, while bounding turn count and wall-clock timeout.
* **Mini-Neon secondary & partial B-tree index equivalence:** Every `IndexScan` (exact equality, composite leading-prefix, range `< / <= / > / >= / BETWEEN`, prefix `LIKE 'foo%'`, or partial `WHERE` index) returns the exact same result set as a full `SeqScan` over the committed heap at `read_lsn`, partial `UNIQUE` indexes enforce uniqueness strictly on rows matching their predicate across `CREATE INDEX`/`INSERT`/`UPDATE`, and parameterized `Cmd::QueryDb` binds `$1..$N` safely without SQL injection.

---

## 10. Content-Addressable Store (S3 CAS), Bounded Caches, Raft Minimalism & Binary WAL

* **CAS SHA-256 integrity & self-healing local cache:** Every `CasStore::get` and `put_verified` verifies SHA-256 against the canonical `sha256:<hex>` digest; a corrupted local cache entry automatically self-heals from S3, while a corrupted remote S3 object fails closed with `InvalidData`.
* **Bounded LRU caches & live usage observability:** CAS disk LRU (`cas_disk_bytes`), Mini-Neon compute page buffer pool (`neon_page_cache_bytes`), Mini-Neon PageServer `layer_cache`, and DO Shard `layer_cache` all enforce their configured caps via LRU eviction and expose exact `used`, `capacity`, `entries`, and `usage_pct` on `GET /v1/metrics`.
* **Safe mark-and-sweep CAS GC:** `CasStore::gc_sweep` NEVER deletes any digest present in `ClusterState::cas_roots()` (active workers + revision histories), any DO shard's `ShardState::cas_roots()` (spilled `inbox`/`outbox` `BlobRef::Cas`), or active `_ci/Run` CAS roots (eval/build logs and pending job inputs/outputs), and NEVER deletes any object younger than `grace_window_ms`.
* **Raft minimalism & fail-closed preflight:** Core Raft stores zero `.wasm` bytes (only 32-byte `CasDigest` pointers), rejects `SetSecret` / `KvCas` values exceeding `64 KiB`, rejects `DeployWorker` when any `required_secrets` or `secret_env` secret is absent, and spills DO `inbox`/`outbox` payloads exceeding `16 KiB` to CAS.
* **Compact binary CBOR WAL & legacy upgrade safety (PBT):** `GenericWalStore` writes CRC32-checksummed binary `AKW1` WAL frames and `AKSN\x01` CBOR snapshots (storing raw bytes without JSON array expansion), truncates torn binary or legacy JSON tails at EOF, rejects mid-file corruption (including corrupted magic headers) with `InvalidData`, and upgrades legacy `snapshot.json` / JSON-line `raft.wal` files losslessly on open.
* **Encrypted, leader-fenced Core Raft S3 backups & DR restore (Kinoko):** The Core Raft leader periodically backs up dirty `ClusterState` snapshots (tracked via `durable_applied_index`, skipping ephemeral lease-only renewals so idle clusters with active leases do **0** S3 backup PUTs) to immutable, lexicographically ordered S3 objects (`raft/backup-<leader_term:016x>-<applied_index:016x>.enc`, `AKRB\x01`, CBOR encrypted with AES-256-GCM under the cluster `SecretKey` with `(magic, leader_term, applied_index, created_at_ms)` authenticated as AAD; retaining the newest 2). Immutable keys eliminate TOCTOU `SIGSTOP` overwrite races, deposed/stale leaders are fenced, tampered headers/ciphertexts and wrong keys fail closed, and `alakir raft-restore` recovers full cluster metadata (`services`, `workers`, `databases`, `do_shards`, `secrets`, `certs`, `kv`, monotonic counters) with dead `allocs` cleared and `term + 1`.
* **Signed Nix HTTP Binary Cache & safe invalidation (PBT + E2E + Kinoko):** `/nix-cache/*` enforces Bearer/Basic cluster token auth (private repo closures are never exposed unauthenticated), is served concurrently in the TCP accept loop outside `DaemonCtx`'s Raft event loop (so local `nix-store --realise` calls during `reconcile_local_runtime` never self-deadlock or stall Raft heartbeats), validates Nix base32 store hashes & NAR filenames against traversal, auto-signs uploaded `.narinfo` records with a deterministic Ed25519 keypair derived from `SecretKey` (`alakir-1:<b64>`) over Nix's exact canonical fingerprint (`1;<StorePath>;sha256:<nix32>;<NarSize>;<sorted-refs>`), bounds local NAR disk cache via LRU (`ALAKIR_NIX_CACHE_BYTES`), tracks S3 ops under `nix_cache`, supports cross-node consistent invalidation (`DELETE /nix-cache/<hash>.narinfo` / `POST /nix-cache/invalidate`) without deleting in-flight immutable NAR blobs, and is configured as the default authenticated `extra-substituter` in `NixCache::realise_and_pin` so Nix services and CI `JobRun`s transparently realise closures built on any peer.
* **First-class Nix DAG CI (`_ci` DO Workflow + Isolated Jobs + Hash-Level Leases, PBT + E2E + Kinoko):** Every CI run executes natively as a pure sans-IO Elm-style `_ci/Run` Durable Object workflow (`ci_workflow::CiNativeActor`, backed by `DoRuntime`'s durable outbox, alarms, and per-shard dirty `pump_notify` wakeup — zero daemon `tokio::spawn` drive loops, zero `ci/run/*` leases, and zero `/v1/state` CAS-spilling polls via compact `POST /v1/jobs/status`). Every `eval_flake` (single batched `nix eval --json --apply`) and pure-Nix `realise_drv` runs inside a cgroup-isolated Alakir `JobRun` (`internal_ci: true`, authenticated via per-process daemon loopback secret, executing the worker's own `current_exe()`, injecting tokens via 0400 tmpfs `EnvironmentFile` with GitHub App installation token parity, communicating via `ALAKIR_SOCK` → CAS + `_ci/Run` `RecordJobOutput`; public APIs reject `internal_ci`, `ALAKIR_CI_JOB`, empty `store_path`, and absolute `exec[0]`; `http://alakir.internal` is strictly gated to built-in native workers with strict `http::Uri` parsing). `build_ci_dag` prunes both upstream (`cache.nixos.org`) and `/nix-cache` cut-points (`consumer_count >= 2`), deduplicates concurrent builds across CI runs via hash-level Core Raft Chubby leases (`ci/drv/<out_hash>`, reaped on expiry by pure `reconcile()`) with non-blocking work-stealing, stores all eval/build logs strictly in S3 CAS (`CasDigest` pointers only), guarantees bounded termination even on pruned jobs, silent exit-0 without output, or repeated CAS errors, actively stops running `JobRun`s on `Cancel` (`POST /v1/jobs/<id>/cancel`), guarantees `RPO = 0` durability across crashes/restarts with `0` S3 GETs and `0` leaked `ci/drv/*` leases when idle, never caches failed builds, and supports explicit pure-result invalidation + re-run (`POST /v1/ci/runs/.../invalidate`).
* **GitHub App webhooks, Check Runs & pure-vs-impure CD effects (PBT + E2E + Kinoko):** `POST /v1/ci/webhooks/github` authenticates strictly via constant-time HMAC-SHA256 (`X-Hub-Signature-256` against encrypted secret `ci/github_webhook_secret`, failing closed with `401`/`503`), mints RS256 GitHub App JWTs + cached installation tokens from encrypted secrets (`ci/github_app_id`, `ci/github_app_private_key`), syncs per-target/effect Check Runs in `O(N)` per run (`external_id = <run_id>|<node_id>` so GitHub's "Re-run" button triggers `invalidate_and_retry` for that exact node), indexes repositories in `_ci/Index/default` (zero Core Raft changes), and isolates impure post-build CD `effects` so they are never cached, filter cleanly by `only_ref`, skip automatically when any pure prerequisite fails, track `job_run_id` + real `worker_node` durably inside `_ci/Run`, adopt existing `JobRun`s idempotently across crash recovery, and execute as real Alakir `JobRun`s with `ALAKIR_CI_OUT_*` store paths and encrypted `secret_env`.

---

## 11. Deny-by-Default Capability Graph, Definition vs Deployment & `ALAKIR_SOCK`

* **Deny-by-default runtime enforcement (Wasm + `ALAKIR_SOCK`):** When a workload declares a `Capabilities` set (always emitted by Nix `mkService`/`mkJob`/`mkWorker`), every cross-resource call — `HttpFetch` (outbound `egress` host or internal `<svc>.alakir`), `QueryDb`, `CallDo`/`CastDo`, `CasPut`/`CasGet`, `AcquireLease`/`RenewLease`/`ReleaseLease`, and secret injection/reads — is denied fail-closed unless explicitly authorized.
* **Deploy-time fail-closed capability graph validation:** `POST /v1/apps/deploy`, `POST /v1/deploy`, `POST /v1/workers`, and `POST /v1/jobs/defs` validate all declared capability references (`secrets`, `databases`, `services`, `dos`) against `KnownResources` before mutating Raft state; any missing target rejects the entire deploy with `400 Bad Request` and zero partial writes.
* **Identity-bound `ALAKIR_SOCK` primitive parity:** Each running Nix/systemd allocation receives a dedicated Unix domain socket (`ALAKIR_SOCK=<data_dir>/socks/a-<alloc_id>.sock`) bound to its `AllocId` and `Capabilities`, exposing CAS, Leases, Mini-Neon SQL, DO `call`/`cast`/`view`, and allowed Secrets with `403 Forbidden` on any unauthorized access and automatic cleanup on allocation stop.
* **Definition vs Deployment separation (`alakir run`):** Immutable Job definitions (`ClusterState.job_defs`) and Workflow classes (`DoClassSpec.workflow`) are registered separately from individual runs so `POST /v1/run/{name}` / `alakir run` triggers executions by name with zero build/spec re-transmission.
