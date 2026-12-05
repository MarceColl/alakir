# Alakir TODO

## Core Primitives: Zero-Polling & Self-Maintenance

- **Event-driven `JobRun` callbacks (`notify_do: Option<ObjectKey>` / `Cmd::RunJob`):**
  - Context: Today `_ci/Run` still runs a `1.5s` `POST /v1/jobs/status` poll (`ci_workflow.rs`) solely because Core Raft `Command::CreateJobAlloc` / `Command::FinishJob` does not push state transitions back to the caller DO (happy-path `_ci-exec` already pushes via `RecordJobOutput`, but worker OOM/crashes and impure effects like `deploy-aws` rely on the poll).
  - Add an optional `#[serde(default)] pub notify_do: Option<ObjectKey>` to `JobSpec` (expand-and-contract safe) — or expose a first-class `Cmd::RunJob` in `alakir-sdk` — so whenever Core Raft places (`CreateJobAlloc`) or completes (`FinishJob`) a `JobRun`, the leader daemon emits a `CastDo` directly to `notify_do` with `{ job_run_id, status, node_id }`.
  - Benefits every Wasm/DO workflow that spawns Nix Jobs (not just CI) and eliminates the last polling timer in `_ci/Run`, leaving only a slow ~5s lease-renewal / watchdog alarm (0 HTTP calls while builds run).

- **Superseded CI run auto-cancel on rapid pushes:**
  - Context: Multi-commit single pushes already trigger exactly 1 CI run (`after` SHA), but two separate pushes to the same `repo` + `git_ref` in quick succession currently run concurrently.
  - When `_ci/Repo` allocates a new run for `(repo, git_ref)`, automatically cast `CiRunCall::Cancel` to any older non-terminal run on the same `git_ref` (stopping its active `JobRun`s via `POST /v1/jobs/<id>/cancel` and releasing its `ci/drv/*` leases).

- **Scheduled automatic CAS GC & discovery bind cleanup:**
  - Add a periodic (e.g., daily or size-threshold) leader-triggered `CasStore::gc_sweep` combining `ClusterState::cas_roots()`, `DoShardManager::all_cas_roots()`, and `CiController::collect_cas_roots()` so orphaned blobs never accumulate in S3.
  - Fix the repeating `discovery bind cch-go (10.101.111.83:80) failed: Address already in use` log noise when local discovery VIP binding retries an already-bound address.

## Mini-Neon Storage & Indexing Improvements

0. **Flip `PeerFrame` sender from JSON to CBOR (follow-up after rolling deploy)**
   - `neon_compute.rs` now performs incremental `HeapPage` tail append on `INSERT` (`append_table_rows_to_staged`), `peer.rs` already decodes both `0x01 || CBOR` and JSON with `128 MiB` max frames & size-scaled write timeouts, and `neon_backend.rs` scales Safekeeper commit deadlines.
   - Once all cluster nodes are running this release, flip `PeerMesh::send` in `peer.rs` from `serde_json::to_vec` to `encode_peer_frame_cbor` for ~3.5× smaller Raft WAL frames with zero downtime.

1. **Index-only scans & `ORDER BY` / range optimizations**
   - Support index-only scans (and `CREATE INDEX ... INCLUDE (...)` covering columns) to avoid heap page lookups when all referenced columns are present in the index.
   - Support composite prefix + trailing range predicates (`WHERE a = $1 AND b >= $2 AND b < $3`) and `ORDER BY ... [ASC|DESC] LIMIT k` directly from index order without sorting the full result set.
   - Support `IS NULL` / `IS NOT NULL` and `IN (...)` multi-probe index scans.

2. **Expression indexes**
   - Support `CREATE [UNIQUE] INDEX ... ON tbl (expr)` (partial `WHERE` indexes are already supported and paged on 4 KiB B+Trees).

3. **Statistics & cost-based planner (`ANALYZE`)**
   - Track per-table row counts, per-column MCVs / distinct estimates, and choose between `IndexScan` and `SeqScan` by estimated page cost rather than pure heuristics.
