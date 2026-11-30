# 01 — Cluster State, Scheduler & Node Differs

## Data Model

- `ClusterState`: deterministic (`BTreeMap`), immutable updates via `apply(state, cmd) -> ClusterState`.
- `Alloc`: immutable workload instance split cleanly into:
  - `desired` (leader-owned): `Run` -> `Drain { since }` -> `Stop`
  - `observed` (agent-owned): `Unknown | Pulling | Starting | Healthy | Unhealthy | Stopped`
- `free(state, node)`: pure function `node.capacity - sum(alloc.resources on node)`. No mutable free counters.
- Heartbeats stay off Raft; leader tracks liveness in memory and only commits `SetNodeStatus(Down | Ready)` on transitions.

## Reconciler

Pure function `reconcile(state, now) -> Vec<Command>`:
- Marks allocs on `Down` nodes as `Stop`.
- Schedules replacements / new generation allocs with rolling surge = 1 (or `Recreate` when requested).
- Filter: `Ready`, matching labels, fits `free(state, node)`, free port in `20000..60000`.
- Score: fewest active allocs of the same service, then lowest max(mem, cpu) utilization ratio, tie-break by `NodeId`.
- Drains old generation only once current generation has enough healthy allocs; stops drained allocs after `DRAIN_GRACE`; prunes stopped allocs.

## Node Differs

- `diff_units(state, node_id, local_units) -> Vec<UnitAction>` (`PullAndStart` / `StopAndClean`; draining units are left running).
- `diff_wg(state, node_id, local_peers) -> Vec<WgAction>`.
- `derive_routes(state) -> RoutingTable` (`desired == Run && observed == Healthy && node.status == Ready`).

## PBT Invariants

- Zero-downtime rolling deploy (healthy routable count never drops below `replicas` while nodes stay healthy).
- Bad-deploy safety (crashing new generation never drains the previous healthy generation).
- No port collisions, no capacity overcommit, no zombie units after partition heal.
- Convergence & idempotence of `diff_units` and `diff_wg`.
