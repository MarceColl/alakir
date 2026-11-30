# 03 — End-to-End Pure Cluster Simulation PBT

Wires `RaftNode` + `ClusterState` + leader `reconcile` + in-memory `LivenessTracker` + simulated node agents (`diff_units`, `diff_wg`, `derive_routes`) over the fault-injecting network simulator.

Verifies full-system invariants under concurrent deploys, rollbacks, bad binaries, leader crashes, worker restarts, and network partitions:
- All converged nodes agree on `ClusterState`, `RoutingTable`, and WireGuard peers.
- Zero-downtime deploys & bad-deploy preservation hold even across leader elections.
- Partitioned nodes clean up zombie units upon reconnecting.
