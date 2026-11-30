# Slice 1 — Pure Core & Property-Based Verification

Pure, zero-I/O Rust core (`alakir-core`) verified via deterministic seeded property-based testing before adding OS adapters (`systemd`, netlink WireGuard, mTLS, ingress).

## Stack Order

1. `00-plan` — Workspace skeleton, `flake.nix`, and Slice 1 design specs.
2. `01-cluster` — `ClusterState`, pure `apply`, pure `free` accounting, leader `reconcile`, stateless node differs (`diff_units`, `diff_wg`, `derive_routes`), and stateful PBTs.
3. `02-raft` — Sans-IO Raft (PreVote, Learners, Snapshots, single-server membership changes) and fault-injecting network PBTs.
4. `03-sim` — End-to-end pure multi-node cluster simulation PBT wiring Raft + ClusterState + reconciler + simulated node agents under deploys, crashes, and partitions.
