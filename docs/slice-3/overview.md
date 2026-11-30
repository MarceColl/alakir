# Slice 3 — Multi-Node mTLS Raft, `alakir join`, & Kernel WireGuard Mesh

Turns single-node `alakir` into a real multi-node HA cluster with self-contained PKI/mTLS control plane and self-contained kernel WireGuard data plane.

## Key Boundaries

- **Control plane transport (mTLS TCP on `control_addr`):** Raft RPCs, agent heartbeats, and leader-forwarded commands run over mTLS independently of WireGuard so a WireGuard change can never brick Raft.
- **Data plane mesh (kernel WireGuard `alakir0`):** Every node generates a Curve25519 keypair locally and reconciles `alakir0` peers statelessly via `diff_wg`.
- **Self-contained PKI:** `alakir init` generates a Cluster Root CA (`ca.pem` / `ca.key`), node leaf cert, WireGuard keypair, and `join_token`. `POST /v1/join` verifies the token, allocates a `NodeId`, signs a node leaf cert, and commits `AddNode` + Raft `AddVoter`/`AddLearner`.

## Stack Order

1. `slice3-00-plan` — Slice 3 design doc and minimal TLS/WireGuard crate deps.
2. `slice3-01-tls-wg` — Cluster PKI (`tls.rs`), Curve25519 keygen, `WgRuntime` trait (`MockWgRuntime` + Linux `KernelWgRuntime` over netlink), and unit tests.
3. `slice3-02-peer-transport` — Length-prefixed mTLS `PeerTransport` (`peer.rs`) with non-blocking reconnecting peer writers and loopback mTLS tests.
4. `slice3-03-multinode-join` — Wire `PeerTransport`, `WgRuntime`, `POST /v1/join`, leader forwarding, `alakir join`/`token` CLI, and a real 4-node (3 voters + 1 worker) localhost mTLS E2E test with leader kill failover.
