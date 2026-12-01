<p align="center">
  <img src="assets/logo.svg" alt="Alakir elemental pixel vortex" width="120" />
</p>

<h1 align="center">Alakir</h1>

<p align="center">
  A self-contained, pure-Rust single-binary cluster orchestrator and cloud runtime.
</p>

---

## What's Inside

- **Raft Consensus & Chubby Coordination** — Sans-IO Raft (`alakir-core`) with linearizable `ReadIndex`, dynamic node join/remove (`POST /v1/join`, `DELETE /v1/nodes/{id}`), strictly monotonic `NodeId` allocation, versioned CAS-KV, and distributed leases with monotonic fencing tokens.
- **Mesh, Ingress, Secrets & Jobs** — Zero-config kernel WireGuard overlay (`alakir0`), HTTP/HTTPS reverse proxy with ACME TLS, embedded `.alakir` DNS/VIP discovery, encrypted secrets, scheduled jobs & crons, and an embedded Web UI (`/ui`).
- **Managed Postgres (Level 1 & Level 2 Mini-Neon)** —
  - **Level 1 (Replicated):** Automated HA Postgres with Chubby leader fencing and `ANY 1` synchronous replication.
  - **Level 2 (Separated / Mini-Neon):** Pure-Rust Multi-Raft Safekeeper WAL quorum + S3 LSM PageServer (4 KiB immutable Delta/Image layers, O(1) CoW branching, `AT LSN <n>` time travel, branch-safe GC, scale-to-zero wake-on-connect) + stateless `pgwire` v3 SQL compute (`sqlparser`, JOINs, GROUP BY, CTEs, subqueries, ACID `BEGIN`/`COMMIT`/`ROLLBACK`/`SAVEPOINT`, SQLSTATE `40001`).
- **Deterministic Simulation Testing** — Verified with property-based chaos tests (`pg_level2_pbt`), standalone PostgreSQL `sqllogictest` suites (`pg_sqllogictest`), and real multi-container Kinoko DST workloads (`kinoko/chubby`, `kinoko/postgres`, `kinoko/postgres-l2`).

## Quick Start

```bash
# Bootstrap node 1
alakir init --data-dir /var/lib/alakir --addr 0.0.0.0:7400 --peer-addr <ip1>:7401
alakir daemon --data-dir /var/lib/alakir

# Join additional voter/worker nodes
alakir join --peer <ip1>:7400 --token <join-token> --role voter \
  --data-dir /var/lib/alakir --addr 0.0.0.0:7400 --peer-addr <ip2>:7401
alakir daemon --data-dir /var/lib/alakir
```

Open **`http://<ip1>:7400/ui`** for the cluster dashboard and built-in Mini-Neon SQL Console, or connect directly with `psql`:

```bash
psql "postgresql://postgres@127.0.0.1:5433/<db>?sslmode=disable"
# Or straight into an O(1) CoW branch:
psql "postgresql://postgres@127.0.0.1:5433/<db>/<branch>?sslmode=disable"
```

## Deploy on AWS (OpenTofu + NixOS)

See [examples/infra/aws/](examples/infra/aws/README.md) for a ready-to-run OpenTofu/Terraform example that boots a 3-AZ NixOS Graviton cluster with automatic Raft/WireGuard bootstrap, Let's Encrypt HTTPS, and a real S3 bucket + EC2 IMDSv2 IAM instance profile for Mini-Neon.

## Verification

```bash
cargo clippy --workspace --all-targets -- -D warnings
cargo test -p alakir-core --release
cargo test -p alakir --test pg_sqllogictest
cargo test -p alakir --test pg_level2_e2e
```
