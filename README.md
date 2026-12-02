<p align="center">
  <img src="assets/logo.svg" alt="Alakir elemental pixel vortex" width="120" />
</p>

<h1 align="center">Alakir</h1>

<p align="center">
  A self-contained, pure-Rust single-binary cluster orchestrator and cloud runtime.
</p>

---

Alakir is my solution to the current lack of solutions for self-hosting at scale for small teams.
My thesis is that if you provide a way to deploy workloads AND a set of core primitives to build systems reliably this will accelerate your development in the Agent age.

But more importantly it needs to be as painless and require as little moving parts as possible.

Alakir includes a series of primitives that build one on top of the other that I think make it a fairly unique setup:

## What's Inside

- **Locking and Leasing**, at the core there is a Raft-based leasing service for distributed systems, all the rest of the systems rely on this for cluster-coordination.
- **Painless databases**, Alakir includes a pg-compatible, object-storage backed database with branching. Your services can declare a database and it will be provisioned for you. This is included in the single binary.
- **Durable Objects**, Alakir includes a Durable Object runtime built on top of the two systems above with an opinionated Rust framwork for building them.
- **Workflows**, a Temporal SDK drop in replacement server built on top of the DO runtime. Take your existing Temporal workflows and run them unchanged inside Alakir or implement them with the Alakir SDK for a more principled approach.
- **Nix based services**, deploy your services using Nix and Systemd, no docker, no container registry.

## Why would I trust this?

The above is probably attractive but it sounds like a bug soup, thankfully before building this I also built [my own DST stack](https://kinoko.sh) (deterministic hypervisor + fuzzer) and all of the above has been extensively tested with it finding a lot of subtle bugs.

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
