# Slice 4 — In-Process L7 Reverse Proxy & Raft-Backed TLS/ACME

Closes the loop on the "single binary, zero extra daemons" design by adding an in-process HTTP/HTTPS reverse proxy and leader-coordinated TLS/ACME certificate management backed by Raft.

## Key Boundaries

- **Atomic routing snapshot:** Every edge node reads an immutable `IngressSnapshot` derived from its local Raft `ClusterState` mirror (`derive_routes` + `certs` + `acme_challenges`) — zero config files, zero reload latency.
- **Dynamic SNI (`ClusterCertResolver`):** Serves certificates replicated through Raft immediately via `rustls::server::ResolvesServerCert`.
- **Leader-only ACME (`instant-acme` HTTP-01):** Only the Raft leader initiates/renews ACME orders (no Let's Encrypt rate-limit races). Pending HTTP-01 tokens are replicated via `ClusterState.acme_challenges` so *any* edge node answers `/.well-known/acme-challenge/<token>` from local memory.
- **Systemd socket activation (`LISTEN_FDS`):** Optional pre-bound `:80`/`:443` fd adoption on Linux for rootless edge binding and zero dropped SYNs on daemon restart.

## Stack Order

1. `slice4-00-plan` — Slice 4 design doc, `acme_challenges` in `ClusterState`, and `hyper` + `instant-acme` deps.
2. `slice4-01-ingress` — Pure L7 router (`router.rs`), dynamic SNI resolver + `CertIssuer` (`SelfSignedIssuer` + `AcmeHttp01Issuer`) (`tls.rs`), and `hyper` HTTP/HTTPS proxy (`proxy.rs`) + routing/SNI unit tests.
3. `slice4-02-wire-e2e` — Wire ingress + leader cert manager into `daemon.rs`/`cli.rs` + real multi-node HTTPS ingress E2E test (cert issued on leader, replicated via Raft, served over HTTPS by follower node to real backend, rolling update traffic shift).
