# Slice 2 — Single-Node Real Daemon (WAL, Nix, systemd, CLI)

Turns the pure `NodeEngine` from Slice 1 into a runnable single-node `alakir` binary with crash-safe persistence, real Linux `systemd` (D-Bus) + Nix binary cache adapters, HTTP control API, and CLI.

## Stack Order

1. `slice2-00-plan` — Slice 2 design doc, optional `serde` feature on `alakir-core`, and minimal binary deps (`serde`, `serde_json`, `tokio`, `clap`, Linux-only `zbus`).
2. `slice2-01-wal` — Crash-safe `WalStore` (`hard_state.json`, `snapshot.json`, append-only `raft.wal` with fsync + atomic temp-rename + torn-tail recovery) + crash/truncation PBTs.
3. `slice2-02-runtime` — Stateless `UnitRuntime` trait, `MockRuntime` (macOS/testable), Linux `SystemdRuntime` (`zbus` transient units, cgroups v2, `DynamicUser`, `ProtectSystem`, `LoadCredential=`, `journalctl` logs, Nix binary cache pull + `gcroots`), and async TCP/HTTP health prober.
4. `slice2-03-daemon-cli` — Async `alakir daemon` loop wiring `NodeEngine` + `WalStore` + `UnitRuntime`, lightweight HTTP/1.1 JSON API, and `init`/`daemon`/`deploy`/`status`/`rollback`/`delete`/`secret`/`logs` CLI + localhost E2E tests (including crash/restart WAL recovery).
