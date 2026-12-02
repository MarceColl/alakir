# Workloads, Unified Primitives & Capability Graph

Alakir exposes one consistent model across **Nix + systemd services**, **one-shot Jobs**, **Request Workers**, **Durable Objects**, **Workflows**, and **Databases**:
1. **Definitions are separate from Deployments/Runs.**
2. **All workloads share the same core primitives.**
3. **Every cross-resource access is declared and enforced through a Capability Graph.**
4. **One tiny CLI (`alakir deploy`, `alakir run`) drives everything.**

---

## 1. Definition vs Deployment / Run

Conflating *what a workload is* with *when/how it runs* makes it impossible to trigger workloads manually via API/CLI without re-supplying their full build and execution spec. Alakir separates them cleanly:

| Workload Kind | **Definition** *(immutable manifest in CAS, pinned by `name + gen` in Raft)* | **Deployment / Run** *(live coordination state in Raft)* |
|---|---|---|
| **Service** | `store_path`, `exec`, `resources`, `healthcheck`, `internal_port`, `env`, `capabilities` | `replicas`, public `routes`, `placement`, `strategy`, live `allocs` |
| **Job** | `store_path`, `exec`, `resources`, `max_retries`, `env`, `capabilities` | Triggered on demand (`alakir run <job>`), by `cron`, or by `pre_deploy` — referencing only the registered job name |
| **Worker** *(Request/Edge)* | `wasm_digest`, `assets_digest`, `limits` (`max_fuel`, `max_memory_mb`, `reply_timeout_ms`), `env`, `capabilities` | Bound HTTP `routes` (supports canary/staged routing across generations) |
| **Durable Object** | `wasm_digest`, `class`, `idle_hibernate_ms`, `limits`, `env`, `capabilities` | Addressable instances `class/<id>` hosted on RF=3 DO shards, invoked via `CallDo`/`CastDo` or HTTP |
| **Workflow** | Ephemeral DO class definition (`wasm_digest`, `class`, `limits`, `capabilities`) that cleans up via `Cmd::DestroySelf` | Triggered via `CallDo`/`CastDo` or manual `alakir run <workflow> <id> --input ...`; survives crashes/rebalances in Mini-Neon until completion |
| **Database** | `name`, schema/migrations | `replicas`, `branches`, `archive`, `idle_suspend_ms` |

---

## 2. Unified Primitives Across All Workloads

Every Alakir primitive is available to **every** workload type — a native Nix service, a one-shot Job, a Request Worker, and a Durable Object all use the same underlying cluster capabilities:

| Primitive | Operations | Elm-Wasm Interface (`Ctx` / `Cmd`) | Nix Service / Job Interface (`ALAKIR_SOCK`) |
|---|---|---|---|
| **Clock & Entropy** | Current wall time, deterministic UUID/random | `ctx.now_ms()`, `ctx.uuid_v4()`, `ctx.random_u64()` *(host-supplied on `StepInput`, 100% DST-pure)* | Standard OS syscalls |
| **Logging** | Structured actor/service logs | `ctx.log(...)` *(pure `StepOutput.logs` → `/v1/logs/worker/...`)* | stdout/stderr (`journald` → `/v1/logs/...`) |
| **CAS** | `put(bytes) -> digest`, `get(digest)`, `head(digest)` | `Cmd::CasPut`, `Cmd::CasGet`, `Cmd::ReadAsset` | `ALAKIR_SOCK` `/v1/cas/...` |
| **Leases** | `acquire`, `renew`, `release` (monotonic `fence_token`) | `Cmd::AcquireLease`, `Cmd::RenewLease`, `Cmd::ReleaseLease` | `ALAKIR_SOCK` `/v1/leases/...` |
| **Databases** | Parameterized SQL / `pgwire` | `Cmd::QueryDb { id, db, sql, params }` | `DATABASE_URL` + `ALAKIR_SOCK` |
| **Durable Objects** | Elixir-style sync **`call`** & async **`cast`** | `Cmd::CallDo { id, target, payload, timeout_ms }`, `Cmd::CastDo { target, payload }`, `Cmd::ReplyCall` | `ALAKIR_SOCK` `/v1/do/...` |
| **Services** | Internal HTTP/TCP (`<svc>.alakir`) | `Cmd::HttpFetch` (with configurable `timeout_ms`) | `<svc>.alakir` DNS/VIP |
| **Secrets** | Read declared named secrets | `ctx.secret("KEY")` (resolved from Raft `secret_env`) | Scoped `/run/alakir/creds/` + env |
| **Egress** | Outbound HTTPS (TLS via `hyper-rustls`) | `Cmd::HttpFetch` (plus detached background fetch for `waitUntil`) | Direct HTTPS (allowlist-enforceable) |
| **Lifecycle** | Durable timers & self-cleanup | `Cmd::SetAlarm`, `Cmd::CancelAlarm`, `Cmd::DestroySelf` | systemd restart / exit code |

### Request Workers vs Durable Objects vs Workflows
- **Request Worker (edge router / multi-turn read-orchestrator):** Executes an ephemeral, in-memory multi-turn loop (0 Raft writes per request) that can emit `CallDo`, `CastDo`, `HttpFetch`, `QueryDb`, `CasGet`, `ReadAsset`, and detached background `HttpFetch` (`waitUntil`) before emitting `Cmd::ReplyHttp`. If the node dies mid-request, the HTTP connection drops and the client retries.
- **Durable Object:** Long-lived single-writer actor backed by DO Shard Multi-Raft + Mini-Neon PageServer. Hibernates to S3 at 0 RAM when idle; supports lock-free `view(&state, req, ctx)` reads (including `AT LSN`).
- **Workflow:** A Durable Object that represents one finite execution (e.g. `story-workflow/<requestKey>`). Survives node crashes, restarts, and rebalances via durable outbox + alarms, then emits `Cmd::DestroySelf` when done so its timeline and metadata are reclaimed automatically.

---

## 3. Deny-by-Default Capability Graph

Every workload Definition explicitly declares what it can touch:

```nix
capabilities = {
  secrets   = [ "GATEWAY_API_TOKEN" "TYPESAFE_API_KEY" ];
  databases = [ "dictionary" ];
  dos       = [ { class = "user"; ops = [ "call" ]; }
                { class = "content-plan"; ops = [ "call" "cast" ]; } ];
  services  = [ "morphology" ];
  cas       = [ "read" "write" ];
  leases    = [ "billing/*" ];
  egress    = [ "gateway.ai.cloudflare.com" "api.typesafe.ai" ];
};
```

### How Enforcement Works
1. **Deploy-time validation:** `alakir deploy` builds the full directed capability graph across the app/cluster and **fails closed** if any referenced secret, database, service, or DO class does not exist (no silent runtime misconfigurations).
2. **Runtime enforcement (Wasm):** `DoRuntime` checks the calling workload's capability set on every `Cmd` (`HttpFetch` host, `CallDo`/`CastDo` target class, `QueryDb` database, `CasPut`/`CasGet`, `AcquireLease` prefix) and only injects declared secrets into `StepInput`.
3. **Runtime enforcement (Nix Services & Jobs):** Each systemd allocation receives an identity-bound local Unix socket (`/run/alakir/alloc-<id>.sock` via `ALAKIR_SOCK`). The local daemon identifies the caller from the socket and runs the **exact same capability check**.
4. **Introspection:** Because the graph is stored as structured metadata in the definitions, `alakir graph` and `/ui` render exact "who can access what" dependencies automatically.

---

## 4. Declarative Nix Packaging & Tiny CLI

There is no `deploy-worker` vs `deploy-service` split. The CLI surface stays tiny:
- **`alakir deploy [flake-ref]`** — evaluates the Nix app definition, uploads only missing blobs to S3 CAS (deduped via `POST /v1/cas/missing`), copies Nix closures for native services/jobs, validates the capability graph and required secrets, registers Definitions, and reconciles Deployments.
- **`alakir run <job-or-workflow> [id] [--input ...]`** — triggers a registered Job or Workflow by name without re-supplying its definition.
- **`alakir graph`** — inspects the live capability graph.

### Example Nix App Declaration (`flake.nix`)
```nix
alakir.${system}.default = alakir.mkApp {
  databases.dictionary = { idle_suspend_ms = 60000; };

  services.morphology = alakir.mkService {
    package = self.packages.${system}.morphology;
    exec = [ "bin/katarineko-morphology" ];
    replicas = 2;
    internal_port = 8080;
    resources = { memory_mb = 512; cpu_millicores = 500; };
  };

  workers.edge = alakir.mkWorker {
    package = self.packages.${system}.katarineko-wasm;
    assets = ./public;
    routes = [ { host = "katarineko.com"; path_prefix = "/"; } ];
    capabilities = {
      secrets = [ "CLERK_PEM_PUBLIC_KEY" "POSTHOG_PROJECT_TOKEN" ];
      databases = [ "dictionary" ];
      dos = [ "user" "content-plan" ];
      cas = [ "read" ];
      egress = [ "eu.i.posthog.com" "api.clerk.com" ];
    };
  };

  dos.user = alakir.mkDo { ... };
  dos.content-plan = alakir.mkDo { ... };
  workflows.story-generation = alakir.mkWorkflow { ... };
  jobs.import-dictionary = alakir.mkJob { ... };
};
```
