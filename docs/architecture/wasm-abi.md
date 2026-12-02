# Alakir Workers & Durable Objects — Wasm ABI Specification

This document specifies the **language-agnostic binary interface** between the Alakir host runtime (`wasmtime`) and guest WebAssembly modules (`wasm32-unknown-unknown`). Any language that compiles to WebAssembly (Rust, Zig, Go/TinyGo, AssemblyScript, MoonBit, C, etc.) can implement an Alakir SDK against this spec.

---

## 1. Execution Model & Guarantees

Alakir executes every Worker, Durable Object, and Workflow as a **pure, sans-IO state transition**:

```
step: (class, state, msg, ctx)  ──►  (state', cmds, logs)
view: (class, state, req, ctx)  ──►  (response?, logs)
```

- **Zero host / WASI imports:** The host instantiates the module with an empty import list (`&[]`). Modules cannot perform ambient I/O, syscalls, or read wall clocks directly.
- **Deterministic by construction:** Time (`now_ms`) and randomness (`rng_seed`) are supplied by the host in `ctx`, enabling full Deterministic Simulation Testing (DST) and reproducible replay.
- **Fault isolation:** Each invocation runs in a fresh `wasmtime::Store` bounded by `max_fuel`, `max_memory_mb`, and `max_output_bytes`. Traps, panics, OOMs, or fuel exhaustion abort only that single step without crashing the host or mutating committed state.
- **Atomic commits (Durable Objects & Workflows):** The host commits `state'` (as 4 KiB page diffs) and all emitted durable `cmds` atomically in a single DO Shard Raft log entry.
- **Ephemeral multi-turn execution (Request Workers):** Request Workers start with empty `state` per HTTP request and run an in-memory multi-turn loop (0 Raft writes), feeding `EffectResult`s back into `alakir_step` until the guest emits `ReplyHttp`.

---

## 2. Required WebAssembly Exports

Every compliant `wasm32-unknown-unknown` module **MUST** export:

| Export | Signature | Description |
|---|---|---|
| `memory` | `(memory ...)` | Linear memory used for host ↔ guest buffer exchange. |
| `alakir_alloc` | `(len: u32) -> ptr: u32` | Allocates `len` contiguous bytes in linear memory and returns the byte offset `ptr`. The host writes the encoded input buffer here. |
| `alakir_step` | `(ptr: u32, len: u32) -> packed: u64` | Executes one state transition on `memory[ptr .. ptr + len]`. Returns `(out_ptr << 32) \| out_len` pointing to the encoded `StepOutput`. |
| `alakir_view` | `(ptr: u32, len: u32) -> packed: u64` | Executes a pure, lock-free read on `memory[ptr .. ptr + len]`. Returns `(out_ptr << 32) \| out_len` pointing to the encoded `ViewOutput`. *(Request-only workers may return `ViewOutput { response: None, logs: [] }`.)* |

### Optional Export: ABI Version Negotiation

| Export | Signature | Description |
|---|---|---|
| `alakir_abi_version` | `() -> version: u32` | Returns the wire-encoding ABI version supported by the guest. If absent, the host assumes **`0`** (legacy JSON). New SDKs **SHOULD** export `alakir_abi_version() -> 1`. |

Because each step runs in a fresh `wasmtime::Store`, guests do **not** need to export a `dealloc` function — linear memory is reclaimed automatically when the call completes.

---

## 3. Wire Encoding

| ABI Version | Encoding | Status | Notes |
|---|---|---|---|
| `0` | UTF-8 JSON | Legacy (current Rust `alakir-sdk` v0) | `bytes` fields serialize as JSON arrays; retained temporarily for backwards compatibility. |
| **`1`** | **CBOR (RFC 8949)** | **Target standard** | Native major-type-2 byte strings (zero bloat on `state`, HTTP bodies, payloads), map-keyed forward-compatible structs, tiny zero-dep decoders in every language. |

Rules for ABI v1 (CBOR):
- All structs encode as CBOR maps with string keys matching the field names below.
- Unknown map keys **MUST** be ignored by both host and guest (forward compatibility).
- Omitted optional / defaulted fields **MUST** decode to their defaults (`[]`, `{}`, `null`, `0`, `false`).
- Tagged enums encode as single-entry maps `{ "<Variant>": { ...fields } }` (or a plain string `"<Variant>"` for unit variants like `"DestroySelf"`).
- `bytes` fields MUST use CBOR byte strings (major type 2), never arrays of integers.

---

## 4. Data Types

### 4.1 Core Identifiers & HTTP

```text
ObjectKey {
  worker: string,        // registered worker/app namespace
  class:  string,        // DO or Workflow class name
  id:     string,        // instance identifier (e.g. "clerk:user_123")
}

CasDigest = string       // "sha256:<64 lowercase hex chars>"

HttpRequest {
  id:      u64,          // unique request correlation ID assigned by host
  method:  string,       // "GET", "POST", ...
  path:    string,       // raw request path (e.g. "/api/me")
  query:   map<string, string>,
  headers: map<string, string>, // lowercased header names
  body:    bytes,
}

HttpResponse {
  status:  u16,
  headers: map<string, string>,
  body:    bytes,
}

LogEntry {
  level:   "debug" | "info" | "warn" | "error",
  message: string,
}
```

### 4.2 Context (`StepContext` & `ViewContext`)

```text
StepContext {
  now_ms:   u64,                  // authoritative wall-clock ms since Unix epoch
  rng_seed: bytes,                // 16-byte host-supplied seed (deterministic under DST)
  env:      map<string, string>,  // resolved env + declared capability secrets
  self_key: ObjectKey?,           // present for DOs/Workflows, null for Request Workers
}

ViewContext {
  now_ms:   u64,
  env:      map<string, string>,
  self_key: ObjectKey?,
}
```

**Deterministic RNG guidance for SDKs:** SDKs SHOULD expose helper methods (`ctx.uuid_v4()`, `ctx.random_u64()`) backed by a local deterministic PRNG (e.g. SplitMix64 or ChaCha) seeded from `ctx.rng_seed`. Multiple calls within a single step advance the PRNG locally, guaranteeing identical replay under DST.

---

## 5. Step & View Envelopes

```text
StepInput {
  class: string,         // "" for Request Workers; class name for DOs/Workflows
  state: bytes,          // opaque guest-managed state (empty bytes on first step)
  msg:   Msg,
  ctx:   StepContext,
}

StepOutput {
  state: bytes,          // new opaque state (unchanged bytes -> 0 WAL page writes)
  cmds:  list<Cmd>,      // ordered side-effect commands executed by host
  logs:  list<LogEntry>, // structured logs captured by host (never persisted in DO state)
}

ViewInput {
  class: string,
  state: bytes,
  req:   HttpRequest,
  ctx:   ViewContext,
}

ViewOutput {
  response: HttpResponse?, // null -> host responds 404
  logs:     list<LogEntry>,
}
```

---

## 6. Inbound Messages (`Msg`)

```text
Msg =
  | Http {
      req: HttpRequest,
    }
  | Call {
      from:    ObjectKey?,   // caller identity (null if external / Nix service)
      call_id: u64,          // correlation token for Cmd::ReplyCall
      payload: bytes,
    }
  | Cast {
      from:    ObjectKey?,
      payload: bytes,
    }
  | Alarm {
      tag:         string,
      fired_at_ms: u64,
    }
  | EffectResult {
      id:     u64,           // matches the guest-chosen `id` on the originating Cmd
      result: EffectOutput,
    }
```

---

## 7. Outbound Commands (`Cmd`)

Every command that accesses a cluster resource (DOs, Databases, CAS, Leases, Secrets, external HTTP) is checked by the host against the workload's declared **Capabilities** (see [workloads-and-capabilities.md](./workloads-and-capabilities.md)). Disallowed commands return `EffectOutput::CapabilityDenied` without performing side effects.

```text
Cmd =
  // --- Replies ---
  | ReplyHttp {
      req_id:   u64,         // must match HttpRequest.id
      response: HttpResponse,
    }
  | ReplyCall {
      call_id:  u64,         // must match Msg::Call.call_id
      payload:  bytes,
    }

  // --- Inter-Actor Messaging (Elixir call / cast) ---
  | CallDo {
      id:         u64,       // guest correlation ID for Msg::EffectResult
      target:     ObjectKey,
      payload:    bytes,
      timeout_ms: u64?,      // optional override (host default e.g. 5_000 ms)
    }
  | CastDo {
      target:  ObjectKey,    // durable fire-and-forget (deduplicated at-most-once)
      payload: bytes,
    }

  // --- HTTP / HTTPS (Internal `<svc>.alakir` & External Egress) ---
  | HttpFetch {
      id:         u64,
      method:     string,
      url:        string,    // supports http:// and https://
      headers:    map<string, string>,
      body:       bytes,
      timeout_ms: u64?,      // configurable (e.g. up to 300_000 ms for LLM calls)
      detached:   bool,      // true = fire-and-forget (`waitUntil`), no EffectResult delivered
    }

  // --- Managed Postgres (Mini-Neon) ---
  | QueryDb {
      id:     u64,
      db:     string,
      branch: string?,       // defaults to "main"
      sql:    string,
      params: list<SqlParam>,// bound parameters ($1, $2, ...)
    }

  // --- Content-Addressable Store (S3 CAS + Static Assets) ---
  | CasPut {
      id:   u64,
      data: bytes,           // host stores in CAS and pins to caller if DO
    }
  | CasGet {
      id:     u64,
      digest: CasDigest,
    }
  | ReadAsset {
      id:   u64,
      path: string,          // resolves via Worker's static assets manifest in CAS
    }

  // --- Distributed Leases (Chubby) ---
  | AcquireLease {
      id:     u64,
      name:   string,
      ttl_ms: u64,
    }
  | RenewLease {
      id:          u64,
      name:        string,
      fence_token: u64,
      ttl_ms:      u64,
    }
  | ReleaseLease {
      id:          u64,
      name:        string,
      fence_token: u64,
    }

  // --- Timers & Ephemeral Lifecycle ---
  | SetAlarm {
      fire_at_ms: u64,
      tag:        string,
    }
  | CancelAlarm {
      tag: string,
    }
  | DestroySelf              // marks DO/Workflow terminal: flushes/replies, then tombstones & GCs timeline
```

```text
SqlParam =
  | Null
  | Bool(bool)
  | Int(i64)
  | Float(f64)
  | Text(string)
  | Bytes(bytes)
```

---

## 8. Effect Outputs (`EffectOutput`)

```text
EffectOutput =
  | Http { status: u16, headers: map<string, string>, body: bytes }
  | HttpErr { message: string }
  | DoReply { payload: bytes }
  | DoErr { message: string }
  | DbRows { columns: list<string>, rows: list<list<SqlParam>> }
  | DbErr { message: string }
  | CasPutOk { digest: CasDigest }
  | CasBytes { data: bytes, content_type: string? }
  | CasNotFound
  | CasErr { message: string }
  | LeaseOk { fence_token: u64, expires_at_ms: u64 }
  | LeaseConflict { message: string }
  | LeaseErr { message: string }
  | CapabilityDenied { capability: string, detail: string }
```

---

## 9. Guest SDK Implementation Checklist (Any Language)

To write a compliant Alakir SDK in a new language:
1. Compile to `wasm32-unknown-unknown` with **zero imports**.
2. Export `memory`, `alakir_alloc`, `alakir_step`, `alakir_view`, and `alakir_abi_version() -> 1`.
3. Implement CBOR (RFC 8949) codecs for `StepInput`, `StepOutput`, `ViewInput`, and `ViewOutput`.
4. Wrap `StepContext` in a `Ctx` helper exposing `now_ms()`, `uuid_v4()`, `random_u64()`, `env(key)`, and `log(level, msg)`.
5. Expose ergonomic typed wrappers for `State` serialization and `Actor::update(&mut state, msg, ctx) -> Vec<Cmd>` / `Actor::view(&state, req, ctx) -> Option<HttpResponse>`.
6. Verify determinism by running the actor's `update` pure function in unit/property tests without a Wasm host at all.
