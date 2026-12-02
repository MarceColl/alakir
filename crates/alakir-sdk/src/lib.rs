//! Pure Elm-like actor SDK for Alakir Workers & Durable Objects (Wasm ABI v1 / CBOR).
//!
//! Actors are pure, deterministic state transitions:
//! - `update(state, msg, ctx) -> (state', Vec<Cmd>)`
//! - `view(&state, req, ctx) -> Option<HttpResponse>`
//!
//! Because `update` performs zero ambient I/O (wall clock, PRNG seed, env/secrets, and
//! structured log collection all flow through `&mut Ctx`), Alakir can atomically commit
//! `state'` and outbound `Cmd`s to Multi-Raft storage and freely evict, hibernate, replay,
//! or migrate an actor between any two messages.

use std::collections::BTreeMap;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

/// Serde helper that encodes `Vec<u8>` as raw CBOR byte strings (major type 2) in binary
/// formats like `ciborium`, while still accepting JSON byte arrays `[u8]` for ABI v0 compat.
pub mod bytes_serde {
    use serde::{Deserializer, Serializer, de};

    pub fn serialize<S: Serializer>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bytes(bytes)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<u8>, D::Error> {
        struct BytesVisitor;

        impl<'de> de::Visitor<'de> for BytesVisitor {
            type Value = Vec<u8>;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a byte string or sequence of bytes")
            }

            fn visit_bytes<E: de::Error>(self, v: &[u8]) -> Result<Self::Value, E> {
                Ok(v.to_vec())
            }

            fn visit_byte_buf<E: de::Error>(self, v: Vec<u8>) -> Result<Self::Value, E> {
                Ok(v)
            }

            fn visit_seq<A: de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let mut out = Vec::with_capacity(seq.size_hint().unwrap_or(0));
                while let Some(b) = seq.next_element::<u8>()? {
                    out.push(b);
                }
                Ok(out)
            }
        }

        deserializer.deserialize_any(BytesVisitor)
    }
}

/// Current Wasm wire ABI version implemented by this SDK (`1` = CBOR).
pub const ALAKIR_ABI_VERSION: u32 = 1;

/// Globally unique address of a Durable Object instance.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ObjectKey {
    pub worker: String,
    pub class: String,
    pub id: String,
}

impl ObjectKey {
    pub fn new(worker: impl Into<String>, class: impl Into<String>, id: impl Into<String>) -> Self {
        Self {
            worker: worker.into(),
            class: class.into(),
            id: id.into(),
        }
    }

    pub fn timeline_id(&self) -> String {
        format!("{}/{}/{}", self.worker, self.class, self.id)
    }
}

/// Structured log severity captured by the host on `StepOutput` / `ViewOutput`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LogLevel {
    Debug,
    Info,
    Warn,
    Error,
}

/// Single structured log record emitted via `ctx.log(...)` (never persisted in DO state).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogEntry {
    pub level: LogLevel,
    pub message: String,
}

/// Host-supplied deterministic execution context for `alakir_step`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepContext {
    #[serde(default)]
    pub now_ms: u64,
    #[serde(default, with = "bytes_serde")]
    pub rng_seed: Vec<u8>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    #[serde(default)]
    pub self_key: Option<ObjectKey>,
}

/// Host-supplied read-only execution context for `alakir_view`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ViewContext {
    #[serde(default)]
    pub now_ms: u64,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    #[serde(default)]
    pub self_key: Option<ObjectKey>,
}

/// Ergonomic actor step context providing authoritative clock, deterministic PRNG/UUIDs,
/// resolved environment/secrets, self identity, and structured log collection.
#[derive(Debug, Clone)]
pub struct Ctx {
    now_ms: u64,
    rng_state: u64,
    env: BTreeMap<String, String>,
    self_key: Option<ObjectKey>,
    logs: Vec<LogEntry>,
}

impl Ctx {
    pub fn from_context(ctx: StepContext) -> Self {
        let mut s0: u64 = 0x9e37_79b9_7f4a_7c15;
        for (idx, chunk) in ctx.rng_seed.chunks(8).enumerate() {
            let mut buf = [0u8; 8];
            buf[..chunk.len()].copy_from_slice(chunk);
            let word = u64::from_le_bytes(buf);
            s0 ^= word.rotate_left(((idx as u32) * 17) & 63);
            s0 = splitmix64_mix(s0);
        }
        if ctx.rng_seed.is_empty() {
            s0 = splitmix64_mix(ctx.now_ms ^ 0xa076_1d64_78bd_642f);
        }
        Self {
            now_ms: ctx.now_ms,
            rng_state: s0,
            env: ctx.env,
            self_key: ctx.self_key,
            logs: Vec::new(),
        }
    }

    /// Authoritative host wall-clock timestamp in milliseconds since Unix epoch.
    pub fn now_ms(&self) -> u64 {
        self.now_ms
    }

    /// Read a resolved environment variable or bound cluster secret.
    pub fn env(&self, key: &str) -> Option<&str> {
        self.env.get(key).map(String::as_str)
    }

    /// Full map of resolved environment variables and bound secrets.
    pub fn env_map(&self) -> &BTreeMap<String, String> {
        &self.env
    }

    /// This Durable Object's own `ObjectKey` (`None` for stateless Request Workers).
    pub fn self_key(&self) -> Option<&ObjectKey> {
        self.self_key.as_ref()
    }

    /// Deterministic host-seeded 64-bit pseudo-random integer (SplitMix64).
    pub fn random_u64(&mut self) -> u64 {
        self.rng_state = self.rng_state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        splitmix64_mix(self.rng_state)
    }

    /// Deterministic RFC 4122 version-4 UUID derived from `ctx.rng_seed`.
    pub fn uuid_v4(&mut self) -> String {
        let hi = self.random_u64();
        let lo = self.random_u64();
        let mut b = [0u8; 16];
        b[..8].copy_from_slice(&hi.to_be_bytes());
        b[8..].copy_from_slice(&lo.to_be_bytes());
        // RFC 4122 v4 version & variant bits.
        b[6] = (b[6] & 0x0f) | 0x40;
        b[8] = (b[8] & 0x3f) | 0x80;
        format!(
            "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
            b[0],
            b[1],
            b[2],
            b[3],
            b[4],
            b[5],
            b[6],
            b[7],
            b[8],
            b[9],
            b[10],
            b[11],
            b[12],
            b[13],
            b[14],
            b[15]
        )
    }

    pub fn log(&mut self, level: LogLevel, message: impl Into<String>) {
        self.logs.push(LogEntry {
            level,
            message: message.into(),
        });
    }

    pub fn debug(&mut self, message: impl Into<String>) {
        self.log(LogLevel::Debug, message);
    }

    pub fn info(&mut self, message: impl Into<String>) {
        self.log(LogLevel::Info, message);
    }

    pub fn warn(&mut self, message: impl Into<String>) {
        self.log(LogLevel::Warn, message);
    }

    pub fn error(&mut self, message: impl Into<String>) {
        self.log(LogLevel::Error, message);
    }

    pub fn into_logs(self) -> Vec<LogEntry> {
        self.logs
    }
}

/// Ergonomic read-only context passed to `Actor::view`.
#[derive(Debug, Clone)]
pub struct ViewCtx {
    now_ms: u64,
    env: BTreeMap<String, String>,
    self_key: Option<ObjectKey>,
    logs: Vec<LogEntry>,
}

impl ViewCtx {
    pub fn from_context(ctx: ViewContext) -> Self {
        Self {
            now_ms: ctx.now_ms,
            env: ctx.env,
            self_key: ctx.self_key,
            logs: Vec::new(),
        }
    }

    pub fn now_ms(&self) -> u64 {
        self.now_ms
    }

    pub fn env(&self, key: &str) -> Option<&str> {
        self.env.get(key).map(String::as_str)
    }

    pub fn env_map(&self) -> &BTreeMap<String, String> {
        &self.env
    }

    pub fn self_key(&self) -> Option<&ObjectKey> {
        self.self_key.as_ref()
    }

    pub fn log(&mut self, level: LogLevel, message: impl Into<String>) {
        self.logs.push(LogEntry {
            level,
            message: message.into(),
        });
    }

    pub fn debug(&mut self, message: impl Into<String>) {
        self.log(LogLevel::Debug, message);
    }

    pub fn info(&mut self, message: impl Into<String>) {
        self.log(LogLevel::Info, message);
    }

    pub fn warn(&mut self, message: impl Into<String>) {
        self.log(LogLevel::Warn, message);
    }

    pub fn error(&mut self, message: impl Into<String>) {
        self.log(LogLevel::Error, message);
    }

    pub fn into_logs(self) -> Vec<LogEntry> {
        self.logs
    }
}

fn splitmix64_mix(mut z: u64) -> u64 {
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// Inbound HTTP request delivered to a Worker or Durable Object.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HttpRequest {
    pub id: u64,
    pub method: String,
    pub path: String,
    #[serde(default)]
    pub query: BTreeMap<String, String>,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    #[serde(default, with = "bytes_serde")]
    pub body: Vec<u8>,
}

impl HttpRequest {
    pub fn get(id: u64, path: impl Into<String>) -> Self {
        Self {
            id,
            method: "GET".into(),
            path: path.into(),
            query: BTreeMap::new(),
            headers: BTreeMap::new(),
            body: Vec::new(),
        }
    }

    pub fn post(id: u64, path: impl Into<String>, body: impl Into<Vec<u8>>) -> Self {
        Self {
            id,
            method: "POST".into(),
            path: path.into(),
            query: BTreeMap::new(),
            headers: BTreeMap::new(),
            body: body.into(),
        }
    }

    pub fn json_body<T: DeserializeOwned>(&self) -> Result<T, serde_json::Error> {
        serde_json::from_slice(&self.body)
    }
}

/// HTTP response emitted via `Cmd::ReplyHttp` or returned from `Actor::view`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HttpResponse {
    pub status: u16,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    #[serde(default, with = "bytes_serde")]
    pub body: Vec<u8>,
}

impl HttpResponse {
    pub fn status(status: u16) -> Self {
        Self {
            status,
            headers: BTreeMap::new(),
            body: Vec::new(),
        }
    }

    pub fn text(status: u16, body: impl Into<String>) -> Self {
        let mut headers = BTreeMap::new();
        headers.insert("content-type".into(), "text/plain; charset=utf-8".into());
        Self {
            status,
            headers,
            body: body.into().into_bytes(),
        }
    }

    pub fn html(status: u16, body: impl Into<String>) -> Self {
        let mut headers = BTreeMap::new();
        headers.insert("content-type".into(), "text/html; charset=utf-8".into());
        Self {
            status,
            headers,
            body: body.into().into_bytes(),
        }
    }

    pub fn json<T: Serialize>(status: u16, val: &T) -> Self {
        let mut headers = BTreeMap::new();
        headers.insert("content-type".into(), "application/json".into());
        Self {
            status,
            headers,
            body: serde_json::to_vec(val).unwrap_or_default(),
        }
    }
}

/// Typed SQL parameter value for parameterized `Cmd::QueryDb` (`$1`, `$2`, ...).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum SqlParam {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Text(String),
    Bytes(#[serde(with = "bytes_serde")] Vec<u8>),
}

/// Async result delivered back to an actor as `Msg::EffectResult`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum EffectOutput {
    Http {
        status: u16,
        #[serde(default)]
        headers: BTreeMap<String, String>,
        #[serde(default, with = "bytes_serde")]
        body: Vec<u8>,
    },
    HttpErr(String),
    DoReply {
        #[serde(default, with = "bytes_serde")]
        payload: Vec<u8>,
    },
    DoErr(String),
    DbRows {
        columns: Vec<String>,
        rows: Vec<Vec<Option<String>>>,
    },
    DbErr(String),
    CasPutOk {
        digest: String,
    },
    CasBytes {
        #[serde(default, with = "bytes_serde")]
        data: Vec<u8>,
        #[serde(default)]
        content_type: Option<String>,
    },
    CasNotFound,
    CasErr(String),
    LeaseOk {
        name: String,
        holder: String,
        fence_token: u64,
        expires_at_ms: u64,
    },
    LeaseReleased,
    LeaseConflict,
    LeaseErr(String),
}

/// Inbound message delivered to `Actor::update`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Msg {
    Http(HttpRequest),
    /// Elixir-style request/response inter-actor call (respond via `Cmd::ReplyCall`).
    Call {
        #[serde(default)]
        from: Option<ObjectKey>,
        call_id: u64,
        #[serde(default, with = "bytes_serde")]
        payload: Vec<u8>,
    },
    /// Elixir-style durable fire-and-forget inter-actor cast.
    Cast {
        #[serde(default)]
        from: Option<ObjectKey>,
        #[serde(default, with = "bytes_serde")]
        payload: Vec<u8>,
    },
    /// Legacy alias for `Cast` (retained for ABI v0 and `_temporal` compatibility).
    Actor {
        from: ObjectKey,
        #[serde(default, with = "bytes_serde")]
        payload: Vec<u8>,
    },
    Alarm {
        tag: String,
        fired_at_ms: u64,
    },
    EffectResult {
        id: u64,
        result: EffectOutput,
    },
}

/// Pure side-effect description returned by `Actor::update` and executed durably by Alakir.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Cmd {
    ReplyHttp {
        req_id: u64,
        response: HttpResponse,
    },
    /// Respond to an inbound `Msg::Call { call_id, .. }`.
    ReplyCall {
        call_id: u64,
        #[serde(default, with = "bytes_serde")]
        payload: Vec<u8>,
    },
    /// Elixir-style inter-actor request/response call (delivers `EffectOutput::DoReply` or `DoErr`).
    CallDo {
        id: u64,
        target: ObjectKey,
        #[serde(default, with = "bytes_serde")]
        payload: Vec<u8>,
        #[serde(default)]
        timeout_ms: Option<u64>,
    },
    /// Elixir-style durable fire-and-forget inter-actor cast (delivers `Msg::Cast`).
    CastDo {
        target: ObjectKey,
        #[serde(default, with = "bytes_serde")]
        payload: Vec<u8>,
    },
    /// Legacy fire-and-forget inter-actor send (delivers `Msg::Actor`).
    SendDo {
        target: ObjectKey,
        #[serde(default, with = "bytes_serde")]
        payload: Vec<u8>,
    },
    HttpFetch {
        id: u64,
        method: String,
        url: String,
        #[serde(default)]
        headers: BTreeMap<String, String>,
        #[serde(default, with = "bytes_serde")]
        body: Vec<u8>,
        #[serde(default)]
        timeout_ms: Option<u64>,
        #[serde(default)]
        detached: bool,
    },
    QueryDb {
        id: u64,
        db: String,
        #[serde(default)]
        branch: Option<String>,
        sql: String,
        #[serde(default)]
        params: Vec<SqlParam>,
    },
    /// Store opaque bytes in the cluster Content-Addressable Store (`EffectOutput::CasPutOk`).
    CasPut {
        id: u64,
        #[serde(default, with = "bytes_serde")]
        data: Vec<u8>,
    },
    /// Fetch immutable bytes by canonical `sha256:<hex>` digest (`EffectOutput::CasBytes` / `CasNotFound`).
    CasGet {
        id: u64,
        digest: String,
    },
    /// Read a static asset declared in this Worker's `assets_digest` manifest (`EffectOutput::CasBytes` / `CasNotFound`).
    ReadAsset {
        id: u64,
        path: String,
    },
    /// Acquire a cluster distributed lease with strictly monotonic fencing token (`EffectOutput::LeaseOk` / `LeaseConflict`).
    AcquireLease {
        id: u64,
        name: String,
        holder: String,
        ttl_ms: u64,
    },
    /// Renew an active lease held by `(holder, fence_token)` (`EffectOutput::LeaseOk` / `LeaseConflict`).
    RenewLease {
        id: u64,
        name: String,
        holder: String,
        fence_token: u64,
        ttl_ms: u64,
    },
    /// Voluntarily release a lease held by `(holder, fence_token)` (`EffectOutput::LeaseReleased` / `LeaseConflict`).
    ReleaseLease {
        id: u64,
        name: String,
        holder: String,
        fence_token: u64,
    },
    SetAlarm {
        fire_at_ms: u64,
        tag: String,
    },
    CancelAlarm {
        tag: String,
    },
    /// Mark this ephemeral DO/Workflow terminal: deliver replies/outbox, then tombstone & GC timeline.
    DestroySelf,
}

impl Cmd {
    pub fn reply_http(req_id: u64, response: HttpResponse) -> Self {
        Self::ReplyHttp { req_id, response }
    }

    pub fn reply_call(call_id: u64, payload: impl Into<Vec<u8>>) -> Self {
        Self::ReplyCall {
            call_id,
            payload: payload.into(),
        }
    }

    pub fn call_do(
        id: u64,
        target: ObjectKey,
        payload: impl Into<Vec<u8>>,
        timeout_ms: Option<u64>,
    ) -> Self {
        Self::CallDo {
            id,
            target,
            payload: payload.into(),
            timeout_ms,
        }
    }

    pub fn cast_do(target: ObjectKey, payload: impl Into<Vec<u8>>) -> Self {
        Self::CastDo {
            target,
            payload: payload.into(),
        }
    }

    pub fn send_do(target: ObjectKey, payload: impl Into<Vec<u8>>) -> Self {
        Self::SendDo {
            target,
            payload: payload.into(),
        }
    }

    pub fn http_get(id: u64, url: impl Into<String>) -> Self {
        Self::HttpFetch {
            id,
            method: "GET".into(),
            url: url.into(),
            headers: BTreeMap::new(),
            body: Vec::new(),
            timeout_ms: None,
            detached: false,
        }
    }

    pub fn http_post(id: u64, url: impl Into<String>, body: impl Into<Vec<u8>>) -> Self {
        Self::HttpFetch {
            id,
            method: "POST".into(),
            url: url.into(),
            headers: BTreeMap::new(),
            body: body.into(),
            timeout_ms: None,
            detached: false,
        }
    }

    pub fn query_db(id: u64, db: impl Into<String>, sql: impl Into<String>) -> Self {
        Self::QueryDb {
            id,
            db: db.into(),
            branch: None,
            sql: sql.into(),
            params: Vec::new(),
        }
    }

    pub fn query_db_params(
        id: u64,
        db: impl Into<String>,
        branch: Option<String>,
        sql: impl Into<String>,
        params: Vec<SqlParam>,
    ) -> Self {
        Self::QueryDb {
            id,
            db: db.into(),
            branch,
            sql: sql.into(),
            params,
        }
    }

    pub fn cas_put(id: u64, data: impl Into<Vec<u8>>) -> Self {
        Self::CasPut {
            id,
            data: data.into(),
        }
    }

    pub fn cas_get(id: u64, digest: impl Into<String>) -> Self {
        Self::CasGet {
            id,
            digest: digest.into(),
        }
    }

    pub fn read_asset(id: u64, path: impl Into<String>) -> Self {
        Self::ReadAsset {
            id,
            path: path.into(),
        }
    }

    pub fn acquire_lease(
        id: u64,
        name: impl Into<String>,
        holder: impl Into<String>,
        ttl_ms: u64,
    ) -> Self {
        Self::AcquireLease {
            id,
            name: name.into(),
            holder: holder.into(),
            ttl_ms,
        }
    }

    pub fn renew_lease(
        id: u64,
        name: impl Into<String>,
        holder: impl Into<String>,
        fence_token: u64,
        ttl_ms: u64,
    ) -> Self {
        Self::RenewLease {
            id,
            name: name.into(),
            holder: holder.into(),
            fence_token,
            ttl_ms,
        }
    }

    pub fn release_lease(
        id: u64,
        name: impl Into<String>,
        holder: impl Into<String>,
        fence_token: u64,
    ) -> Self {
        Self::ReleaseLease {
            id,
            name: name.into(),
            holder: holder.into(),
            fence_token,
        }
    }

    pub fn set_alarm(fire_at_ms: u64, tag: impl Into<String>) -> Self {
        Self::SetAlarm {
            fire_at_ms,
            tag: tag.into(),
        }
    }

    pub fn cancel_alarm(tag: impl Into<String>) -> Self {
        Self::CancelAlarm { tag: tag.into() }
    }

    pub fn destroy_self() -> Self {
        Self::DestroySelf
    }
}

/// Wire envelope passed across the Wasm `alakir_step` boundary.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StepInput {
    #[serde(default)]
    pub class: String,
    #[serde(default, with = "bytes_serde")]
    pub state: Vec<u8>,
    pub msg: Msg,
    #[serde(default)]
    pub ctx: StepContext,
}

/// Wire envelope returned across the Wasm `alakir_step` boundary.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StepOutput {
    #[serde(default, with = "bytes_serde")]
    pub state: Vec<u8>,
    #[serde(default)]
    pub cmds: Vec<Cmd>,
    #[serde(default)]
    pub logs: Vec<LogEntry>,
}

/// Wire envelope passed across the Wasm `alakir_view` boundary.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ViewInput {
    #[serde(default)]
    pub class: String,
    #[serde(default, with = "bytes_serde")]
    pub state: Vec<u8>,
    pub req: HttpRequest,
    #[serde(default)]
    pub ctx: ViewContext,
}

/// Wire envelope returned across the Wasm `alakir_view` boundary.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ViewOutput {
    pub response: Option<HttpResponse>,
    #[serde(default)]
    pub logs: Vec<LogEntry>,
}

/// Pure Elm-like Durable Object / Worker trait.
pub trait Actor {
    type State: Default + Serialize + DeserializeOwned;

    fn update(state: Self::State, msg: Msg, ctx: &mut Ctx) -> (Self::State, Vec<Cmd>);

    fn view(_state: &Self::State, _req: HttpRequest, _ctx: &mut ViewCtx) -> Option<HttpResponse> {
        None
    }
}

/// Encode a value to CBOR (ABI v1 wire format).
pub fn encode_cbor<T: Serialize>(val: &T) -> Result<Vec<u8>, String> {
    let mut buf = Vec::new();
    ciborium::into_writer(val, &mut buf).map_err(|e| e.to_string())?;
    Ok(buf)
}

/// Decode a value from CBOR (ABI v1 wire format).
pub fn decode_cbor<T: DeserializeOwned>(raw: &[u8]) -> Result<T, String> {
    ciborium::from_reader(raw).map_err(|e| e.to_string())
}

fn decode_actor_state<S: Default + DeserializeOwned>(raw: &[u8]) -> S {
    if raw.is_empty() {
        return S::default();
    }
    if let Ok(s) = ciborium::from_reader::<S, _>(raw) {
        return s;
    }
    serde_json::from_slice(raw).expect("valid Actor::State (CBOR or JSON)")
}

/// Execute one pure actor step over CBOR-encoded `StepInput` bytes (ABI v1).
pub fn dispatch_step<A: Actor>(raw: &[u8]) -> Vec<u8> {
    let input: StepInput = decode_cbor(raw).expect("valid CBOR StepInput");
    dispatch_step_parsed::<A>(input)
}

/// Execute one pure actor step from an already-decoded `StepInput` (avoids double CBOR decode).
pub fn dispatch_step_parsed<A: Actor>(input: StepInput) -> Vec<u8> {
    let state: A::State = decode_actor_state(&input.state);
    let mut ctx = Ctx::from_context(input.ctx);
    let (next_state, cmds) = A::update(state, input.msg, &mut ctx);
    let out = StepOutput {
        state: encode_cbor(&next_state).expect("encode CBOR Actor::State"),
        cmds,
        logs: ctx.into_logs(),
    };
    encode_cbor(&out).expect("encode CBOR StepOutput")
}

/// Execute one pure read-only actor view over CBOR-encoded `ViewInput` bytes (ABI v1).
pub fn dispatch_view<A: Actor>(raw: &[u8]) -> Vec<u8> {
    let input: ViewInput = decode_cbor(raw).expect("valid CBOR ViewInput");
    dispatch_view_parsed::<A>(input)
}

/// Execute one pure read-only actor view from an already-decoded `ViewInput`.
pub fn dispatch_view_parsed<A: Actor>(input: ViewInput) -> Vec<u8> {
    let state: A::State = decode_actor_state(&input.state);
    let mut ctx = ViewCtx::from_context(input.ctx);
    let out = ViewOutput {
        response: A::view(&state, input.req, &mut ctx),
        logs: ctx.into_logs(),
    };
    encode_cbor(&out).expect("encode CBOR ViewOutput")
}

/// Pack `(ptr, len)` into a single `u64` for the core Wasm ABI (`high32 = ptr`, `low32 = len`).
pub fn pack_ptr_len(bytes: Vec<u8>) -> u64 {
    let boxed = bytes.into_boxed_slice();
    let len = boxed.len() as u64;
    let ptr = Box::into_raw(boxed) as *mut u8 as usize as u64;
    (ptr << 32) | (len & 0xFFFF_FFFF)
}

/// Export multiple DO classes (and an optional default stateless Worker) from one Wasm bundle
/// using Alakir's zero-host-import Wasm ABI v1 (CBOR).
#[macro_export]
macro_rules! export_worker {
    (
        default: $default:ty,
        classes: { $( $name:literal => $actor:ty ),* $(,)? }
    ) => {
        #[unsafe(no_mangle)]
        pub extern "C" fn alakir_abi_version() -> u32 {
            $crate::ALAKIR_ABI_VERSION
        }

        #[unsafe(no_mangle)]
        pub extern "C" fn alakir_alloc(len: usize) -> *mut u8 {
            let mut buf = Vec::<u8>::with_capacity(len);
            let ptr = buf.as_mut_ptr();
            core::mem::forget(buf);
            ptr
        }

        #[unsafe(no_mangle)]
        pub unsafe extern "C" fn alakir_dealloc(ptr: *mut u8, len: usize) {
            if !ptr.is_null() && len > 0 {
                unsafe {
                    drop(Vec::from_raw_parts(ptr, len, len));
                }
            }
        }

        #[unsafe(no_mangle)]
        pub unsafe extern "C" fn alakir_step(ptr: *const u8, len: usize) -> u64 {
            let raw = unsafe { core::slice::from_raw_parts(ptr, len) };
            let input: $crate::StepInput =
                $crate::decode_cbor(raw).expect("valid CBOR StepInput");
            let out = match input.class.as_str() {
                $( $name => $crate::dispatch_step_parsed::<$actor>(input), )*
                _ => $crate::dispatch_step_parsed::<$default>(input),
            };
            $crate::pack_ptr_len(out)
        }

        #[unsafe(no_mangle)]
        pub unsafe extern "C" fn alakir_view(ptr: *const u8, len: usize) -> u64 {
            let raw = unsafe { core::slice::from_raw_parts(ptr, len) };
            let input: $crate::ViewInput =
                $crate::decode_cbor(raw).expect("valid CBOR ViewInput");
            let out = match input.class.as_str() {
                $( $name => $crate::dispatch_view_parsed::<$actor>(input), )*
                _ => $crate::dispatch_view_parsed::<$default>(input),
            };
            $crate::pack_ptr_len(out)
        }
    };
}

/// Export an `Actor` implementation using Alakir's zero-host-import Wasm ABI v1 (CBOR).
#[macro_export]
macro_rules! export_actor {
    ($actor:ty) => {
        $crate::export_worker! {
            default: $actor,
            classes: {}
        }
    };
}

/// In-memory pure test harness for unit-testing and property-testing any `Actor` natively.
pub struct TestHarness<A: Actor> {
    pub state: A::State,
    pub now_ms: u64,
    pub rng_seed: Vec<u8>,
    pub env: BTreeMap<String, String>,
    pub self_key: Option<ObjectKey>,
    pub last_logs: Vec<LogEntry>,
}

impl<A: Actor> Default for TestHarness<A> {
    fn default() -> Self {
        Self {
            state: A::State::default(),
            now_ms: 1_700_000_000_000,
            rng_seed: vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16],
            env: BTreeMap::new(),
            self_key: None,
            last_logs: Vec::new(),
        }
    }
}

impl<A: Actor> TestHarness<A> {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn send(&mut self, msg: Msg) -> Vec<Cmd> {
        let prev = std::mem::take(&mut self.state);
        let mut ctx = Ctx::from_context(StepContext {
            now_ms: self.now_ms,
            rng_seed: self.rng_seed.clone(),
            env: self.env.clone(),
            self_key: self.self_key.clone(),
        });
        let (next, cmds) = A::update(prev, msg, &mut ctx);
        self.state = next;
        self.last_logs = ctx.into_logs();
        cmds
    }

    pub fn view(&mut self, req: HttpRequest) -> Option<HttpResponse> {
        let mut ctx = ViewCtx::from_context(ViewContext {
            now_ms: self.now_ms,
            env: self.env.clone(),
            self_key: self.self_key.clone(),
        });
        let resp = A::view(&self.state, req, &mut ctx);
        self.last_logs = ctx.into_logs();
        resp
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Default, Serialize, Deserialize, PartialEq, Eq, Debug)]
    struct Counter {
        count: u64,
        last_ms: u64,
        last_uuid: String,
    }

    struct CounterActor;

    impl Actor for CounterActor {
        type State = Counter;

        fn update(mut state: Self::State, msg: Msg, ctx: &mut Ctx) -> (Self::State, Vec<Cmd>) {
            match msg {
                Msg::Http(req) => {
                    state.count += 1;
                    state.last_ms = ctx.now_ms();
                    state.last_uuid = ctx.uuid_v4();
                    ctx.info(format!("inc to {}", state.count));
                    let resp = HttpResponse::json(200, &state);
                    (state, vec![Cmd::reply_http(req.id, resp)])
                }
                Msg::Alarm { .. } => (Counter::default(), vec![]),
                _ => (state, vec![]),
            }
        }

        fn view(
            state: &Self::State,
            _req: HttpRequest,
            _ctx: &mut ViewCtx,
        ) -> Option<HttpResponse> {
            Some(HttpResponse::json(200, state))
        }
    }

    #[test]
    fn pure_actor_roundtrip_cbor_abi_v1_and_determinism() {
        let mut h = TestHarness::<CounterActor>::new();
        h.now_ms = 123_456;
        let cmds = h.send(Msg::Http(HttpRequest::post(1, "/inc", b"")));
        assert_eq!(h.state.count, 1);
        assert_eq!(h.state.last_ms, 123_456);
        assert_eq!(h.state.last_uuid.len(), 36);
        assert_eq!(cmds.len(), 1);
        assert_eq!(h.last_logs.len(), 1);
        assert_eq!(h.last_logs[0].level, LogLevel::Info);

        let view_resp = h.view(HttpRequest::get(2, "/")).unwrap();
        assert_eq!(view_resp.status, 200);

        // Verify ABI v1 CBOR dispatch produces bit-identical deterministic output.
        let step_in = encode_cbor(&StepInput {
            class: String::new(),
            state: Vec::new(),
            msg: Msg::Http(HttpRequest::post(1, "/inc", b"")),
            ctx: StepContext {
                now_ms: 123_456,
                rng_seed: vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16],
                env: BTreeMap::new(),
                self_key: None,
            },
        })
        .unwrap();
        let raw_out_a = dispatch_step::<CounterActor>(&step_in);
        let raw_out_b = dispatch_step::<CounterActor>(&step_in);
        assert_eq!(raw_out_a, raw_out_b, "pure step must be bit-identical");

        let step_out: StepOutput = decode_cbor(&raw_out_a).unwrap();
        assert_eq!(step_out.logs.len(), 1);

        let view_in = encode_cbor(&ViewInput {
            class: String::new(),
            state: step_out.state,
            req: HttpRequest::get(2, "/"),
            ctx: ViewContext {
                now_ms: 123_456,
                env: BTreeMap::new(),
                self_key: None,
            },
        })
        .unwrap();
        let view_out: ViewOutput = decode_cbor(&dispatch_view::<CounterActor>(&view_in)).unwrap();
        let decoded: Counter = serde_json::from_slice(&view_out.response.unwrap().body).unwrap();
        assert_eq!(decoded, h.state);
    }

    #[test]
    fn pbt_ctx_deterministic_prng_and_rfc4122_uuid_v4() {
        let mut state: u64 = 0x5EED_11C0;
        let mut next = || {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            state
        };
        for _ in 0..100 {
            let now_ms = next();
            let seed = [next().to_le_bytes(), next().to_le_bytes()].concat();
            let sc = StepContext {
                now_ms,
                rng_seed: seed,
                env: BTreeMap::new(),
                self_key: None,
            };
            let mut c1 = Ctx::from_context(sc.clone());
            let mut c2 = Ctx::from_context(sc);
            let u1a = c1.uuid_v4();
            let u1b = c1.uuid_v4();
            let u2a = c2.uuid_v4();
            let u2b = c2.uuid_v4();
            // Deterministic replay: identical seeds produce identical sequences.
            assert_eq!(u1a, u2a);
            assert_eq!(u1b, u2b);
            // Distinct consecutive UUIDs within one step.
            assert_ne!(u1a, u1b);
            // Valid RFC 4122 v4 format (`xxxxxxxx-xxxx-4xxx-[89ab]xxx-xxxxxxxxxxxx`).
            for u in [&u1a, &u1b] {
                assert_eq!(u.len(), 36);
                assert_eq!(u.as_bytes()[14], b'4');
                assert!(matches!(u.as_bytes()[19], b'8' | b'9' | b'a' | b'b'));
            }
        }
    }
}
