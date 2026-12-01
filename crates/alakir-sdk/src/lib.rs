//! Pure Elm-like actor SDK for Alakir Workers & Durable Objects.
//!
//! Actors are pure state transitions:
//! - `update(state, msg) -> (state', Vec<Cmd>)`
//! - `view(&state, req) -> Option<HttpResponse>`
//!
//! Because `update` performs zero ambient I/O, Alakir can atomically commit `state'`
//! and outbound `Cmd`s to Mini-Neon Raft storage and freely evict, hibernate, or
//! migrate an actor between any two messages.

use std::collections::BTreeMap;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

/// Globally unique address of a Durable Object instance.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ObjectKey {
    pub worker: String,
    pub class: String,
    pub id: String,
}

impl ObjectKey {
    pub fn new(
        worker: impl Into<String>,
        class: impl Into<String>,
        id: impl Into<String>,
    ) -> Self {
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
    #[serde(default)]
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
    #[serde(default)]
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

/// Async result delivered back to an actor as `Msg::EffectResult`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum EffectOutput {
    Http {
        status: u16,
        #[serde(default)]
        headers: BTreeMap<String, String>,
        #[serde(default)]
        body: Vec<u8>,
    },
    HttpErr(String),
    DbRows {
        columns: Vec<String>,
        rows: Vec<Vec<Option<String>>>,
    },
    DbErr(String),
}

/// Inbound message delivered to `Actor::update`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Msg {
    Http(HttpRequest),
    Actor {
        from: ObjectKey,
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
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Cmd {
    ReplyHttp {
        req_id: u64,
        response: HttpResponse,
    },
    SendDo {
        target: ObjectKey,
        payload: Vec<u8>,
    },
    HttpFetch {
        id: u64,
        method: String,
        url: String,
        #[serde(default)]
        headers: BTreeMap<String, String>,
        #[serde(default)]
        body: Vec<u8>,
    },
    QueryDb {
        id: u64,
        db: String,
        sql: String,
    },
    SetAlarm {
        fire_at_ms: u64,
        tag: String,
    },
    CancelAlarm {
        tag: String,
    },
}

impl Cmd {
    pub fn reply_http(req_id: u64, response: HttpResponse) -> Self {
        Self::ReplyHttp { req_id, response }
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
        }
    }

    pub fn http_post(id: u64, url: impl Into<String>, body: impl Into<Vec<u8>>) -> Self {
        Self::HttpFetch {
            id,
            method: "POST".into(),
            url: url.into(),
            headers: BTreeMap::new(),
            body: body.into(),
        }
    }

    pub fn query_db(id: u64, db: impl Into<String>, sql: impl Into<String>) -> Self {
        Self::QueryDb {
            id,
            db: db.into(),
            sql: sql.into(),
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
}

/// Wire envelope passed across the Wasm `alakir_step` boundary.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepInput {
    #[serde(default)]
    pub class: String,
    pub state: Vec<u8>,
    pub msg: Msg,
}

/// Wire envelope returned across the Wasm `alakir_step` boundary.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepOutput {
    pub state: Vec<u8>,
    pub cmds: Vec<Cmd>,
}

/// Wire envelope passed across the Wasm `alakir_view` boundary.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ViewInput {
    #[serde(default)]
    pub class: String,
    pub state: Vec<u8>,
    pub req: HttpRequest,
}

/// Wire envelope returned across the Wasm `alakir_view` boundary.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ViewOutput {
    pub response: Option<HttpResponse>,
}

/// Pure Elm-like Durable Object / Worker trait.
pub trait Actor {
    type State: Default + Serialize + DeserializeOwned;

    fn update(state: Self::State, msg: Msg) -> (Self::State, Vec<Cmd>);

    fn view(_state: &Self::State, _req: HttpRequest) -> Option<HttpResponse> {
        None
    }
}

/// Execute one pure actor step over raw serialized `StepInput` bytes.
pub fn dispatch_step<A: Actor>(raw: &[u8]) -> Vec<u8> {
    let input: StepInput = serde_json::from_slice(raw).expect("valid StepInput");
    let state: A::State = if input.state.is_empty() {
        A::State::default()
    } else {
        serde_json::from_slice(&input.state).expect("valid Actor::State")
    };
    let (next_state, cmds) = A::update(state, input.msg);
    let out = StepOutput {
        state: serde_json::to_vec(&next_state).expect("serialize Actor::State"),
        cmds,
    };
    serde_json::to_vec(&out).expect("serialize StepOutput")
}

/// Execute one pure read-only actor view over raw serialized `ViewInput` bytes.
pub fn dispatch_view<A: Actor>(raw: &[u8]) -> Vec<u8> {
    let input: ViewInput = serde_json::from_slice(raw).expect("valid ViewInput");
    let state: A::State = if input.state.is_empty() {
        A::State::default()
    } else {
        serde_json::from_slice(&input.state).expect("valid Actor::State")
    };
    let out = ViewOutput {
        response: A::view(&state, input.req),
    };
    serde_json::to_vec(&out).expect("serialize ViewOutput")
}

/// Pack `(ptr, len)` into a single `u64` for the core Wasm ABI (`high32 = ptr`, `low32 = len`).
pub fn pack_ptr_len(bytes: Vec<u8>) -> u64 {
    let boxed = bytes.into_boxed_slice();
    let len = boxed.len() as u64;
    let ptr = Box::into_raw(boxed) as *mut u8 as usize as u64;
    (ptr << 32) | (len & 0xFFFF_FFFF)
}

/// Export multiple DO classes (and an optional default stateless Worker) from one Wasm bundle.
#[macro_export]
macro_rules! export_worker {
    (
        default: $default:ty,
        classes: { $( $name:literal => $actor:ty ),* $(,)? }
    ) => {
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
                serde_json::from_slice(raw).expect("valid StepInput");
            let out = match input.class.as_str() {
                $( $name => $crate::dispatch_step::<$actor>(raw), )*
                _ => $crate::dispatch_step::<$default>(raw),
            };
            $crate::pack_ptr_len(out)
        }

        #[unsafe(no_mangle)]
        pub unsafe extern "C" fn alakir_view(ptr: *const u8, len: usize) -> u64 {
            let raw = unsafe { core::slice::from_raw_parts(ptr, len) };
            let input: $crate::ViewInput =
                serde_json::from_slice(raw).expect("valid ViewInput");
            let out = match input.class.as_str() {
                $( $name => $crate::dispatch_view::<$actor>(raw), )*
                _ => $crate::dispatch_view::<$default>(raw),
            };
            $crate::pack_ptr_len(out)
        }
    };
}

/// Export an `Actor` implementation using Alakir's zero-host-import Wasm ABI.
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
}

impl<A: Actor> Default for TestHarness<A> {
    fn default() -> Self {
        Self {
            state: A::State::default(),
        }
    }
}

impl<A: Actor> TestHarness<A> {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn send(&mut self, msg: Msg) -> Vec<Cmd> {
        let prev = std::mem::take(&mut self.state);
        let (next, cmds) = A::update(prev, msg);
        self.state = next;
        cmds
    }

    pub fn view(&self, req: HttpRequest) -> Option<HttpResponse> {
        A::view(&self.state, req)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Default, Serialize, Deserialize, PartialEq, Eq, Debug)]
    struct Counter {
        count: u64,
    }

    struct CounterActor;

    impl Actor for CounterActor {
        type State = Counter;

        fn update(mut state: Self::State, msg: Msg) -> (Self::State, Vec<Cmd>) {
            match msg {
                Msg::Http(req) => {
                    state.count += 1;
                    let resp = HttpResponse::json(200, &state);
                    (state, vec![Cmd::reply_http(req.id, resp)])
                }
                Msg::Alarm { .. } => (Counter::default(), vec![]),
                _ => (state, vec![]),
            }
        }

        fn view(state: &Self::State, _req: HttpRequest) -> Option<HttpResponse> {
            Some(HttpResponse::json(200, state))
        }
    }

    #[test]
    fn pure_actor_roundtrip_and_abi_dispatch() {
        let mut h = TestHarness::<CounterActor>::new();
        let cmds = h.send(Msg::Http(HttpRequest::post(1, "/inc", b"")));
        assert_eq!(h.state.count, 1);
        assert_eq!(cmds.len(), 1);
        let view_resp = h.view(HttpRequest::get(2, "/")).unwrap();
        assert_eq!(view_resp.status, 200);
        assert_eq!(view_resp.body, br#"{"count":1}"#);

        // Verify wire ABI dispatch produces identical state & view.
        let step_in = serde_json::to_vec(&StepInput {
            class: String::new(),
            state: Vec::new(),
            msg: Msg::Http(HttpRequest::post(1, "/inc", b"")),
        })
        .unwrap();
        let step_out: StepOutput =
            serde_json::from_slice(&dispatch_step::<CounterActor>(&step_in)).unwrap();
        assert_eq!(step_out.state, br#"{"count":1}"#);
        let view_in = serde_json::to_vec(&ViewInput {
            class: String::new(),
            state: step_out.state,
            req: HttpRequest::get(2, "/"),
        })
        .unwrap();
        let view_out: ViewOutput =
            serde_json::from_slice(&dispatch_view::<CounterActor>(&view_in)).unwrap();
        assert_eq!(view_out.response.unwrap().body, br#"{"count":1}"#);
    }
}
