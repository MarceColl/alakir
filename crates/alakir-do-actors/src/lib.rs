//! Reference Elm-Wasm Durable Objects built with `alakir-sdk` (Wasm ABI v1 / CBOR):
//! - `EdgeWorker`: stateless HTTP handler (`State = ()`) demonstrating `Ctx` (`now_ms`, `uuid_v4`, `env`, `logs`)
//! - `BankAccount`: cross-shard `SendDo`/`CastDo` transfers with dedup `tx_id`s, Elixir `CallDo`/`ReplyCall`
//!   balance queries, and conservation of money
//! - `Workflow`: linearizable `Inc(seq)` ledger, durable `Cmd::HttpFetch` (`timeout_ms` + `detached`),
//!   Elixir `Cmd::CallDo`/`Cmd::CastDo`, `Cmd::DestroySelf`, durable alarms, `Ctx`, pure `view()`,
//!   and adversarial `Runaway` fuel-exhaustion test action.

use std::collections::{BTreeMap, BTreeSet};

use alakir_sdk::{
    Actor, Cmd, Ctx, EffectOutput, HttpRequest, HttpResponse, Msg, ObjectKey, SqlParam, ViewCtx,
    export_worker,
};
use serde::{Deserialize, Serialize};

/// Ephemeral in-memory state used only during multi-turn Request Worker execution (0 Raft writes).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct EdgeState {
    pub req_id: u64,
    pub expected: usize,
    pub balance: Option<String>,
    pub db_rows: Option<Vec<Vec<Option<String>>>>,
    pub asset: Option<String>,
    pub asset_ct: Option<String>,
    pub cas_digest: Option<String>,
}

/// Stateless / multi-turn Request Worker (0 Raft writes).
pub struct EdgeWorker;

impl Actor for EdgeWorker {
    type State = EdgeState;

    fn update(mut state: Self::State, msg: Msg, ctx: &mut Ctx) -> (Self::State, Vec<Cmd>) {
        match msg {
            Msg::Http(req) => {
                ctx.info(format!("edge {} {}", req.method, req.path));
                if req.path == "/orchestrate" {
                    state.req_id = req.id;
                    state.expected = 4;
                    let worker_name = req
                        .query
                        .get("worker")
                        .cloned()
                        .unwrap_or_else(|| "demo".into());
                    let db_name = req
                        .query
                        .get("db")
                        .cloned()
                        .unwrap_or_else(|| "dict".into());
                    let term = req.query.get("q").cloned().unwrap_or_else(|| "neko".into());
                    let cmds = vec![
                        Cmd::call_do(
                            1,
                            ObjectKey::new(worker_name, "BankAccount", "acct-2"),
                            br#"{"op":"balance"}"#.to_vec(),
                            Some(3_000),
                        ),
                        Cmd::query_db_params(
                            2,
                            db_name,
                            None,
                            "SELECT word, gloss FROM entries WHERE reading = $1",
                            vec![SqlParam::Text(term)],
                        ),
                        Cmd::read_asset(3, "/index.html"),
                        Cmd::cas_put(4, b"edge-cas-payload".to_vec()),
                    ];
                    return (state, cmds);
                }
                let body = serde_json::json!({
                    "worker": "alakir-do-actors",
                    "method": req.method,
                    "path": req.path,
                    "now_ms": ctx.now_ms(),
                    "uuid": ctx.uuid_v4(),
                    "secret": ctx.env("APP_SECRET"),
                });
                (
                    state,
                    vec![Cmd::reply_http(req.id, HttpResponse::json(200, &body))],
                )
            }
            Msg::EffectResult { id, result } => {
                match (id, result) {
                    (1, EffectOutput::DoReply { payload }) => {
                        state.balance = Some(String::from_utf8_lossy(&payload).into_owned());
                    }
                    (1, EffectOutput::DoErr(e)) => {
                        state.balance = Some(format!("err:{e}"));
                    }
                    (2, EffectOutput::DbRows { rows, .. }) => {
                        state.db_rows = Some(rows);
                    }
                    (2, EffectOutput::DbErr(e)) => {
                        state.db_rows = Some(vec![vec![Some(format!("err:{e}"))]]);
                    }
                    (3, EffectOutput::CasBytes { data, content_type }) => {
                        state.asset = Some(String::from_utf8_lossy(&data).into_owned());
                        state.asset_ct = content_type;
                    }
                    (3, EffectOutput::CasNotFound) => {
                        state.asset = Some("not-found".into());
                    }
                    (4, EffectOutput::CasPutOk { digest }) => {
                        state.cas_digest = Some(digest);
                    }
                    _ => {}
                }
                let got = usize::from(state.balance.is_some())
                    + usize::from(state.db_rows.is_some())
                    + usize::from(state.asset.is_some())
                    + usize::from(state.cas_digest.is_some());
                if got >= state.expected && state.expected > 0 {
                    let resp = HttpResponse::json(200, &state);
                    let req_id = state.req_id;
                    return (state, vec![Cmd::reply_http(req_id, resp)]);
                }
                (state, Vec::new())
            }
            _ => (state, Vec::new()),
        }
    }
}

/// BankAccount DO proving cross-shard `SendDo`/`CastDo` transfers, `CallDo` queries, dedup,
/// and conservation of money.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BankState {
    pub initialized: bool,
    pub balance: i64,
    pub applied_txs: BTreeSet<String>,
    pub sent_txs: BTreeSet<String>,
}

impl Default for BankState {
    fn default() -> Self {
        Self {
            initialized: false,
            balance: 1000,
            applied_txs: BTreeSet::new(),
            sent_txs: BTreeSet::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TransferReq {
    worker: String,
    to_id: String,
    amount: i64,
    tx_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CreditMsg {
    amount: i64,
    tx_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BankCallReq {
    op: String,
    #[serde(default)]
    amount: i64,
}

pub struct BankAccountActor;

impl Actor for BankAccountActor {
    type State = BankState;

    fn update(mut state: Self::State, msg: Msg, ctx: &mut Ctx) -> (Self::State, Vec<Cmd>) {
        state.initialized = true;
        match msg {
            Msg::Http(req) => {
                if req.path.ends_with("/transfer") {
                    let Ok(tr) = req.json_body::<TransferReq>() else {
                        return (
                            state,
                            vec![Cmd::reply_http(
                                req.id,
                                HttpResponse::text(400, "invalid transfer body"),
                            )],
                        );
                    };
                    if tr.amount <= 0 {
                        return (
                            state,
                            vec![Cmd::reply_http(
                                req.id,
                                HttpResponse::text(400, "amount must be positive"),
                            )],
                        );
                    }
                    if state.sent_txs.contains(&tr.tx_id) {
                        let resp = HttpResponse::json(200, &state);
                        return (state, vec![Cmd::reply_http(req.id, resp)]);
                    }
                    if state.balance < tr.amount {
                        return (
                            state,
                            vec![Cmd::reply_http(
                                req.id,
                                HttpResponse::text(409, "insufficient funds"),
                            )],
                        );
                    }
                    state.balance -= tr.amount;
                    state.sent_txs.insert(tr.tx_id.clone());
                    ctx.info(format!(
                        "transfer {} -> {} ({})",
                        tr.amount, tr.to_id, tr.tx_id
                    ));
                    let payload = serde_json::to_vec(&CreditMsg {
                        amount: tr.amount,
                        tx_id: tr.tx_id,
                    })
                    .unwrap_or_default();
                    let target = ObjectKey::new(tr.worker, "BankAccount", tr.to_id);
                    let resp = HttpResponse::json(200, &state);
                    return (
                        state,
                        vec![Cmd::send_do(target, payload), Cmd::reply_http(req.id, resp)],
                    );
                }
                let resp = HttpResponse::json(200, &state);
                (state, vec![Cmd::reply_http(req.id, resp)])
            }
            Msg::Actor { payload, .. } | Msg::Cast { payload, .. } => {
                if let Ok(credit) = serde_json::from_slice::<CreditMsg>(&payload)
                    && state.applied_txs.insert(credit.tx_id)
                {
                    state.balance += credit.amount;
                }
                (state, Vec::new())
            }
            Msg::Call {
                call_id, payload, ..
            } => {
                let reply = match serde_json::from_slice::<BankCallReq>(&payload) {
                    Ok(call) if call.op == "balance" => {
                        serde_json::to_vec(&serde_json::json!({ "balance": state.balance }))
                            .unwrap_or_default()
                    }
                    Ok(call) if call.op == "credit" && call.amount > 0 => {
                        state.balance += call.amount;
                        serde_json::to_vec(&serde_json::json!({ "balance": state.balance }))
                            .unwrap_or_default()
                    }
                    _ => b"{\"error\":\"unknown op\"}".to_vec(),
                };
                (state, vec![Cmd::reply_call(call_id, reply)])
            }
            _ => (state, Vec::new()),
        }
    }

    fn view(state: &Self::State, _req: HttpRequest, _ctx: &mut ViewCtx) -> Option<HttpResponse> {
        Some(HttpResponse::json(200, state))
    }
}

/// Workflow DO proving RPO=0 ledger, `Ctx`, durable `HttpFetch` (`timeout_ms`/`detached`),
/// Elixir `CallDo`/`CastDo`, `DestroySelf`, alarms, `view`, and fuel isolation.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WorkflowState {
    pub count: u64,
    pub seqs: Vec<u64>,
    pub status: String,
    pub fetch_result: Option<String>,
    pub pending_reply_req: Option<u64>,
    pub alarms_fired: Vec<String>,
    pub reschedule_next_ms: Option<u64>,
    pub last_now_ms: u64,
    pub last_uuid: Option<String>,
    pub last_secret: Option<String>,
    pub casts_received: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct IncReq {
    seq: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct FetchReq {
    url: String,
    #[serde(default)]
    defer_reply: bool,
    #[serde(default)]
    timeout_ms: Option<u64>,
    #[serde(default)]
    detached: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct AlarmReq {
    fire_at_ms: u64,
    tag: String,
    #[serde(default)]
    reschedule_next_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CallReq {
    target: ObjectKey,
    payload: String,
    #[serde(default)]
    timeout_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CastReq {
    target: ObjectKey,
    payload: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct DestroyReq {
    #[serde(default)]
    notify_target: Option<ObjectKey>,
    #[serde(default)]
    notify_payload: Option<String>,
}

pub struct WorkflowActor;

impl Actor for WorkflowActor {
    type State = WorkflowState;

    fn update(mut state: Self::State, msg: Msg, ctx: &mut Ctx) -> (Self::State, Vec<Cmd>) {
        match msg {
            Msg::Http(req) => {
                if req.path.ends_with("/inc") {
                    let seq = req
                        .json_body::<IncReq>()
                        .map(|r| r.seq)
                        .unwrap_or(state.count + 1);
                    state.count += 1;
                    state.seqs.push(seq);
                    if state.status.is_empty() {
                        state.status = "active".into();
                    }
                    let resp = HttpResponse::json(200, &state);
                    return (state, vec![Cmd::reply_http(req.id, resp)]);
                }
                if req.path.ends_with("/ctx") {
                    state.last_now_ms = ctx.now_ms();
                    state.last_uuid = Some(ctx.uuid_v4());
                    state.last_secret = ctx.env("APP_SECRET").map(str::to_string);
                    ctx.info(format!(
                        "ctx check at {} uuid={}",
                        state.last_now_ms,
                        state.last_uuid.as_deref().unwrap_or("")
                    ));
                    let resp = HttpResponse::json(200, &state);
                    return (state, vec![Cmd::reply_http(req.id, resp)]);
                }
                if req.path.ends_with("/fetch") {
                    let Ok(fr) = req.json_body::<FetchReq>() else {
                        return (
                            state,
                            vec![Cmd::reply_http(
                                req.id,
                                HttpResponse::text(400, "bad fetch req"),
                            )],
                        );
                    };
                    state.status = if fr.detached {
                        "detached".into()
                    } else {
                        "fetching".into()
                    };
                    let mut cmds = vec![Cmd::HttpFetch {
                        id: req.id,
                        method: "GET".into(),
                        url: fr.url,
                        headers: BTreeMap::new(),
                        body: Vec::new(),
                        timeout_ms: fr.timeout_ms,
                        detached: fr.detached,
                    }];
                    if fr.defer_reply && !fr.detached {
                        state.pending_reply_req = Some(req.id);
                    } else {
                        let resp = HttpResponse::json(202, &state);
                        cmds.push(Cmd::reply_http(req.id, resp));
                    }
                    return (state, cmds);
                }
                if req.path.ends_with("/call") {
                    let Ok(cr) = req.json_body::<CallReq>() else {
                        return (
                            state,
                            vec![Cmd::reply_http(
                                req.id,
                                HttpResponse::text(400, "bad call req"),
                            )],
                        );
                    };
                    state.status = "calling".into();
                    state.pending_reply_req = Some(req.id);
                    return (
                        state,
                        vec![Cmd::call_do(
                            req.id,
                            cr.target,
                            cr.payload.into_bytes(),
                            cr.timeout_ms,
                        )],
                    );
                }
                if req.path.ends_with("/cast") {
                    let Ok(cr) = req.json_body::<CastReq>() else {
                        return (
                            state,
                            vec![Cmd::reply_http(
                                req.id,
                                HttpResponse::text(400, "bad cast req"),
                            )],
                        );
                    };
                    let resp = HttpResponse::json(200, &state);
                    return (
                        state,
                        vec![
                            Cmd::cast_do(cr.target, cr.payload.into_bytes()),
                            Cmd::reply_http(req.id, resp),
                        ],
                    );
                }
                if req.path.ends_with("/destroy") {
                    let dr = req.json_body::<DestroyReq>().ok();
                    state.status = "destroyed".into();
                    ctx.info("destroying self");
                    let mut cmds = Vec::new();
                    if let Some(d) = dr
                        && let Some(target) = d.notify_target
                    {
                        cmds.push(Cmd::cast_do(
                            target,
                            d.notify_payload.unwrap_or_default().into_bytes(),
                        ));
                    }
                    cmds.push(Cmd::reply_http(req.id, HttpResponse::json(200, &state)));
                    cmds.push(Cmd::destroy_self());
                    return (state, cmds);
                }
                if req.path.ends_with("/alarm") {
                    let Ok(ar) = req.json_body::<AlarmReq>() else {
                        return (
                            state,
                            vec![Cmd::reply_http(
                                req.id,
                                HttpResponse::text(400, "bad alarm req"),
                            )],
                        );
                    };
                    state.reschedule_next_ms = ar.reschedule_next_ms;
                    let resp = HttpResponse::json(200, &state);
                    return (
                        state,
                        vec![
                            Cmd::set_alarm(ar.fire_at_ms, ar.tag),
                            Cmd::reply_http(req.id, resp),
                        ],
                    );
                }
                if req.path.ends_with("/lease") {
                    let lease_name = req
                        .query
                        .get("name")
                        .cloned()
                        .unwrap_or_else(|| "wf/lock".into());
                    let holder = req
                        .query
                        .get("holder")
                        .cloned()
                        .unwrap_or_else(|| "wf-actor".into());
                    let ttl_ms = req
                        .query
                        .get("ttl_ms")
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(5_000);
                    state.status = "leasing".into();
                    state.pending_reply_req = Some(req.id);
                    return (
                        state,
                        vec![Cmd::acquire_lease(10, lease_name, holder, ttl_ms)],
                    );
                }
                if req.path.ends_with("/runaway") {
                    // Intentional infinite loop to verify Wasmtime fuel exhaustion containment!
                    let mut x: u64 = 1;
                    loop {
                        x = x.wrapping_mul(3).wrapping_add(1);
                        std::hint::black_box(x);
                    }
                }
                let resp = HttpResponse::json(200, &state);
                (state, vec![Cmd::reply_http(req.id, resp)])
            }
            Msg::Cast { payload, .. } => {
                state
                    .casts_received
                    .push(String::from_utf8_lossy(&payload).into_owned());
                (state, Vec::new())
            }
            Msg::Call {
                call_id, payload, ..
            } => {
                let echo = format!("echo:{}", String::from_utf8_lossy(&payload));
                (state, vec![Cmd::reply_call(call_id, echo.into_bytes())])
            }
            Msg::EffectResult { result, .. } => {
                state.status = "done".into();
                state.fetch_result = Some(match result {
                    EffectOutput::Http { status, body, .. } => {
                        format!("{status}:{}", String::from_utf8_lossy(&body))
                    }
                    EffectOutput::HttpErr(e) => format!("err:{e}"),
                    EffectOutput::DoReply { payload } => {
                        format!("reply:{}", String::from_utf8_lossy(&payload))
                    }
                    EffectOutput::DoErr(e) => format!("doerr:{e}"),
                    EffectOutput::DbRows { rows, .. } => format!("rows:{}", rows.len()),
                    EffectOutput::DbErr(e) => format!("dberr:{e}"),
                    EffectOutput::CasPutOk { digest } => format!("cas:{digest}"),
                    EffectOutput::CasBytes { data, .. } => {
                        format!("bytes:{}", String::from_utf8_lossy(&data))
                    }
                    EffectOutput::CasNotFound => "cas:not-found".into(),
                    EffectOutput::CasErr(e) => format!("caserr:{e}"),
                    EffectOutput::LeaseOk {
                        name, fence_token, ..
                    } => format!("lease:{name}#{fence_token}"),
                    EffectOutput::LeaseReleased => "lease:released".into(),
                    EffectOutput::LeaseConflict => "lease:conflict".into(),
                    EffectOutput::LeaseErr(e) => format!("leaseerr:{e}"),
                });
                let mut cmds = Vec::new();
                if let Some(req_id) = state.pending_reply_req.take() {
                    cmds.push(Cmd::reply_http(req_id, HttpResponse::json(200, &state)));
                }
                (state, cmds)
            }
            Msg::Alarm { tag, .. } => {
                state.alarms_fired.push(tag.clone());
                let mut cmds = Vec::new();
                if let Some(next_ms) = state.reschedule_next_ms.take() {
                    cmds.push(Cmd::set_alarm(next_ms, format!("{tag}-next")));
                }
                (state, cmds)
            }
            _ => (state, Vec::new()),
        }
    }

    fn view(state: &Self::State, _req: HttpRequest, _ctx: &mut ViewCtx) -> Option<HttpResponse> {
        Some(HttpResponse::json(200, state))
    }
}

export_worker! {
    default: EdgeWorker,
    classes: {
        "BankAccount" => BankAccountActor,
        "Workflow" => WorkflowActor,
    }
}
