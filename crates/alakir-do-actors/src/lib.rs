//! Reference Elm-Wasm Durable Objects built with `alakir-sdk`:
//! - `EdgeWorker`: stateless HTTP handler (`State = ()`)
//! - `BankAccount`: cross-shard `Cmd::SendDo` transfers with dedup `tx_id`s & conservation of money
//! - `Workflow`: linearizable `Inc(seq)` ledger, durable `Cmd::HttpFetch` outbox, durable alarms,
//!   pure `view()`, and adversarial `Runaway` fuel-exhaustion test action.

use std::collections::BTreeSet;

use alakir_sdk::{
    Actor, Cmd, EffectOutput, HttpRequest, HttpResponse, Msg, ObjectKey, export_worker,
};
use serde::{Deserialize, Serialize};

/// Stateless edge worker (`State = ()`, zero Raft writes).
pub struct EdgeWorker;

impl Actor for EdgeWorker {
    type State = ();

    fn update(_state: Self::State, msg: Msg) -> (Self::State, Vec<Cmd>) {
        match msg {
            Msg::Http(req) => {
                let body = serde_json::json!({
                    "worker": "alakir-do-actors",
                    "method": req.method,
                    "path": req.path,
                });
                (
                    (),
                    vec![Cmd::reply_http(req.id, HttpResponse::json(200, &body))],
                )
            }
            _ => ((), Vec::new()),
        }
    }
}

/// BankAccount DO proving cross-shard `SendDo` transfers, dedup, and conservation of money.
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

pub struct BankAccountActor;

impl Actor for BankAccountActor {
    type State = BankState;

    fn update(mut state: Self::State, msg: Msg) -> (Self::State, Vec<Cmd>) {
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
            Msg::Actor { payload, .. } => {
                if let Ok(credit) = serde_json::from_slice::<CreditMsg>(&payload)
                    && state.applied_txs.insert(credit.tx_id)
                {
                    state.balance += credit.amount;
                }
                (state, Vec::new())
            }
            _ => (state, Vec::new()),
        }
    }

    fn view(state: &Self::State, _req: HttpRequest) -> Option<HttpResponse> {
        Some(HttpResponse::json(200, state))
    }
}

/// Workflow DO proving RPO=0 ledger, durable `HttpFetch` outbox, alarms, `view`, and fuel isolation.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WorkflowState {
    pub count: u64,
    pub seqs: Vec<u64>,
    pub status: String,
    pub fetch_result: Option<String>,
    pub pending_reply_req: Option<u64>,
    pub alarms_fired: Vec<String>,
    pub reschedule_next_ms: Option<u64>,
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
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct AlarmReq {
    fire_at_ms: u64,
    tag: String,
    #[serde(default)]
    reschedule_next_ms: Option<u64>,
}

pub struct WorkflowActor;

impl Actor for WorkflowActor {
    type State = WorkflowState;

    fn update(mut state: Self::State, msg: Msg) -> (Self::State, Vec<Cmd>) {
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
                    state.status = "fetching".into();
                    let mut cmds = vec![Cmd::http_get(req.id, fr.url)];
                    if fr.defer_reply {
                        state.pending_reply_req = Some(req.id);
                    } else {
                        let resp = HttpResponse::json(202, &state);
                        cmds.push(Cmd::reply_http(req.id, resp));
                    }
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
            Msg::EffectResult { result, .. } => {
                state.status = "done".into();
                state.fetch_result = Some(match result {
                    EffectOutput::Http { status, body, .. } => {
                        format!("{status}:{}", String::from_utf8_lossy(&body))
                    }
                    EffectOutput::HttpErr(e) => format!("err:{e}"),
                    EffectOutput::DbRows { rows, .. } => format!("rows:{}", rows.len()),
                    EffectOutput::DbErr(e) => format!("dberr:{e}"),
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

    fn view(state: &Self::State, _req: HttpRequest) -> Option<HttpResponse> {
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
