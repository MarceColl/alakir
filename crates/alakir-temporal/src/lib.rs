//! Pure sans-IO Temporal SDK compatibility core backed by Alakir Durable Objects.
//!
//! Dispatches the reserved `_temporal` worker namespace across 4 deterministic DO classes:
//! - `Namespace`  (`_temporal/Namespace/{ns}`)
//! - `Workflow`   (`_temporal/Workflow/{ns}/{workflow_id}`)
//! - `TaskQueue`  (`_temporal/TaskQueue/{ns}/{task_queue}`)
//! - `Schedule`   (`_temporal/Schedule/{ns}/{schedule_id}`)

pub mod cron;
pub mod namespace;
pub mod protocol;
pub mod schedule;
pub mod task_queue;
pub mod wire;
pub mod workflow;

use alakir_sdk::{Cmd, HttpRequest, Msg, StepInput, StepOutput, ViewInput, ViewOutput};

use crate::namespace::NamespaceState;
use crate::protocol::{
    CLASS_NAMESPACE, CLASS_SCHEDULE, CLASS_TASK_QUEUE, CLASS_WORKFLOW, HEADER_NOW_MS,
    TemporalActorMsg, TemporalError, TemporalReply,
};
use crate::schedule::ScheduleDoState;
use crate::task_queue::TaskQueueState;
use crate::workflow::WorkflowDoState;

/// Pure deterministic dispatcher for the `_temporal` native system worker.
#[derive(Debug, Default, Clone, Copy)]
pub struct TemporalNativeActor;

impl TemporalNativeActor {
    pub fn step(&self, input: &StepInput) -> Result<StepOutput, String> {
        match input.class.as_str() {
            CLASS_NAMESPACE => run_class::<NamespaceState>(input, |st, msg| match msg {
                Msg::Http(req) => {
                    let now_ms = extract_now_ms(&req);
                    st.handle_http(req, now_ms)
                }
                _ => Vec::new(),
            }),
            CLASS_TASK_QUEUE => run_class::<TaskQueueState>(input, |st, msg| match msg {
                Msg::Http(req) => st.handle_http(req),
                Msg::Actor { payload, .. } => {
                    match serde_json::from_slice::<TemporalActorMsg>(&payload) {
                        Ok(m) => st.handle_actor(m),
                        Err(_) => Vec::new(),
                    }
                }
                _ => Vec::new(),
            }),
            CLASS_SCHEDULE => run_class::<ScheduleDoState>(input, |st, msg| match msg {
                Msg::Http(req) => {
                    let now_ms = extract_now_ms(&req);
                    st.handle_http(req, now_ms)
                }
                Msg::Alarm { tag, fired_at_ms } => st.handle_alarm(&tag, fired_at_ms),
                Msg::Actor { payload, .. } => {
                    match serde_json::from_slice::<TemporalActorMsg>(&payload) {
                        Ok(m) => st.handle_actor(m),
                        Err(_) => Vec::new(),
                    }
                }
                _ => Vec::new(),
            }),
            CLASS_WORKFLOW => run_class::<WorkflowDoState>(input, |st, msg| match msg {
                Msg::Http(req) => {
                    let now_ms = extract_now_ms(&req);
                    st.handle_http(req, now_ms)
                }
                Msg::Alarm { tag, fired_at_ms } => st.handle_alarm(&tag, fired_at_ms),
                Msg::Actor { payload, .. } => {
                    match serde_json::from_slice::<TemporalActorMsg>(&payload) {
                        Ok(m) => st.handle_actor(m),
                        Err(_) => Vec::new(),
                    }
                }
                _ => Vec::new(),
            }),
            other => Err(format!("unknown _temporal DO class: {other}")),
        }
    }

    pub fn view(&self, input: &ViewInput) -> Result<ViewOutput, String> {
        let resp = match input.class.as_str() {
            CLASS_NAMESPACE => {
                let st: NamespaceState = decode_state(&input.state)?;
                st.handle_view(input.req.clone())
            }
            CLASS_TASK_QUEUE => {
                let st: TaskQueueState = decode_state(&input.state)?;
                st.handle_view(input.req.clone())
            }
            CLASS_SCHEDULE => {
                let st: ScheduleDoState = decode_state(&input.state)?;
                let now_ms = extract_now_ms(&input.req);
                st.handle_view(now_ms)
            }
            CLASS_WORKFLOW => {
                let st: WorkflowDoState = decode_state(&input.state)?;
                st.handle_view(input.req.clone())
            }
            other => TemporalReply::err(TemporalError::invalid_argument(format!(
                "unknown _temporal DO class: {other}"
            ))),
        };
        Ok(ViewOutput {
            response: Some(resp),
            logs: Vec::new(),
        })
    }
}

fn extract_now_ms(req: &HttpRequest) -> u64 {
    req.headers
        .get(HEADER_NOW_MS)
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0)
}

fn decode_state<S: Default + serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<S, String> {
    if bytes.is_empty() {
        return Ok(S::default());
    }
    serde_json::from_slice(bytes).map_err(|e| format!("corrupt _temporal DO state: {e}"))
}

fn run_class<S>(
    input: &StepInput,
    handler: impl FnOnce(&mut S, Msg) -> Vec<Cmd>,
) -> Result<StepOutput, String>
where
    S: Default + serde::Serialize + serde::de::DeserializeOwned,
{
    let mut state: S = decode_state(&input.state)?;
    let cmds = handler(&mut state, input.msg.clone());
    let next_state =
        serde_json::to_vec(&state).map_err(|e| format!("serialize _temporal DO state: {e}"))?;
    Ok(StepOutput {
        state: next_state,
        cmds,
        logs: Vec::new(),
    })
}
