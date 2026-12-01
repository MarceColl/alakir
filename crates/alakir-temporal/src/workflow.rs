//! Pure sans-IO `_temporal/Workflow/{ns}/{workflow_id}` Durable Object state machine.
//!
//! Implements Temporal's deterministic History Event log, single active WorkflowTask
//! coalescing, server-side Activity retry & backoff alarms, `StartTimer`/`CancelTimer`,
//! `SignalWorkflowExecution`, `StartChildWorkflowExecution`, `RequestCancel`/`Terminate`,
//! and workload isolation caps (50k events / 8 MiB history).

use std::collections::BTreeMap;

use alakir_sdk::{Cmd, HttpRequest, HttpResponse};
use prost::Message;
use serde::{Deserialize, Serialize};

use crate::protocol::{
    QueuedActivityTask, QueuedWorkflowTask, StartActivityTaskReq, StartWorkflowTaskReq, TaskToken,
    TaskTokenKind, TemporalActorMsg, TemporalError, TemporalReply, deterministic_run_id,
    schedule_key, task_queue_key, workflow_key,
};
use crate::wire;

pub const MAX_HISTORY_EVENTS: usize = 50_000;
pub const MAX_HISTORY_BYTES: usize = 8 * 1024 * 1024;
const DEFAULT_WFT_TIMEOUT_MS: u64 = 10_000;
const DEFAULT_ACTIVITY_START_TO_CLOSE_MS: u64 = 60_000;
const DEFAULT_RETRY_INITIAL_MS: u64 = 1_000;
const DEFAULT_RETRY_BACKOFF: f64 = 2.0;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ParentRef {
    pub namespace: String,
    pub workflow_id: String,
    pub run_id: String,
    pub initiated_event_id: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScheduleRef {
    pub namespace: String,
    pub schedule_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PendingWorkflowTask {
    pub scheduled_event_id: i64,
    pub started_event_id: Option<i64>,
    pub attempt: i32,
    pub scheduled_time_ms: u64,
    pub original_scheduled_time_ms: u64,
    pub started_time_ms: Option<u64>,
    pub identity: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PendingActivity {
    pub scheduled_event_id: i64,
    pub activity_id: String,
    pub activity_type: String,
    pub task_queue: String,
    pub header_proto: Option<Vec<u8>>,
    pub input_proto: Option<Vec<u8>>,
    pub retry_policy_proto: Option<Vec<u8>>,
    pub scheduled_time_ms: u64,
    pub current_attempt_scheduled_ms: u64,
    pub started_time_ms: Option<u64>,
    pub schedule_to_close_ms: Option<u64>,
    pub start_to_close_ms: u64,
    pub heartbeat_timeout_ms: Option<u64>,
    pub attempt: i32,
    pub identity: String,
    pub last_failure_proto: Option<Vec<u8>>,
    pub last_heartbeat_proto: Option<Vec<u8>>,
    pub last_heartbeat_time_ms: Option<u64>,
    pub cancel_requested_event_id: Option<i64>,
    pub next_retry_at_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PendingTimer {
    pub timer_id: String,
    pub started_event_id: i64,
    pub fire_at_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PendingChild {
    pub initiated_event_id: i64,
    pub started_event_id: Option<i64>,
    pub namespace: String,
    pub workflow_id: String,
    pub run_id: Option<String>,
    pub workflow_type: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClosedRunSummary {
    pub run_id: String,
    pub status: i32,
    pub start_request_id: String,
    pub closed_at_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkflowRunState {
    pub namespace: String,
    pub workflow_id: String,
    pub run_id: String,
    pub first_run_id: String,
    pub workflow_type: String,
    pub task_queue: String,
    pub start_request_id: String,
    pub status: i32,
    pub start_time_ms: u64,
    pub close_time_ms: Option<u64>,
    pub workflow_task_timeout_ms: u64,
    pub workflow_execution_timeout_ms: Option<u64>,
    pub workflow_run_timeout_ms: Option<u64>,
    pub next_event_id: i64,
    pub last_completed_wft_started_event_id: i64,
    /// Encoded `wire::HistoryEvent` protobuf bytes, indexed by `event_id - 1`.
    pub history_events: Vec<Vec<u8>>,
    pub history_size_bytes: usize,
    pub pending_wft: Option<PendingWorkflowTask>,
    pub pending_activities: BTreeMap<i64, PendingActivity>,
    pub pending_timers: BTreeMap<String, PendingTimer>,
    pub pending_children: BTreeMap<i64, PendingChild>,
    pub parent: Option<ParentRef>,
    pub schedule: Option<ScheduleRef>,
    pub memo_proto: Option<Vec<u8>>,
    pub search_attributes_proto: Option<Vec<u8>>,
}

/// Top-level durable state for `_temporal/Workflow/{ns}/{workflow_id}`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WorkflowDoState {
    pub run_seq: u64,
    pub current: Option<WorkflowRunState>,
    pub closed_runs: BTreeMap<String, ClosedRunSummary>,
}

impl WorkflowDoState {
    pub fn handle_http(&mut self, req: HttpRequest, now_ms: u64) -> Vec<Cmd> {
        let mut cmds = Vec::new();
        let resp = match req.path.as_str() {
            "/start" => self.http_start(&req.body, now_ms, &mut cmds),
            "/history" => self.http_history(&req.body),
            "/describe" => self.http_describe(&req.body),
            "/signal" => self.http_signal(&req.body, now_ms, &mut cmds),
            "/cancel" => self.http_request_cancel(&req.body, now_ms, &mut cmds),
            "/terminate" => self.http_terminate(&req.body, now_ms, &mut cmds),
            "/start_workflow_task" => self.http_start_workflow_task(&req.body, now_ms, &mut cmds),
            "/respond_workflow_task_completed" => {
                self.http_respond_wft_completed(&req.body, now_ms, &mut cmds)
            }
            "/respond_workflow_task_failed" => {
                self.http_respond_wft_failed(&req.body, now_ms, &mut cmds)
            }
            "/start_activity_task" => self.http_start_activity_task(&req.body, now_ms, &mut cmds),
            "/respond_activity_task_completed" => {
                self.http_respond_act_completed(&req.body, now_ms, &mut cmds)
            }
            "/respond_activity_task_failed" => {
                self.http_respond_act_failed(&req.body, now_ms, &mut cmds)
            }
            "/heartbeat_activity" => self.http_heartbeat_activity(&req.body, now_ms, &mut cmds),
            _ => TemporalReply::err(TemporalError::invalid_argument(format!(
                "unknown workflow path: {}",
                req.path
            ))),
        };
        cmds.push(Cmd::reply_http(req.id, resp));
        cmds
    }

    pub fn handle_view(&self, _req: HttpRequest) -> HttpResponse {
        let summary = self.current.as_ref().map(|r| {
            let events: Vec<serde_json::Value> = r
                .history_events
                .iter()
                .rev()
                .take(200)
                .rev()
                .filter_map(|b| wire::HistoryEvent::decode(b.as_slice()).ok())
                .map(|ev| format_history_event_view(&ev, r.start_time_ms))
                .collect();
            serde_json::json!({
                "namespace": r.namespace,
                "workflow_id": r.workflow_id,
                "run_id": r.run_id,
                "workflow_type": r.workflow_type,
                "task_queue": r.task_queue,
                "status": wire::workflow_execution_status::name(r.status),
                "start_time_ms": r.start_time_ms,
                "close_time_ms": r.close_time_ms,
                "history_length": r.history_events.len(),
                "history_size_bytes": r.history_size_bytes,
                "pending_wft": r.pending_wft.is_some(),
                "pending_activities": r.pending_activities.len(),
                "pending_timers": r.pending_timers.len(),
                "pending_children": r.pending_children.len(),
                "parent_key": r.parent.as_ref().map(|p| format!("{}/{}", p.namespace, p.workflow_id)),
                "events": events,
                "recent_events": events,
            })
        });
        HttpResponse::json(
            200,
            &serde_json::json!({
                "run_seq": self.run_seq,
                "current": summary,
                "closed_runs": self.closed_runs.len(),
            }),
        )
    }

    pub fn handle_alarm(&mut self, tag: &str, fired_at_ms: u64) -> Vec<Cmd> {
        let mut cmds = Vec::new();
        let Some(run) = self.current.as_mut() else {
            return cmds;
        };
        if wire::workflow_execution_status::is_closed(run.status) {
            return cmds;
        }

        if let Some(rest) = tag.strip_prefix("timer:") {
            // Format: "timer:<run_id>:<started_event_id>:<timer_id>"
            let mut parts = rest.splitn(3, ':');
            if let (Some(rid), Some(sid_s), Some(timer_id)) =
                (parts.next(), parts.next(), parts.next())
                && rid == run.run_id
                && let Ok(started_id) = sid_s.parse::<i64>()
                && run
                    .pending_timers
                    .get(timer_id)
                    .is_some_and(|t| t.started_event_id == started_id)
            {
                run.pending_timers.remove(timer_id);
                let _ = run.append_event(
                    wire::event_type::TIMER_FIRED,
                    fired_at_ms,
                    wire::history_event::Attributes::TimerFiredEventAttributes(
                        wire::TimerFiredEventAttributes {
                            timer_id: timer_id.to_string(),
                            started_event_id: started_id,
                        },
                    ),
                );
                run.ensure_workflow_task_scheduled(fired_at_ms, &mut cmds);
            }
        } else if let Some(rest) = tag.strip_prefix("act_retry:") {
            // Format: "act_retry:<run_id>:<sched_id>:<attempt>"
            let parts: Vec<&str> = rest.split(':').collect();
            if parts.len() == 3
                && parts[0] == run.run_id
                && let (Ok(sched_id), Ok(attempt)) =
                    (parts[1].parse::<i64>(), parts[2].parse::<i32>())
                && let Some(act) = run.pending_activities.get_mut(&sched_id)
                && act.attempt == attempt
                && act.started_time_ms.is_none()
            {
                act.next_retry_at_ms = None;
                act.current_attempt_scheduled_ms = fired_at_ms;
                let tq = act.task_queue.clone();
                run.enqueue_activity_task(&tq, sched_id, attempt, &mut cmds);
            }
        } else if let Some(rest) = tag.strip_prefix("act_timeout:") {
            // Format: "act_timeout:<run_id>:<sched_id>:<attempt>"
            let parts: Vec<&str> = rest.split(':').collect();
            if parts.len() == 3
                && parts[0] == run.run_id
                && let (Ok(sched_id), Ok(attempt)) =
                    (parts[1].parse::<i64>(), parts[2].parse::<i32>())
            {
                run.handle_activity_timeout(
                    sched_id,
                    attempt,
                    wire::timeout_type::START_TO_CLOSE,
                    fired_at_ms,
                    &mut cmds,
                );
            }
        } else if let Some(rest) = tag.strip_prefix("act_hb:") {
            // Format: "act_hb:<run_id>:<sched_id>:<attempt>:<hb_ms>"
            let parts: Vec<&str> = rest.split(':').collect();
            if parts.len() == 4
                && parts[0] == run.run_id
                && let (Ok(sched_id), Ok(attempt), Ok(hb_ms)) = (
                    parts[1].parse::<i64>(),
                    parts[2].parse::<i32>(),
                    parts[3].parse::<u64>(),
                )
                && run.pending_activities.get(&sched_id).is_some_and(|a| {
                    a.attempt == attempt
                        && a.started_time_ms.is_some()
                        && a.last_heartbeat_time_ms
                            .unwrap_or(a.started_time_ms.unwrap_or(0))
                            == hb_ms
                })
            {
                run.handle_activity_timeout(
                    sched_id,
                    attempt,
                    wire::timeout_type::HEARTBEAT,
                    fired_at_ms,
                    &mut cmds,
                );
            }
        } else if let Some(rest) = tag.strip_prefix("wft_timeout:") {
            // Format: "wft_timeout:<run_id>:<started_event_id>"
            let parts: Vec<&str> = rest.split(':').collect();
            if parts.len() == 2
                && parts[0] == run.run_id
                && let Ok(started_id) = parts[1].parse::<i64>()
                && let Some(wft) = run.pending_wft.as_ref()
                && wft.started_event_id == Some(started_id)
            {
                let sched_id = wft.scheduled_event_id;
                let next_attempt = wft.attempt + 1;
                run.pending_wft = None;
                let _ = run.append_event(
                    wire::event_type::WORKFLOW_TASK_TIMED_OUT,
                    fired_at_ms,
                    wire::history_event::Attributes::WorkflowTaskTimedOutEventAttributes(
                        wire::WorkflowTaskTimedOutEventAttributes {
                            scheduled_event_id: sched_id,
                            started_event_id: started_id,
                            timeout_type: wire::timeout_type::START_TO_CLOSE,
                        },
                    ),
                );
                run.schedule_workflow_task(fired_at_ms, next_attempt, &mut cmds);
            }
        } else if let Some(rid) = tag.strip_prefix("wf_timeout:")
            && rid == run.run_id
        {
            run.close_run(
                wire::workflow_execution_status::TIMED_OUT,
                fired_at_ms,
                wire::event_type::WORKFLOW_EXECUTION_TIMED_OUT,
                wire::history_event::Attributes::WorkflowExecutionTimedOutEventAttributes(
                    wire::WorkflowExecutionTimedOutEventAttributes {
                        retry_state: wire::retry_state::TIMEOUT,
                    },
                ),
                None,
                &mut cmds,
            );
            self.record_closed_summary();
        }
        cmds
    }

    pub fn handle_actor(&mut self, msg: TemporalActorMsg) -> Vec<Cmd> {
        let mut cmds = Vec::new();
        match msg {
            TemporalActorMsg::StartChildWorkflow {
                now_ms,
                parent_namespace,
                parent_workflow_id,
                parent_run_id,
                parent_initiated_event_id,
                start_req_proto,
            } => {
                let Ok(req) =
                    wire::StartWorkflowExecutionRequest::decode(start_req_proto.as_slice())
                else {
                    return cmds;
                };
                let parent = ParentRef {
                    namespace: parent_namespace.clone(),
                    workflow_id: parent_workflow_id.clone(),
                    run_id: parent_run_id.clone(),
                    initiated_event_id: parent_initiated_event_id,
                };
                let wf_type = req
                    .workflow_type
                    .as_ref()
                    .map(|t| t.name.clone())
                    .unwrap_or_default();
                let child_ns = req.namespace.clone();
                let child_wf_id = req.workflow_id.clone();
                match self.start_new_run(req, now_ms, Some(parent), None, &mut cmds) {
                    Ok(run_id) => {
                        let ack = TemporalActorMsg::ChildWorkflowStarted {
                            now_ms,
                            parent_run_id,
                            initiated_event_id: parent_initiated_event_id,
                            child_namespace: child_ns,
                            child_workflow_id: child_wf_id,
                            child_run_id: run_id,
                            child_workflow_type: wf_type,
                        };
                        if let Ok(payload) = serde_json::to_vec(&ack) {
                            cmds.push(Cmd::send_do(
                                workflow_key(&parent_namespace, &parent_workflow_id),
                                payload,
                            ));
                        }
                    }
                    Err(_) => {
                        let fail = TemporalActorMsg::ChildWorkflowStartFailed {
                            now_ms,
                            parent_run_id,
                            initiated_event_id: parent_initiated_event_id,
                            child_namespace: child_ns,
                            child_workflow_id: child_wf_id,
                            child_workflow_type: wf_type,
                            cause: 1, // WORKFLOW_ALREADY_EXISTS
                        };
                        if let Ok(payload) = serde_json::to_vec(&fail) {
                            cmds.push(Cmd::send_do(
                                workflow_key(&parent_namespace, &parent_workflow_id),
                                payload,
                            ));
                        }
                    }
                }
            }
            TemporalActorMsg::ChildWorkflowStarted {
                now_ms,
                parent_run_id,
                initiated_event_id,
                child_namespace,
                child_workflow_id,
                child_run_id,
                child_workflow_type,
            } => {
                if let Some(run) = self.current.as_mut()
                    && run.run_id == parent_run_id
                    && !wire::workflow_execution_status::is_closed(run.status)
                    && run
                        .pending_children
                        .get(&initiated_event_id)
                        .is_some_and(|c| c.started_event_id.is_none())
                    && let Ok(started_id) = run.append_event(
                        wire::event_type::CHILD_WORKFLOW_EXECUTION_STARTED,
                        now_ms,
                        wire::history_event::Attributes::ChildWorkflowExecutionStartedEventAttributes(
                            wire::ChildWorkflowExecutionStartedEventAttributes {
                                namespace: child_namespace,
                                initiated_event_id,
                                workflow_execution: Some(wire::WorkflowExecution {
                                    workflow_id: child_workflow_id,
                                    run_id: child_run_id.clone(),
                                }),
                                workflow_type: Some(wire::WorkflowType {
                                    name: child_workflow_type,
                                }),
                                header: None,
                            },
                        ),
                    )
                {
                    if let Some(child) = run.pending_children.get_mut(&initiated_event_id) {
                        child.started_event_id = Some(started_id);
                        child.run_id = Some(child_run_id);
                    }
                    run.ensure_workflow_task_scheduled(now_ms, &mut cmds);
                }
            }
            TemporalActorMsg::ChildWorkflowStartFailed {
                now_ms,
                parent_run_id,
                initiated_event_id,
                child_namespace,
                child_workflow_id,
                child_workflow_type,
                cause,
            } => {
                if let Some(run) = self.current.as_mut()
                    && run.run_id == parent_run_id
                    && !wire::workflow_execution_status::is_closed(run.status)
                    && run.pending_children.remove(&initiated_event_id).is_some()
                {
                    let _ = run.append_event(
                        wire::event_type::START_CHILD_WORKFLOW_EXECUTION_FAILED,
                        now_ms,
                        wire::history_event::Attributes::StartChildWorkflowExecutionFailedEventAttributes(
                            wire::StartChildWorkflowExecutionFailedEventAttributes {
                                namespace: child_namespace,
                                workflow_id: child_workflow_id,
                                workflow_type: Some(wire::WorkflowType {
                                    name: child_workflow_type,
                                }),
                                cause,
                                control: String::new(),
                                initiated_event_id,
                                workflow_task_completed_event_id: run
                                    .last_completed_wft_started_event_id,
                            },
                        ),
                    );
                    run.ensure_workflow_task_scheduled(now_ms, &mut cmds);
                }
            }
            TemporalActorMsg::ChildWorkflowClosed {
                now_ms,
                parent_run_id,
                initiated_event_id,
                child_namespace,
                child_workflow_id,
                child_run_id,
                child_workflow_type,
                status,
                payload_proto,
            } => {
                if let Some(run) = self.current.as_mut()
                    && run.run_id == parent_run_id
                    && !wire::workflow_execution_status::is_closed(run.status)
                    && let Some(child) = run.pending_children.remove(&initiated_event_id)
                {
                    let exec = Some(wire::WorkflowExecution {
                        workflow_id: child_workflow_id,
                        run_id: child_run_id,
                    });
                    let wf_type = Some(wire::WorkflowType {
                        name: child_workflow_type,
                    });
                    // Ensure ChildWorkflowExecutionStarted was recorded even if messages reordered.
                    let started_id = match child.started_event_id {
                        Some(id) => id,
                        None => run
                            .append_event(
                                wire::event_type::CHILD_WORKFLOW_EXECUTION_STARTED,
                                now_ms,
                                wire::history_event::Attributes::ChildWorkflowExecutionStartedEventAttributes(
                                    wire::ChildWorkflowExecutionStartedEventAttributes {
                                        namespace: child_namespace.clone(),
                                        initiated_event_id,
                                        workflow_execution: exec.clone(),
                                        workflow_type: wf_type.clone(),
                                        header: None,
                                    },
                                ),
                            )
                            .unwrap_or(initiated_event_id),
                    };
                    match status {
                        wire::workflow_execution_status::COMPLETED => {
                            let result = payload_proto
                                .as_deref()
                                .and_then(|b| wire::Payloads::decode(b).ok());
                            let _ = run.append_event(
                                wire::event_type::CHILD_WORKFLOW_EXECUTION_COMPLETED,
                                now_ms,
                                wire::history_event::Attributes::ChildWorkflowExecutionCompletedEventAttributes(
                                    wire::ChildWorkflowExecutionCompletedEventAttributes {
                                        result,
                                        namespace: child_namespace,
                                        workflow_execution: exec,
                                        workflow_type: wf_type,
                                        initiated_event_id,
                                        started_event_id: started_id,
                                    },
                                ),
                            );
                        }
                        wire::workflow_execution_status::CANCELED => {
                            let details = payload_proto
                                .as_deref()
                                .and_then(|b| wire::Payloads::decode(b).ok());
                            let _ = run.append_event(
                                wire::event_type::CHILD_WORKFLOW_EXECUTION_CANCELED,
                                now_ms,
                                wire::history_event::Attributes::ChildWorkflowExecutionCanceledEventAttributes(
                                    wire::ChildWorkflowExecutionCanceledEventAttributes {
                                        details,
                                        namespace: child_namespace,
                                        workflow_execution: exec,
                                        workflow_type: wf_type,
                                        initiated_event_id,
                                        started_event_id: started_id,
                                    },
                                ),
                            );
                        }
                        wire::workflow_execution_status::TIMED_OUT => {
                            let _ = run.append_event(
                                wire::event_type::CHILD_WORKFLOW_EXECUTION_TIMED_OUT,
                                now_ms,
                                wire::history_event::Attributes::ChildWorkflowExecutionTimedOutEventAttributes(
                                    wire::ChildWorkflowExecutionTimedOutEventAttributes {
                                        namespace: child_namespace,
                                        workflow_execution: exec,
                                        workflow_type: wf_type,
                                        initiated_event_id,
                                        started_event_id: started_id,
                                        retry_state: wire::retry_state::TIMEOUT,
                                    },
                                ),
                            );
                        }
                        wire::workflow_execution_status::TERMINATED => {
                            let _ = run.append_event(
                                wire::event_type::CHILD_WORKFLOW_EXECUTION_TERMINATED,
                                now_ms,
                                wire::history_event::Attributes::ChildWorkflowExecutionTerminatedEventAttributes(
                                    wire::ChildWorkflowExecutionTerminatedEventAttributes {
                                        namespace: child_namespace,
                                        workflow_execution: exec,
                                        workflow_type: wf_type,
                                        initiated_event_id,
                                        started_event_id: started_id,
                                    },
                                ),
                            );
                        }
                        _ => {
                            let failure = payload_proto
                                .as_deref()
                                .and_then(|b| wire::Failure::decode(b).ok())
                                .or_else(|| {
                                    Some(wire::Failure {
                                        message: "child workflow failed".into(),
                                        ..Default::default()
                                    })
                                });
                            let _ = run.append_event(
                                wire::event_type::CHILD_WORKFLOW_EXECUTION_FAILED,
                                now_ms,
                                wire::history_event::Attributes::ChildWorkflowExecutionFailedEventAttributes(
                                    wire::ChildWorkflowExecutionFailedEventAttributes {
                                        failure,
                                        namespace: child_namespace,
                                        workflow_execution: exec,
                                        workflow_type: wf_type,
                                        initiated_event_id,
                                        started_event_id: started_id,
                                        retry_state: wire::retry_state::NON_RETRYABLE_FAILURE,
                                    },
                                ),
                            );
                        }
                    }
                    run.ensure_workflow_task_scheduled(now_ms, &mut cmds);
                }
            }
            TemporalActorMsg::SignalExternalWorkflow {
                now_ms,
                source_namespace,
                source_workflow_id,
                source_run_id,
                source_initiated_event_id,
                target_run_id,
                signal_name,
                input_proto,
            } => {
                if let Some(run) = self.current.as_mut()
                    && !wire::workflow_execution_status::is_closed(run.status)
                    && (target_run_id.is_empty() || target_run_id == run.run_id)
                {
                    let input = input_proto
                        .as_deref()
                        .and_then(|b| wire::Payloads::decode(b).ok());
                    let _ = run.append_event(
                        wire::event_type::WORKFLOW_EXECUTION_SIGNALED,
                        now_ms,
                        wire::history_event::Attributes::WorkflowExecutionSignaledEventAttributes(
                            wire::WorkflowExecutionSignaledEventAttributes {
                                signal_name,
                                input,
                                identity: String::new(),
                                header: None,
                                external_workflow_execution: Some(wire::WorkflowExecution {
                                    workflow_id: source_workflow_id.clone(),
                                    run_id: source_run_id.clone(),
                                }),
                                request_id: String::new(),
                            },
                        ),
                    );
                    run.ensure_workflow_task_scheduled(now_ms, &mut cmds);
                    let ack = TemporalActorMsg::ExternalSignalDelivered {
                        now_ms,
                        source_run_id,
                        initiated_event_id: source_initiated_event_id,
                        target_namespace: run.namespace.clone(),
                        target_workflow_id: run.workflow_id.clone(),
                        target_run_id: run.run_id.clone(),
                    };
                    if let Ok(payload) = serde_json::to_vec(&ack) {
                        cmds.push(Cmd::send_do(
                            workflow_key(&source_namespace, &source_workflow_id),
                            payload,
                        ));
                    }
                }
            }
            TemporalActorMsg::ExternalSignalDelivered {
                now_ms,
                source_run_id,
                initiated_event_id,
                target_namespace,
                target_workflow_id,
                target_run_id,
            } => {
                if let Some(run) = self.current.as_mut()
                    && run.run_id == source_run_id
                    && !wire::workflow_execution_status::is_closed(run.status)
                {
                    let _ = run.append_event(
                        wire::event_type::EXTERNAL_WORKFLOW_EXECUTION_SIGNALED,
                        now_ms,
                        wire::history_event::Attributes::ExternalWorkflowExecutionSignaledEventAttributes(
                            wire::ExternalWorkflowExecutionSignaledEventAttributes {
                                initiated_event_id,
                                namespace: target_namespace,
                                workflow_execution: Some(wire::WorkflowExecution {
                                    workflow_id: target_workflow_id,
                                    run_id: target_run_id,
                                }),
                                control: String::new(),
                            },
                        ),
                    );
                    run.ensure_workflow_task_scheduled(now_ms, &mut cmds);
                }
            }
            TemporalActorMsg::ScheduleStartWorkflow {
                now_ms,
                schedule_namespace,
                schedule_id,
                start_req_proto,
            } => {
                if let Ok(req) =
                    wire::StartWorkflowExecutionRequest::decode(start_req_proto.as_slice())
                {
                    let sched_ref = ScheduleRef {
                        namespace: schedule_namespace,
                        schedule_id,
                    };
                    let _ = self.start_new_run(req, now_ms, None, Some(sched_ref), &mut cmds);
                }
            }
            _ => {}
        }
        cmds
    }

    // -----------------------------------------------------------------------
    // HTTP RPC handlers
    // -----------------------------------------------------------------------

    fn http_start(&mut self, body: &[u8], now_ms: u64, cmds: &mut Vec<Cmd>) -> HttpResponse {
        let Ok(req) = wire::StartWorkflowExecutionRequest::decode(body) else {
            return TemporalReply::err(TemporalError::invalid_argument(
                "invalid StartWorkflowExecutionRequest protobuf",
            ));
        };
        match self.start_new_run(req, now_ms, None, None, cmds) {
            Ok(run_id) => TemporalReply::ok_proto(&wire::StartWorkflowExecutionResponse {
                run_id,
                started: true,
                status: wire::workflow_execution_status::RUNNING,
            }),
            Err(e) => TemporalReply::err(e),
        }
    }

    fn start_new_run(
        &mut self,
        req: wire::StartWorkflowExecutionRequest,
        now_ms: u64,
        parent: Option<ParentRef>,
        schedule: Option<ScheduleRef>,
        cmds: &mut Vec<Cmd>,
    ) -> Result<String, TemporalError> {
        if req.workflow_id.is_empty() {
            return Err(TemporalError::invalid_argument("workflow_id is required"));
        }
        let wf_type = req
            .workflow_type
            .as_ref()
            .map(|t| t.name.clone())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| TemporalError::invalid_argument("workflow_type is required"))?;
        let task_queue = req
            .task_queue
            .as_ref()
            .map(|q| q.canonical_name().to_string())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| TemporalError::invalid_argument("task_queue is required"))?;

        // Check existing run & enforce WorkflowIdReusePolicy / ConflictPolicy / request_id dedup.
        if let Some(cur) = self.current.as_mut() {
            if !req.request_id.is_empty() && cur.start_request_id == req.request_id {
                return Ok(cur.run_id.clone());
            }
            let running = !wire::workflow_execution_status::is_closed(cur.status);
            if running {
                let terminate = req.workflow_id_reuse_policy
                    == wire::workflow_id_reuse_policy::TERMINATE_IF_RUNNING
                    || req.workflow_id_conflict_policy
                        == wire::workflow_id_conflict_policy::TERMINATE_EXISTING;
                if req.workflow_id_conflict_policy
                    == wire::workflow_id_conflict_policy::USE_EXISTING
                {
                    return Ok(cur.run_id.clone());
                }
                if terminate {
                    cur.close_run(
                        wire::workflow_execution_status::TERMINATED,
                        now_ms,
                        wire::event_type::WORKFLOW_EXECUTION_TERMINATED,
                        wire::history_event::Attributes::WorkflowExecutionTerminatedEventAttributes(
                            wire::WorkflowExecutionTerminatedEventAttributes {
                                reason: "Terminated by new execution with same WorkflowId".into(),
                                details: None,
                                identity: req.identity.clone(),
                            },
                        ),
                        None,
                        cmds,
                    );
                    self.record_closed_summary();
                } else {
                    return Err(TemporalError::workflow_already_started(
                        &req.workflow_id,
                        cur.start_request_id.clone(),
                        cur.run_id.clone(),
                    ));
                }
            } else {
                // Previous run is closed: check reuse policy.
                let reuse = req.workflow_id_reuse_policy;
                if reuse == wire::workflow_id_reuse_policy::REJECT_DUPLICATE
                    || (reuse == wire::workflow_id_reuse_policy::ALLOW_DUPLICATE_FAILED_ONLY
                        && !wire::workflow_execution_status::is_failed_like(cur.status))
                {
                    return Err(TemporalError::workflow_already_started(
                        &req.workflow_id,
                        cur.start_request_id.clone(),
                        cur.run_id.clone(),
                    ));
                }
            }
        }

        self.run_seq += 1;
        let run_id = deterministic_run_id(&req.namespace, &req.workflow_id, self.run_seq, now_ms);
        let wft_timeout_ms = wire::duration_to_ms(req.workflow_task_timeout.as_ref())
            .filter(|&ms| ms > 0)
            .unwrap_or(DEFAULT_WFT_TIMEOUT_MS);
        let exec_timeout_ms =
            wire::duration_to_ms(req.workflow_execution_timeout.as_ref()).filter(|&ms| ms > 0);
        let run_timeout_ms =
            wire::duration_to_ms(req.workflow_run_timeout.as_ref()).filter(|&ms| ms > 0);

        let started_attrs = wire::WorkflowExecutionStartedEventAttributes {
            workflow_type: Some(wire::WorkflowType {
                name: wf_type.clone(),
            }),
            parent_workflow_namespace: parent
                .as_ref()
                .map(|p| p.namespace.clone())
                .unwrap_or_default(),
            parent_workflow_execution: parent.as_ref().map(|p| wire::WorkflowExecution {
                workflow_id: p.workflow_id.clone(),
                run_id: p.run_id.clone(),
            }),
            parent_initiated_event_id: parent.as_ref().map(|p| p.initiated_event_id).unwrap_or(0),
            task_queue: Some(wire::TaskQueue {
                name: task_queue.clone(),
                kind: wire::task_queue_kind::NORMAL,
                normal_name: String::new(),
            }),
            input: req.input,
            workflow_execution_timeout: req.workflow_execution_timeout,
            workflow_run_timeout: req.workflow_run_timeout,
            workflow_task_timeout: Some(wire::ms_to_duration(wft_timeout_ms)),
            original_execution_run_id: run_id.clone(),
            identity: req.identity,
            first_execution_run_id: run_id.clone(),
            retry_policy: req.retry_policy,
            attempt: 1,
            cron_schedule: req.cron_schedule,
            memo: req.memo.clone(),
            search_attributes: req.search_attributes.clone(),
            header: req.header,
            workflow_id: req.workflow_id.clone(),
        };

        let mut run = WorkflowRunState {
            namespace: req.namespace,
            workflow_id: req.workflow_id,
            run_id: run_id.clone(),
            first_run_id: run_id.clone(),
            workflow_type: wf_type,
            task_queue,
            start_request_id: req.request_id,
            status: wire::workflow_execution_status::RUNNING,
            start_time_ms: now_ms,
            close_time_ms: None,
            workflow_task_timeout_ms: wft_timeout_ms,
            workflow_execution_timeout_ms: exec_timeout_ms,
            workflow_run_timeout_ms: run_timeout_ms,
            next_event_id: 1,
            last_completed_wft_started_event_id: 0,
            history_events: Vec::new(),
            history_size_bytes: 0,
            pending_wft: None,
            pending_activities: BTreeMap::new(),
            pending_timers: BTreeMap::new(),
            pending_children: BTreeMap::new(),
            parent,
            schedule,
            memo_proto: req.memo.map(|m| m.encode_to_vec()),
            search_attributes_proto: req.search_attributes.map(|s| s.encode_to_vec()),
        };

        // Event 1: WorkflowExecutionStarted
        run.append_event(
            wire::event_type::WORKFLOW_EXECUTION_STARTED,
            now_ms,
            wire::history_event::Attributes::WorkflowExecutionStartedEventAttributes(started_attrs),
        )?;

        // Arm workflow run/execution timeout alarm if configured.
        let wf_timeout = match (exec_timeout_ms, run_timeout_ms) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        if let Some(ms) = wf_timeout {
            cmds.push(Cmd::set_alarm(
                now_ms.saturating_add(ms),
                format!("wf_timeout:{}", run.run_id),
            ));
        }

        // Event 2: WorkflowTaskScheduled + Enqueue on TaskQueue
        run.schedule_workflow_task(now_ms, 1, cmds);
        self.current = Some(run);
        Ok(run_id)
    }

    fn http_history(&self, body: &[u8]) -> HttpResponse {
        let Ok(req) = wire::GetWorkflowExecutionHistoryRequest::decode(body) else {
            return TemporalReply::err(TemporalError::invalid_argument(
                "invalid GetWorkflowExecutionHistoryRequest protobuf",
            ));
        };
        let Some(run) = self.current.as_ref() else {
            return TemporalReply::err(TemporalError::not_found("workflow execution not found"));
        };
        if let Some(exec) = &req.execution
            && !exec.run_id.is_empty()
            && exec.run_id != run.run_id
        {
            return TemporalReply::err(TemporalError::not_found(format!(
                "workflow run {} not found",
                exec.run_id
            )));
        }

        let events: Vec<wire::HistoryEvent> =
            if req.history_event_filter_type == wire::history_event_filter_type::CLOSE_EVENT {
                if wire::workflow_execution_status::is_closed(run.status) {
                    run.history_events
                        .last()
                        .and_then(|b| wire::HistoryEvent::decode(b.as_slice()).ok())
                        .into_iter()
                        .collect()
                } else {
                    Vec::new()
                }
            } else {
                let offset = if req.next_page_token.len() == 8 {
                    let mut arr = [0u8; 8];
                    arr.copy_from_slice(&req.next_page_token);
                    u64::from_be_bytes(arr) as usize
                } else {
                    0
                };
                let limit = if req.maximum_page_size > 0 {
                    req.maximum_page_size as usize
                } else {
                    run.history_events.len()
                };
                run.history_events
                    .iter()
                    .skip(offset)
                    .take(limit)
                    .filter_map(|b| wire::HistoryEvent::decode(b.as_slice()).ok())
                    .collect()
            };

        let next_page_token =
            if req.history_event_filter_type == wire::history_event_filter_type::CLOSE_EVENT {
                Vec::new()
            } else {
                let offset = if req.next_page_token.len() == 8 {
                    let mut arr = [0u8; 8];
                    arr.copy_from_slice(&req.next_page_token);
                    u64::from_be_bytes(arr) as usize
                } else {
                    0
                };
                let next = offset + events.len();
                if next < run.history_events.len() {
                    (next as u64).to_be_bytes().to_vec()
                } else {
                    Vec::new()
                }
            };

        TemporalReply::ok_proto(&wire::GetWorkflowExecutionHistoryResponse {
            history: Some(wire::History { events }),
            next_page_token,
            archived: false,
        })
    }

    fn http_describe(&self, body: &[u8]) -> HttpResponse {
        let Ok(req) = wire::DescribeWorkflowExecutionRequest::decode(body) else {
            return TemporalReply::err(TemporalError::invalid_argument(
                "invalid DescribeWorkflowExecutionRequest protobuf",
            ));
        };
        let Some(run) = self.current.as_ref() else {
            return TemporalReply::err(TemporalError::not_found("workflow execution not found"));
        };
        if let Some(exec) = &req.execution
            && !exec.run_id.is_empty()
            && exec.run_id != run.run_id
        {
            return TemporalReply::err(TemporalError::not_found("workflow run not found"));
        }

        let info = wire::WorkflowExecutionInfo {
            execution: Some(wire::WorkflowExecution {
                workflow_id: run.workflow_id.clone(),
                run_id: run.run_id.clone(),
            }),
            r#type: Some(wire::WorkflowType {
                name: run.workflow_type.clone(),
            }),
            start_time: Some(wire::ms_to_timestamp(run.start_time_ms)),
            close_time: run.close_time_ms.map(wire::ms_to_timestamp),
            status: run.status,
            history_length: run.history_events.len() as i64,
            parent_execution: run.parent.as_ref().map(|p| wire::WorkflowExecution {
                workflow_id: p.workflow_id.clone(),
                run_id: p.run_id.clone(),
            }),
            execution_time: Some(wire::ms_to_timestamp(run.start_time_ms)),
            memo: run
                .memo_proto
                .as_deref()
                .and_then(|b| wire::Memo::decode(b).ok()),
            search_attributes: run
                .search_attributes_proto
                .as_deref()
                .and_then(|b| wire::SearchAttributes::decode(b).ok()),
            task_queue: run.task_queue.clone(),
            history_size_bytes: run.history_size_bytes as i64,
            first_run_id: run.first_run_id.clone(),
        };

        let pending_activities = run
            .pending_activities
            .values()
            .map(|a| {
                let max_attempts = a
                    .retry_policy_proto
                    .as_deref()
                    .and_then(|b| wire::RetryPolicy::decode(b).ok())
                    .map(|p| p.maximum_attempts)
                    .unwrap_or(0);
                wire::PendingActivityInfo {
                    activity_id: a.activity_id.clone(),
                    activity_type: Some(wire::ActivityType {
                        name: a.activity_type.clone(),
                    }),
                    state: if a.cancel_requested_event_id.is_some() {
                        wire::pending_activity_state::CANCEL_REQUESTED
                    } else if a.started_time_ms.is_some() {
                        wire::pending_activity_state::STARTED
                    } else {
                        wire::pending_activity_state::SCHEDULED
                    },
                    heartbeat_details: a
                        .last_heartbeat_proto
                        .as_deref()
                        .and_then(|b| wire::Payloads::decode(b).ok()),
                    last_heartbeat_time: a.last_heartbeat_time_ms.map(wire::ms_to_timestamp),
                    last_started_time: a.started_time_ms.map(wire::ms_to_timestamp),
                    attempt: a.attempt,
                    maximum_attempts: max_attempts,
                    scheduled_time: Some(wire::ms_to_timestamp(a.scheduled_time_ms)),
                    last_failure: a
                        .last_failure_proto
                        .as_deref()
                        .and_then(|b| wire::Failure::decode(b).ok()),
                    last_worker_identity: a.identity.clone(),
                }
            })
            .collect();

        let pending_workflow_task =
            run.pending_wft
                .as_ref()
                .map(|w| wire::PendingWorkflowTaskInfo {
                    state: if w.started_event_id.is_some() {
                        wire::pending_workflow_task_state::STARTED
                    } else {
                        wire::pending_workflow_task_state::SCHEDULED
                    },
                    scheduled_time: Some(wire::ms_to_timestamp(w.scheduled_time_ms)),
                    original_scheduled_time: Some(wire::ms_to_timestamp(
                        w.original_scheduled_time_ms,
                    )),
                    started_time: w.started_time_ms.map(wire::ms_to_timestamp),
                    attempt: w.attempt,
                });

        TemporalReply::ok_proto(&wire::DescribeWorkflowExecutionResponse {
            workflow_execution_info: Some(info),
            pending_activities,
            pending_workflow_task,
        })
    }

    fn http_signal(&mut self, body: &[u8], now_ms: u64, cmds: &mut Vec<Cmd>) -> HttpResponse {
        let Ok(req) = wire::SignalWorkflowExecutionRequest::decode(body) else {
            return TemporalReply::err(TemporalError::invalid_argument(
                "invalid SignalWorkflowExecutionRequest protobuf",
            ));
        };
        let Some(run) = self.current.as_mut() else {
            return TemporalReply::err(TemporalError::not_found("workflow execution not found"));
        };
        if let Some(exec) = &req.workflow_execution
            && !exec.run_id.is_empty()
            && exec.run_id != run.run_id
        {
            return TemporalReply::err(TemporalError::not_found("workflow run not found"));
        }
        if wire::workflow_execution_status::is_closed(run.status) {
            return TemporalReply::err(TemporalError::not_found(
                "workflow execution already closed",
            ));
        }
        if let Err(e) = run.append_event(
            wire::event_type::WORKFLOW_EXECUTION_SIGNALED,
            now_ms,
            wire::history_event::Attributes::WorkflowExecutionSignaledEventAttributes(
                wire::WorkflowExecutionSignaledEventAttributes {
                    signal_name: req.signal_name,
                    input: req.input,
                    identity: req.identity,
                    header: req.header,
                    external_workflow_execution: None,
                    request_id: req.request_id,
                },
            ),
        ) {
            return TemporalReply::err(e);
        }
        run.ensure_workflow_task_scheduled(now_ms, cmds);
        TemporalReply::ok_proto(&wire::SignalWorkflowExecutionResponse {})
    }

    fn http_request_cancel(
        &mut self,
        body: &[u8],
        now_ms: u64,
        cmds: &mut Vec<Cmd>,
    ) -> HttpResponse {
        let Ok(req) = wire::RequestCancelWorkflowExecutionRequest::decode(body) else {
            return TemporalReply::err(TemporalError::invalid_argument(
                "invalid RequestCancelWorkflowExecutionRequest protobuf",
            ));
        };
        let Some(run) = self.current.as_mut() else {
            return TemporalReply::err(TemporalError::not_found("workflow execution not found"));
        };
        if wire::workflow_execution_status::is_closed(run.status) {
            return TemporalReply::err(TemporalError::not_found(
                "workflow execution already closed",
            ));
        }
        if let Err(e) = run.append_event(
            wire::event_type::WORKFLOW_EXECUTION_CANCEL_REQUESTED,
            now_ms,
            wire::history_event::Attributes::WorkflowExecutionCancelRequestedEventAttributes(
                wire::WorkflowExecutionCancelRequestedEventAttributes {
                    cause: req.reason,
                    external_initiated_event_id: 0,
                    external_workflow_execution: None,
                    identity: req.identity,
                },
            ),
        ) {
            return TemporalReply::err(e);
        }
        run.ensure_workflow_task_scheduled(now_ms, cmds);
        TemporalReply::ok_proto(&wire::RequestCancelWorkflowExecutionResponse {})
    }

    fn http_terminate(&mut self, body: &[u8], now_ms: u64, cmds: &mut Vec<Cmd>) -> HttpResponse {
        let Ok(req) = wire::TerminateWorkflowExecutionRequest::decode(body) else {
            return TemporalReply::err(TemporalError::invalid_argument(
                "invalid TerminateWorkflowExecutionRequest protobuf",
            ));
        };
        let Some(run) = self.current.as_mut() else {
            return TemporalReply::err(TemporalError::not_found("workflow execution not found"));
        };
        if wire::workflow_execution_status::is_closed(run.status) {
            return TemporalReply::err(TemporalError::not_found(
                "workflow execution already closed",
            ));
        }
        run.close_run(
            wire::workflow_execution_status::TERMINATED,
            now_ms,
            wire::event_type::WORKFLOW_EXECUTION_TERMINATED,
            wire::history_event::Attributes::WorkflowExecutionTerminatedEventAttributes(
                wire::WorkflowExecutionTerminatedEventAttributes {
                    reason: req.reason,
                    details: req.details,
                    identity: req.identity,
                },
            ),
            None,
            cmds,
        );
        self.record_closed_summary();
        TemporalReply::ok_proto(&wire::TerminateWorkflowExecutionResponse {})
    }

    fn http_start_workflow_task(
        &mut self,
        body: &[u8],
        now_ms: u64,
        cmds: &mut Vec<Cmd>,
    ) -> HttpResponse {
        let Ok(req) = serde_json::from_slice::<StartWorkflowTaskReq>(body) else {
            return TemporalReply::err(TemporalError::invalid_argument(
                "invalid StartWorkflowTaskReq",
            ));
        };
        let Some(run) = self.current.as_mut() else {
            return TemporalReply::err(TemporalError::not_found("workflow execution not found"));
        };
        if run.run_id != req.run_id || wire::workflow_execution_status::is_closed(run.status) {
            return TemporalReply::err(TemporalError::not_found("stale workflow task"));
        }
        let Some(wft) = run.pending_wft.as_ref() else {
            return TemporalReply::err(TemporalError::not_found("no pending workflow task"));
        };
        if wft.scheduled_event_id != req.scheduled_event_id || wft.started_event_id.is_some() {
            return TemporalReply::err(TemporalError::not_found("workflow task already started"));
        }
        let scheduled_event_id = wft.scheduled_event_id;
        let attempt = wft.attempt;
        let scheduled_time_ms = wft.scheduled_time_ms;

        let started_event_id = match run.append_event(
            wire::event_type::WORKFLOW_TASK_STARTED,
            now_ms,
            wire::history_event::Attributes::WorkflowTaskStartedEventAttributes(
                wire::WorkflowTaskStartedEventAttributes {
                    scheduled_event_id,
                    identity: req.identity.clone(),
                    request_id: String::new(),
                    history_size_bytes: run.history_size_bytes as i64,
                },
            ),
        ) {
            Ok(id) => id,
            Err(e) => return TemporalReply::err(e),
        };

        if let Some(wft_mut) = run.pending_wft.as_mut() {
            wft_mut.started_event_id = Some(started_event_id);
            wft_mut.started_time_ms = Some(now_ms);
            wft_mut.identity = req.identity;
        }

        // Arm workflow task start-to-close timeout alarm.
        cmds.push(Cmd::set_alarm(
            now_ms.saturating_add(run.workflow_task_timeout_ms),
            format!("wft_timeout:{}:{started_event_id}", run.run_id),
        ));

        let token = TaskToken {
            namespace: run.namespace.clone(),
            workflow_id: run.workflow_id.clone(),
            run_id: run.run_id.clone(),
            scheduled_event_id,
            started_event_id,
            attempt,
            kind: TaskTokenKind::Workflow,
        };

        let events: Vec<wire::HistoryEvent> = run
            .history_events
            .iter()
            .filter_map(|b| wire::HistoryEvent::decode(b.as_slice()).ok())
            .collect();

        let resp = wire::PollWorkflowTaskQueueResponse {
            task_token: token.encode(),
            workflow_execution: Some(wire::WorkflowExecution {
                workflow_id: run.workflow_id.clone(),
                run_id: run.run_id.clone(),
            }),
            workflow_type: Some(wire::WorkflowType {
                name: run.workflow_type.clone(),
            }),
            previous_started_event_id: run.last_completed_wft_started_event_id,
            started_event_id,
            attempt,
            backlog_count_hint: req.backlog_count_hint,
            history: Some(wire::History { events }),
            next_page_token: Vec::new(),
            workflow_execution_task_queue: Some(wire::TaskQueue {
                name: run.task_queue.clone(),
                kind: wire::task_queue_kind::NORMAL,
                normal_name: String::new(),
            }),
            scheduled_time: Some(wire::ms_to_timestamp(scheduled_time_ms)),
            started_time: Some(wire::ms_to_timestamp(now_ms)),
        };
        TemporalReply::ok_proto(&resp)
    }

    fn http_respond_wft_completed(
        &mut self,
        body: &[u8],
        now_ms: u64,
        cmds: &mut Vec<Cmd>,
    ) -> HttpResponse {
        let Ok(req) = wire::RespondWorkflowTaskCompletedRequest::decode(body) else {
            return TemporalReply::err(TemporalError::invalid_argument(
                "invalid RespondWorkflowTaskCompletedRequest protobuf",
            ));
        };
        let token = match TaskToken::decode(&req.task_token) {
            Ok(t) if t.kind == TaskTokenKind::Workflow => t,
            Ok(_) => {
                return TemporalReply::err(TemporalError::invalid_argument(
                    "expected workflow task token",
                ));
            }
            Err(e) => return TemporalReply::err(e),
        };
        let Some(run) = self.current.as_mut() else {
            return TemporalReply::err(TemporalError::not_found("workflow execution not found"));
        };
        if run.run_id != token.run_id || wire::workflow_execution_status::is_closed(run.status) {
            return TemporalReply::err(TemporalError::not_found("workflow task not active"));
        }
        let Some(wft) = run.pending_wft.as_ref() else {
            return TemporalReply::err(TemporalError::not_found("no pending workflow task"));
        };
        if wft.scheduled_event_id != token.scheduled_event_id
            || wft.started_event_id != Some(token.started_event_id)
        {
            return TemporalReply::err(TemporalError::not_found("stale workflow task token"));
        }

        // Check if new events arrived AFTER this WFT started (e.g., concurrent signal/timer/activity).
        let events_arrived_during_wft = (run.next_event_id - 1) > token.started_event_id;

        run.pending_wft = None;
        run.last_completed_wft_started_event_id = token.started_event_id;
        cmds.push(Cmd::cancel_alarm(format!(
            "wft_timeout:{}:{}",
            run.run_id, token.started_event_id
        )));

        let wft_completed_event_id = match run.append_event(
            wire::event_type::WORKFLOW_TASK_COMPLETED,
            now_ms,
            wire::history_event::Attributes::WorkflowTaskCompletedEventAttributes(
                wire::WorkflowTaskCompletedEventAttributes {
                    scheduled_event_id: token.scheduled_event_id,
                    started_event_id: token.started_event_id,
                    identity: req.identity.clone(),
                    binary_checksum: req.binary_checksum,
                },
            ),
        ) {
            Ok(id) => id,
            Err(e) => return TemporalReply::err(e),
        };

        let mut closed = false;
        for cmd in req.commands {
            if closed {
                break;
            }
            if let Err(e) = run.apply_command(
                cmd,
                wft_completed_event_id,
                &req.identity,
                now_ms,
                cmds,
                &mut closed,
            ) {
                return TemporalReply::err(e);
            }
        }

        if closed {
            self.record_closed_summary();
        } else if events_arrived_during_wft || req.force_create_new_workflow_task {
            run.ensure_workflow_task_scheduled(now_ms, cmds);
        }

        TemporalReply::ok_proto(&wire::RespondWorkflowTaskCompletedResponse {
            workflow_task: None,
            activity_tasks: Vec::new(),
        })
    }

    fn http_respond_wft_failed(
        &mut self,
        body: &[u8],
        now_ms: u64,
        cmds: &mut Vec<Cmd>,
    ) -> HttpResponse {
        let Ok(req) = wire::RespondWorkflowTaskFailedRequest::decode(body) else {
            return TemporalReply::err(TemporalError::invalid_argument(
                "invalid RespondWorkflowTaskFailedRequest protobuf",
            ));
        };
        let token = match TaskToken::decode(&req.task_token) {
            Ok(t) if t.kind == TaskTokenKind::Workflow => t,
            _ => {
                return TemporalReply::err(TemporalError::invalid_argument(
                    "invalid workflow task token",
                ));
            }
        };
        let Some(run) = self.current.as_mut() else {
            return TemporalReply::err(TemporalError::not_found("workflow execution not found"));
        };
        if run.run_id != token.run_id || wire::workflow_execution_status::is_closed(run.status) {
            return TemporalReply::err(TemporalError::not_found("workflow task not active"));
        }
        let Some(wft) = run.pending_wft.take() else {
            return TemporalReply::err(TemporalError::not_found("no pending workflow task"));
        };
        if wft.scheduled_event_id != token.scheduled_event_id
            || wft.started_event_id != Some(token.started_event_id)
        {
            run.pending_wft = Some(wft);
            return TemporalReply::err(TemporalError::not_found("stale workflow task token"));
        }
        let _ = run.append_event(
            wire::event_type::WORKFLOW_TASK_FAILED,
            now_ms,
            wire::history_event::Attributes::WorkflowTaskFailedEventAttributes(
                wire::WorkflowTaskFailedEventAttributes {
                    scheduled_event_id: token.scheduled_event_id,
                    started_event_id: token.started_event_id,
                    cause: req.cause,
                    failure: req.failure,
                    identity: req.identity,
                },
            ),
        );
        // Re-schedule workflow task with incremented attempt.
        run.schedule_workflow_task(now_ms, wft.attempt + 1, cmds);
        TemporalReply::ok_proto(&wire::RespondWorkflowTaskFailedResponse {})
    }

    fn http_start_activity_task(
        &mut self,
        body: &[u8],
        now_ms: u64,
        cmds: &mut Vec<Cmd>,
    ) -> HttpResponse {
        let Ok(req) = serde_json::from_slice::<StartActivityTaskReq>(body) else {
            return TemporalReply::err(TemporalError::invalid_argument(
                "invalid StartActivityTaskReq",
            ));
        };
        let Some(run) = self.current.as_mut() else {
            return TemporalReply::err(TemporalError::not_found("workflow execution not found"));
        };
        if run.run_id != req.run_id || wire::workflow_execution_status::is_closed(run.status) {
            return TemporalReply::err(TemporalError::not_found("stale activity task"));
        }
        let Some(act) = run.pending_activities.get_mut(&req.scheduled_event_id) else {
            return TemporalReply::err(TemporalError::not_found("activity already completed"));
        };
        if act.attempt != req.attempt || act.started_time_ms.is_some() {
            return TemporalReply::err(TemporalError::not_found("stale activity attempt"));
        }

        act.started_time_ms = Some(now_ms);
        act.identity = req.identity;

        // Arm StartToCloseTimeout alarm.
        cmds.push(Cmd::set_alarm(
            now_ms.saturating_add(act.start_to_close_ms),
            format!(
                "act_timeout:{}:{}:{}",
                run.run_id, act.scheduled_event_id, act.attempt
            ),
        ));
        // Arm HeartbeatTimeout alarm if configured.
        if let Some(hb_timeout) = act.heartbeat_timeout_ms {
            act.last_heartbeat_time_ms = Some(now_ms);
            cmds.push(Cmd::set_alarm(
                now_ms.saturating_add(hb_timeout),
                format!(
                    "act_hb:{}:{}:{}:{now_ms}",
                    run.run_id, act.scheduled_event_id, act.attempt
                ),
            ));
        }

        let token = TaskToken {
            namespace: run.namespace.clone(),
            workflow_id: run.workflow_id.clone(),
            run_id: run.run_id.clone(),
            scheduled_event_id: act.scheduled_event_id,
            started_event_id: 0, // Assigned transiently on activity completion/failure.
            attempt: act.attempt,
            kind: TaskTokenKind::Activity,
        };

        let resp = wire::PollActivityTaskQueueResponse {
            task_token: token.encode(),
            workflow_namespace: run.namespace.clone(),
            workflow_type: Some(wire::WorkflowType {
                name: run.workflow_type.clone(),
            }),
            workflow_execution: Some(wire::WorkflowExecution {
                workflow_id: run.workflow_id.clone(),
                run_id: run.run_id.clone(),
            }),
            activity_type: Some(wire::ActivityType {
                name: act.activity_type.clone(),
            }),
            activity_id: act.activity_id.clone(),
            header: act
                .header_proto
                .as_deref()
                .and_then(|b| wire::Header::decode(b).ok()),
            input: act
                .input_proto
                .as_deref()
                .and_then(|b| wire::Payloads::decode(b).ok()),
            heartbeat_details: act
                .last_heartbeat_proto
                .as_deref()
                .and_then(|b| wire::Payloads::decode(b).ok()),
            scheduled_time: Some(wire::ms_to_timestamp(act.scheduled_time_ms)),
            current_attempt_scheduled_time: Some(wire::ms_to_timestamp(
                act.current_attempt_scheduled_ms,
            )),
            started_time: Some(wire::ms_to_timestamp(now_ms)),
            attempt: act.attempt,
            schedule_to_close_timeout: act.schedule_to_close_ms.map(wire::ms_to_duration),
            start_to_close_timeout: Some(wire::ms_to_duration(act.start_to_close_ms)),
            heartbeat_timeout: act.heartbeat_timeout_ms.map(wire::ms_to_duration),
            retry_policy: act
                .retry_policy_proto
                .as_deref()
                .and_then(|b| wire::RetryPolicy::decode(b).ok()),
        };
        TemporalReply::ok_proto(&resp)
    }

    fn http_respond_act_completed(
        &mut self,
        body: &[u8],
        now_ms: u64,
        cmds: &mut Vec<Cmd>,
    ) -> HttpResponse {
        let Ok(req) = wire::RespondActivityTaskCompletedRequest::decode(body) else {
            return TemporalReply::err(TemporalError::invalid_argument(
                "invalid RespondActivityTaskCompletedRequest protobuf",
            ));
        };
        let token = match TaskToken::decode(&req.task_token) {
            Ok(t) if t.kind == TaskTokenKind::Activity => t,
            _ => {
                return TemporalReply::err(TemporalError::invalid_argument(
                    "invalid activity task token",
                ));
            }
        };
        let Some(run) = self.current.as_mut() else {
            return TemporalReply::err(TemporalError::not_found("workflow execution not found"));
        };
        if run.run_id != token.run_id || wire::workflow_execution_status::is_closed(run.status) {
            return TemporalReply::err(TemporalError::not_found("activity task not active"));
        }
        let Some(act) = run.pending_activities.get(&token.scheduled_event_id) else {
            return TemporalReply::err(TemporalError::not_found("activity task not found"));
        };
        if act.attempt != token.attempt || act.started_time_ms.is_none() {
            return TemporalReply::err(TemporalError::not_found("stale activity task token"));
        }
        let act = run
            .pending_activities
            .remove(&token.scheduled_event_id)
            .unwrap();
        cmds.push(Cmd::cancel_alarm(format!(
            "act_timeout:{}:{}:{}",
            run.run_id, act.scheduled_event_id, act.attempt
        )));
        if let Some(hb_ms) = act.last_heartbeat_time_ms {
            cmds.push(Cmd::cancel_alarm(format!(
                "act_hb:{}:{}:{}:{hb_ms}",
                run.run_id, act.scheduled_event_id, act.attempt
            )));
        }
        let identity = if req.identity.is_empty() {
            act.identity
        } else {
            req.identity
        };
        let started_id = match run.append_event(
            wire::event_type::ACTIVITY_TASK_STARTED,
            act.started_time_ms.unwrap_or(now_ms),
            wire::history_event::Attributes::ActivityTaskStartedEventAttributes(
                wire::ActivityTaskStartedEventAttributes {
                    scheduled_event_id: act.scheduled_event_id,
                    identity: identity.clone(),
                    request_id: String::new(),
                    attempt: act.attempt,
                    last_failure: act
                        .last_failure_proto
                        .as_deref()
                        .and_then(|b| wire::Failure::decode(b).ok()),
                },
            ),
        ) {
            Ok(id) => id,
            Err(e) => return TemporalReply::err(e),
        };
        if let Err(e) = run.append_event(
            wire::event_type::ACTIVITY_TASK_COMPLETED,
            now_ms,
            wire::history_event::Attributes::ActivityTaskCompletedEventAttributes(
                wire::ActivityTaskCompletedEventAttributes {
                    result: req.result,
                    scheduled_event_id: act.scheduled_event_id,
                    started_event_id: started_id,
                    identity,
                },
            ),
        ) {
            return TemporalReply::err(e);
        }
        run.ensure_workflow_task_scheduled(now_ms, cmds);
        TemporalReply::ok_proto(&wire::RespondActivityTaskCompletedResponse {})
    }

    fn http_respond_act_failed(
        &mut self,
        body: &[u8],
        now_ms: u64,
        cmds: &mut Vec<Cmd>,
    ) -> HttpResponse {
        let Ok(req) = wire::RespondActivityTaskFailedRequest::decode(body) else {
            return TemporalReply::err(TemporalError::invalid_argument(
                "invalid RespondActivityTaskFailedRequest protobuf",
            ));
        };
        let token = match TaskToken::decode(&req.task_token) {
            Ok(t) if t.kind == TaskTokenKind::Activity => t,
            _ => {
                return TemporalReply::err(TemporalError::invalid_argument(
                    "invalid activity task token",
                ));
            }
        };
        let Some(run) = self.current.as_mut() else {
            return TemporalReply::err(TemporalError::not_found("workflow execution not found"));
        };
        if run.run_id != token.run_id || wire::workflow_execution_status::is_closed(run.status) {
            return TemporalReply::err(TemporalError::not_found("activity task not active"));
        }
        let Some(act) = run.pending_activities.get(&token.scheduled_event_id) else {
            return TemporalReply::err(TemporalError::not_found("activity task not found"));
        };
        if act.attempt != token.attempt || act.started_time_ms.is_none() {
            return TemporalReply::err(TemporalError::not_found("stale activity task token"));
        }

        let failure = req.failure.unwrap_or_else(|| wire::Failure {
            message: "activity failed".into(),
            ..Default::default()
        });
        let retry_policy = act
            .retry_policy_proto
            .as_deref()
            .and_then(|b| wire::RetryPolicy::decode(b).ok());

        if let Some(delay_ms) = compute_activity_retry_delay_ms(
            &failure,
            retry_policy.as_ref(),
            act.attempt,
            act.scheduled_time_ms,
            act.schedule_to_close_ms,
            now_ms,
        ) {
            cmds.push(Cmd::cancel_alarm(format!(
                "act_timeout:{}:{}:{}",
                run.run_id, act.scheduled_event_id, act.attempt
            )));
            if let Some(hb_ms) = act.last_heartbeat_time_ms {
                cmds.push(Cmd::cancel_alarm(format!(
                    "act_hb:{}:{}:{}:{hb_ms}",
                    run.run_id, act.scheduled_event_id, act.attempt
                )));
            }
            let act_mut = run
                .pending_activities
                .get_mut(&token.scheduled_event_id)
                .unwrap();
            act_mut.attempt += 1;
            act_mut.started_time_ms = None;
            act_mut.last_failure_proto = Some(failure.encode_to_vec());
            if let Some(hb) = req.last_heartbeat_details {
                act_mut.last_heartbeat_proto = Some(hb.encode_to_vec());
            }
            let fire_at = now_ms.saturating_add(delay_ms);
            act_mut.next_retry_at_ms = Some(fire_at);
            cmds.push(Cmd::set_alarm(
                fire_at,
                format!(
                    "act_retry:{}:{}:{}",
                    run.run_id, act_mut.scheduled_event_id, act_mut.attempt
                ),
            ));
            return TemporalReply::ok_proto(&wire::RespondActivityTaskFailedResponse {
                failures: Vec::new(),
            });
        }

        // Terminal failure: emit transient ActivityTaskStarted + ActivityTaskFailed.
        let retry_state = terminal_retry_state(&failure, retry_policy.as_ref(), act.attempt);
        let act = run
            .pending_activities
            .remove(&token.scheduled_event_id)
            .unwrap();
        cmds.push(Cmd::cancel_alarm(format!(
            "act_timeout:{}:{}:{}",
            run.run_id, act.scheduled_event_id, act.attempt
        )));
        if let Some(hb_ms) = act.last_heartbeat_time_ms {
            cmds.push(Cmd::cancel_alarm(format!(
                "act_hb:{}:{}:{}:{hb_ms}",
                run.run_id, act.scheduled_event_id, act.attempt
            )));
        }
        let identity = if req.identity.is_empty() {
            act.identity
        } else {
            req.identity
        };
        let started_id = match run.append_event(
            wire::event_type::ACTIVITY_TASK_STARTED,
            act.started_time_ms.unwrap_or(now_ms),
            wire::history_event::Attributes::ActivityTaskStartedEventAttributes(
                wire::ActivityTaskStartedEventAttributes {
                    scheduled_event_id: act.scheduled_event_id,
                    identity: identity.clone(),
                    request_id: String::new(),
                    attempt: act.attempt,
                    last_failure: act
                        .last_failure_proto
                        .as_deref()
                        .and_then(|b| wire::Failure::decode(b).ok()),
                },
            ),
        ) {
            Ok(id) => id,
            Err(e) => return TemporalReply::err(e),
        };
        if let Err(e) = run.append_event(
            wire::event_type::ACTIVITY_TASK_FAILED,
            now_ms,
            wire::history_event::Attributes::ActivityTaskFailedEventAttributes(
                wire::ActivityTaskFailedEventAttributes {
                    failure: Some(failure),
                    scheduled_event_id: act.scheduled_event_id,
                    started_event_id: started_id,
                    identity,
                    retry_state,
                },
            ),
        ) {
            return TemporalReply::err(e);
        }
        run.ensure_workflow_task_scheduled(now_ms, cmds);
        TemporalReply::ok_proto(&wire::RespondActivityTaskFailedResponse {
            failures: Vec::new(),
        })
    }

    fn http_heartbeat_activity(
        &mut self,
        body: &[u8],
        now_ms: u64,
        cmds: &mut Vec<Cmd>,
    ) -> HttpResponse {
        let Ok(req) = wire::RecordActivityTaskHeartbeatRequest::decode(body) else {
            return TemporalReply::err(TemporalError::invalid_argument(
                "invalid RecordActivityTaskHeartbeatRequest protobuf",
            ));
        };
        let token = match TaskToken::decode(&req.task_token) {
            Ok(t) if t.kind == TaskTokenKind::Activity => t,
            _ => {
                return TemporalReply::err(TemporalError::invalid_argument(
                    "invalid activity task token",
                ));
            }
        };
        let Some(run) = self.current.as_mut() else {
            return TemporalReply::err(TemporalError::not_found("workflow execution not found"));
        };
        if run.run_id != token.run_id || wire::workflow_execution_status::is_closed(run.status) {
            return TemporalReply::err(TemporalError::not_found("activity task not active"));
        }
        let Some(act) = run.pending_activities.get_mut(&token.scheduled_event_id) else {
            return TemporalReply::err(TemporalError::not_found("activity task not found"));
        };
        if act.attempt != token.attempt || act.started_time_ms.is_none() {
            return TemporalReply::err(TemporalError::not_found("stale activity task token"));
        }
        if let Some(details) = req.details {
            act.last_heartbeat_proto = Some(details.encode_to_vec());
        }
        act.last_heartbeat_time_ms = Some(now_ms);
        if let Some(hb_timeout) = act.heartbeat_timeout_ms {
            cmds.push(Cmd::set_alarm(
                now_ms.saturating_add(hb_timeout),
                format!(
                    "act_hb:{}:{}:{}:{now_ms}",
                    run.run_id, act.scheduled_event_id, act.attempt
                ),
            ));
        }
        TemporalReply::ok_proto(&wire::RecordActivityTaskHeartbeatResponse {
            cancel_requested: act.cancel_requested_event_id.is_some(),
        })
    }

    fn record_closed_summary(&mut self) {
        if let Some(run) = &self.current
            && wire::workflow_execution_status::is_closed(run.status)
        {
            self.closed_runs.insert(
                run.run_id.clone(),
                ClosedRunSummary {
                    run_id: run.run_id.clone(),
                    status: run.status,
                    start_request_id: run.start_request_id.clone(),
                    closed_at_ms: run.close_time_ms.unwrap_or(0),
                },
            );
        }
    }
}

impl WorkflowRunState {
    fn append_event(
        &mut self,
        event_type: i32,
        now_ms: u64,
        attributes: wire::history_event::Attributes,
    ) -> Result<i64, TemporalError> {
        if self.history_events.len() >= MAX_HISTORY_EVENTS {
            return Err(TemporalError::resource_exhausted(format!(
                "workflow history exceeded {MAX_HISTORY_EVENTS} events"
            )));
        }
        let event_id = self.next_event_id;
        let ev = wire::HistoryEvent {
            event_id,
            event_time: Some(wire::ms_to_timestamp(now_ms)),
            event_type,
            version: 0,
            task_id: event_id,
            attributes: Some(attributes),
        };
        let encoded = ev.encode_to_vec();
        if self.history_size_bytes.saturating_add(encoded.len()) > MAX_HISTORY_BYTES {
            return Err(TemporalError::resource_exhausted(format!(
                "workflow history exceeded {MAX_HISTORY_BYTES} bytes"
            )));
        }
        self.history_size_bytes += encoded.len();
        self.history_events.push(encoded);
        self.next_event_id += 1;
        Ok(event_id)
    }

    fn ensure_workflow_task_scheduled(&mut self, now_ms: u64, cmds: &mut Vec<Cmd>) {
        if wire::workflow_execution_status::is_closed(self.status) || self.pending_wft.is_some() {
            return;
        }
        self.schedule_workflow_task(now_ms, 1, cmds);
    }

    fn schedule_workflow_task(&mut self, now_ms: u64, attempt: i32, cmds: &mut Vec<Cmd>) {
        let Ok(sched_id) = self.append_event(
            wire::event_type::WORKFLOW_TASK_SCHEDULED,
            now_ms,
            wire::history_event::Attributes::WorkflowTaskScheduledEventAttributes(
                wire::WorkflowTaskScheduledEventAttributes {
                    task_queue: Some(wire::TaskQueue {
                        name: self.task_queue.clone(),
                        kind: wire::task_queue_kind::NORMAL,
                        normal_name: String::new(),
                    }),
                    start_to_close_timeout: Some(wire::ms_to_duration(
                        self.workflow_task_timeout_ms,
                    )),
                    attempt,
                },
            ),
        ) else {
            return;
        };
        self.pending_wft = Some(PendingWorkflowTask {
            scheduled_event_id: sched_id,
            started_event_id: None,
            attempt,
            scheduled_time_ms: now_ms,
            original_scheduled_time_ms: now_ms,
            started_time_ms: None,
            identity: String::new(),
        });
        let msg = TemporalActorMsg::EnqueueWorkflowTask {
            task: QueuedWorkflowTask {
                namespace: self.namespace.clone(),
                workflow_id: self.workflow_id.clone(),
                run_id: self.run_id.clone(),
                scheduled_event_id: sched_id,
            },
        };
        if let Ok(payload) = serde_json::to_vec(&msg) {
            cmds.push(Cmd::send_do(
                task_queue_key(&self.namespace, &self.task_queue),
                payload,
            ));
        }
    }

    fn enqueue_activity_task(
        &self,
        task_queue: &str,
        scheduled_event_id: i64,
        attempt: i32,
        cmds: &mut Vec<Cmd>,
    ) {
        let msg = TemporalActorMsg::EnqueueActivityTask {
            task: QueuedActivityTask {
                namespace: self.namespace.clone(),
                workflow_id: self.workflow_id.clone(),
                run_id: self.run_id.clone(),
                scheduled_event_id,
                attempt,
            },
        };
        if let Ok(payload) = serde_json::to_vec(&msg) {
            cmds.push(Cmd::send_do(
                task_queue_key(&self.namespace, task_queue),
                payload,
            ));
        }
    }

    fn handle_activity_timeout(
        &mut self,
        scheduled_event_id: i64,
        attempt: i32,
        timeout_type: i32,
        fired_at_ms: u64,
        cmds: &mut Vec<Cmd>,
    ) {
        let Some(act) = self.pending_activities.get(&scheduled_event_id) else {
            return;
        };
        if act.attempt != attempt || act.started_time_ms.is_none() {
            return;
        }
        let failure = wire::Failure {
            message: "activity timed out".into(),
            source: "AlakirTemporal".into(),
            failure_info: Some(wire::failure::FailureInfo::TimeoutFailureInfo(
                wire::TimeoutFailureInfo {
                    timeout_type,
                    last_heartbeat_details: act
                        .last_heartbeat_proto
                        .as_deref()
                        .and_then(|b| wire::Payloads::decode(b).ok()),
                },
            )),
            ..Default::default()
        };
        let retry_policy = act
            .retry_policy_proto
            .as_deref()
            .and_then(|b| wire::RetryPolicy::decode(b).ok());

        if let Some(delay_ms) = compute_activity_retry_delay_ms(
            &failure,
            retry_policy.as_ref(),
            act.attempt,
            act.scheduled_time_ms,
            act.schedule_to_close_ms,
            fired_at_ms,
        ) {
            let act_mut = self
                .pending_activities
                .get_mut(&scheduled_event_id)
                .unwrap();
            act_mut.attempt += 1;
            act_mut.started_time_ms = None;
            act_mut.last_failure_proto = Some(failure.encode_to_vec());
            let fire_at = fired_at_ms.saturating_add(delay_ms);
            act_mut.next_retry_at_ms = Some(fire_at);
            cmds.push(Cmd::set_alarm(
                fire_at,
                format!(
                    "act_retry:{}:{}:{}",
                    self.run_id, act_mut.scheduled_event_id, act_mut.attempt
                ),
            ));
            return;
        }

        let act = self.pending_activities.remove(&scheduled_event_id).unwrap();
        let started_id = self
            .append_event(
                wire::event_type::ACTIVITY_TASK_STARTED,
                act.started_time_ms.unwrap_or(fired_at_ms),
                wire::history_event::Attributes::ActivityTaskStartedEventAttributes(
                    wire::ActivityTaskStartedEventAttributes {
                        scheduled_event_id: act.scheduled_event_id,
                        identity: act.identity,
                        request_id: String::new(),
                        attempt: act.attempt,
                        last_failure: act
                            .last_failure_proto
                            .as_deref()
                            .and_then(|b| wire::Failure::decode(b).ok()),
                    },
                ),
            )
            .unwrap_or(0);
        let _ = self.append_event(
            wire::event_type::ACTIVITY_TASK_TIMED_OUT,
            fired_at_ms,
            wire::history_event::Attributes::ActivityTaskTimedOutEventAttributes(
                wire::ActivityTaskTimedOutEventAttributes {
                    failure: Some(failure),
                    scheduled_event_id: act.scheduled_event_id,
                    started_event_id: started_id,
                    retry_state: wire::retry_state::TIMEOUT,
                },
            ),
        );
        self.ensure_workflow_task_scheduled(fired_at_ms, cmds);
    }

    fn apply_command(
        &mut self,
        cmd: wire::Command,
        wft_completed_event_id: i64,
        identity: &str,
        now_ms: u64,
        cmds: &mut Vec<Cmd>,
        closed: &mut bool,
    ) -> Result<(), TemporalError> {
        let Some(attrs) = cmd.attributes else {
            return Ok(());
        };
        match attrs {
            wire::command::Attributes::ScheduleActivityTaskCommandAttributes(a) => {
                let tq_name = a
                    .task_queue
                    .as_ref()
                    .map(|q| q.canonical_name().to_string())
                    .filter(|s| !s.is_empty())
                    .unwrap_or_else(|| self.task_queue.clone());
                let act_type = a
                    .activity_type
                    .as_ref()
                    .map(|t| t.name.clone())
                    .unwrap_or_default();
                let start_to_close_ms = wire::duration_to_ms(a.start_to_close_timeout.as_ref())
                    .or_else(|| wire::duration_to_ms(a.schedule_to_close_timeout.as_ref()))
                    .filter(|&ms| ms > 0)
                    .unwrap_or(DEFAULT_ACTIVITY_START_TO_CLOSE_MS);
                let schedule_to_close_ms =
                    wire::duration_to_ms(a.schedule_to_close_timeout.as_ref()).filter(|&ms| ms > 0);
                let heartbeat_timeout_ms =
                    wire::duration_to_ms(a.heartbeat_timeout.as_ref()).filter(|&ms| ms > 0);

                let header_proto = a.header.as_ref().map(|h| h.encode_to_vec());
                let input_proto = a.input.as_ref().map(|i| i.encode_to_vec());
                let retry_policy_proto = a.retry_policy.as_ref().map(|r| r.encode_to_vec());
                let activity_id = a.activity_id.clone();

                let sched_id = self.append_event(
                    wire::event_type::ACTIVITY_TASK_SCHEDULED,
                    now_ms,
                    wire::history_event::Attributes::ActivityTaskScheduledEventAttributes(
                        wire::ActivityTaskScheduledEventAttributes {
                            activity_id: a.activity_id,
                            activity_type: a.activity_type,
                            task_queue: Some(wire::TaskQueue {
                                name: tq_name.clone(),
                                kind: wire::task_queue_kind::NORMAL,
                                normal_name: String::new(),
                            }),
                            header: a.header,
                            input: a.input,
                            schedule_to_close_timeout: a.schedule_to_close_timeout,
                            schedule_to_start_timeout: a.schedule_to_start_timeout,
                            start_to_close_timeout: a.start_to_close_timeout,
                            heartbeat_timeout: a.heartbeat_timeout,
                            workflow_task_completed_event_id: wft_completed_event_id,
                            retry_policy: a.retry_policy,
                        },
                    ),
                )?;

                self.pending_activities.insert(
                    sched_id,
                    PendingActivity {
                        scheduled_event_id: sched_id,
                        activity_id,
                        activity_type: act_type,
                        task_queue: tq_name.clone(),
                        header_proto,
                        input_proto,
                        retry_policy_proto,
                        scheduled_time_ms: now_ms,
                        current_attempt_scheduled_ms: now_ms,
                        started_time_ms: None,
                        schedule_to_close_ms,
                        start_to_close_ms,
                        heartbeat_timeout_ms,
                        attempt: 1,
                        identity: String::new(),
                        last_failure_proto: None,
                        last_heartbeat_proto: None,
                        last_heartbeat_time_ms: None,
                        cancel_requested_event_id: None,
                        next_retry_at_ms: None,
                    },
                );
                self.enqueue_activity_task(&tq_name, sched_id, 1, cmds);
            }
            wire::command::Attributes::RequestCancelActivityTaskCommandAttributes(a) => {
                let req_id = self.append_event(
                    wire::event_type::ACTIVITY_TASK_CANCEL_REQUESTED,
                    now_ms,
                    wire::history_event::Attributes::ActivityTaskCancelRequestedEventAttributes(
                        wire::ActivityTaskCancelRequestedEventAttributes {
                            scheduled_event_id: a.scheduled_event_id,
                            workflow_task_completed_event_id: wft_completed_event_id,
                        },
                    ),
                )?;
                if let Some(act) = self.pending_activities.get_mut(&a.scheduled_event_id) {
                    act.cancel_requested_event_id = Some(req_id);
                    // If not yet started, cancel immediately.
                    if act.started_time_ms.is_none() {
                        self.pending_activities.remove(&a.scheduled_event_id);
                        self.append_event(
                            wire::event_type::ACTIVITY_TASK_CANCELED,
                            now_ms,
                            wire::history_event::Attributes::ActivityTaskCanceledEventAttributes(
                                wire::ActivityTaskCanceledEventAttributes {
                                    details: None,
                                    latest_cancel_requested_event_id: req_id,
                                    scheduled_event_id: a.scheduled_event_id,
                                    started_event_id: 0,
                                    identity: identity.to_string(),
                                },
                            ),
                        )?;
                        self.ensure_workflow_task_scheduled(now_ms, cmds);
                    }
                }
            }
            wire::command::Attributes::StartTimerCommandAttributes(a) => {
                let timeout_ms =
                    wire::duration_to_ms(a.start_to_fire_timeout.as_ref()).unwrap_or(0);
                let timer_id = a.timer_id.clone();
                let started_id = self.append_event(
                    wire::event_type::TIMER_STARTED,
                    now_ms,
                    wire::history_event::Attributes::TimerStartedEventAttributes(
                        wire::TimerStartedEventAttributes {
                            timer_id: a.timer_id,
                            start_to_fire_timeout: a.start_to_fire_timeout,
                            workflow_task_completed_event_id: wft_completed_event_id,
                        },
                    ),
                )?;
                let fire_at_ms = now_ms.saturating_add(timeout_ms);
                self.pending_timers.insert(
                    timer_id.clone(),
                    PendingTimer {
                        timer_id: timer_id.clone(),
                        started_event_id: started_id,
                        fire_at_ms,
                    },
                );
                cmds.push(Cmd::set_alarm(
                    fire_at_ms,
                    format!("timer:{}:{started_id}:{timer_id}", self.run_id),
                ));
            }
            wire::command::Attributes::CancelTimerCommandAttributes(a) => {
                if let Some(timer) = self.pending_timers.remove(&a.timer_id) {
                    cmds.push(Cmd::cancel_alarm(format!(
                        "timer:{}:{}:{}",
                        self.run_id, timer.started_event_id, timer.timer_id
                    )));
                    self.append_event(
                        wire::event_type::TIMER_CANCELED,
                        now_ms,
                        wire::history_event::Attributes::TimerCanceledEventAttributes(
                            wire::TimerCanceledEventAttributes {
                                timer_id: timer.timer_id,
                                started_event_id: timer.started_event_id,
                                workflow_task_completed_event_id: wft_completed_event_id,
                                identity: identity.to_string(),
                            },
                        ),
                    )?;
                }
            }
            wire::command::Attributes::StartChildWorkflowExecutionCommandAttributes(a) => {
                let child_ns = if a.namespace.is_empty() {
                    self.namespace.clone()
                } else {
                    a.namespace.clone()
                };
                let child_wf_id = a.workflow_id.clone();
                let child_wf_type = a
                    .workflow_type
                    .as_ref()
                    .map(|t| t.name.clone())
                    .unwrap_or_default();
                let child_tq = a.task_queue.clone().unwrap_or_else(|| wire::TaskQueue {
                    name: self.task_queue.clone(),
                    kind: wire::task_queue_kind::NORMAL,
                    normal_name: String::new(),
                });

                let start_req = wire::StartWorkflowExecutionRequest {
                    namespace: child_ns.clone(),
                    workflow_id: child_wf_id.clone(),
                    workflow_type: a.workflow_type.clone(),
                    task_queue: Some(child_tq.clone()),
                    input: a.input.clone(),
                    workflow_execution_timeout: a.workflow_execution_timeout,
                    workflow_run_timeout: a.workflow_run_timeout,
                    workflow_task_timeout: a.workflow_task_timeout,
                    identity: format!("parent:{}", self.workflow_id),
                    request_id: format!("child:{}:{}", self.run_id, self.next_event_id),
                    workflow_id_reuse_policy: a.workflow_id_reuse_policy,
                    retry_policy: a.retry_policy.clone(),
                    cron_schedule: a.cron_schedule.clone(),
                    memo: a.memo.clone(),
                    search_attributes: a.search_attributes.clone(),
                    header: a.header.clone(),
                    workflow_id_conflict_policy: wire::workflow_id_conflict_policy::FAIL,
                };

                let init_id = self.append_event(
                    wire::event_type::START_CHILD_WORKFLOW_EXECUTION_INITIATED,
                    now_ms,
                    wire::history_event::Attributes::StartChildWorkflowExecutionInitiatedEventAttributes(
                        wire::StartChildWorkflowExecutionInitiatedEventAttributes {
                            namespace: child_ns.clone(),
                            workflow_id: child_wf_id.clone(),
                            workflow_type: a.workflow_type,
                            task_queue: Some(child_tq),
                            input: a.input,
                            workflow_execution_timeout: a.workflow_execution_timeout,
                            workflow_run_timeout: a.workflow_run_timeout,
                            workflow_task_timeout: a.workflow_task_timeout,
                            parent_close_policy: a.parent_close_policy,
                            control: a.control,
                            workflow_task_completed_event_id: wft_completed_event_id,
                            workflow_id_reuse_policy: a.workflow_id_reuse_policy,
                            retry_policy: a.retry_policy,
                            cron_schedule: a.cron_schedule,
                            header: a.header,
                            memo: a.memo,
                            search_attributes: a.search_attributes,
                        },
                    ),
                )?;

                self.pending_children.insert(
                    init_id,
                    PendingChild {
                        initiated_event_id: init_id,
                        started_event_id: None,
                        namespace: child_ns.clone(),
                        workflow_id: child_wf_id.clone(),
                        run_id: None,
                        workflow_type: child_wf_type,
                    },
                );

                let msg = TemporalActorMsg::StartChildWorkflow {
                    now_ms,
                    parent_namespace: self.namespace.clone(),
                    parent_workflow_id: self.workflow_id.clone(),
                    parent_run_id: self.run_id.clone(),
                    parent_initiated_event_id: init_id,
                    start_req_proto: start_req.encode_to_vec(),
                };
                if let Ok(payload) = serde_json::to_vec(&msg) {
                    cmds.push(Cmd::send_do(workflow_key(&child_ns, &child_wf_id), payload));
                }
            }
            wire::command::Attributes::SignalExternalWorkflowExecutionCommandAttributes(a) => {
                let target_ns = if a.namespace.is_empty() {
                    self.namespace.clone()
                } else {
                    a.namespace.clone()
                };
                let target_wf_id = a
                    .execution
                    .as_ref()
                    .map(|e| e.workflow_id.clone())
                    .unwrap_or_default();
                let target_run_id = a
                    .execution
                    .as_ref()
                    .map(|e| e.run_id.clone())
                    .unwrap_or_default();
                let input_proto = a.input.as_ref().map(|i| i.encode_to_vec());
                let sig_name = a.signal_name.clone();

                let init_id = self.append_event(
                    wire::event_type::SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED,
                    now_ms,
                    wire::history_event::Attributes::SignalExternalWorkflowExecutionInitiatedEventAttributes(
                        wire::SignalExternalWorkflowExecutionInitiatedEventAttributes {
                            workflow_task_completed_event_id: wft_completed_event_id,
                            namespace: target_ns.clone(),
                            workflow_execution: a.execution,
                            signal_name: a.signal_name,
                            input: a.input,
                            control: a.control,
                            child_workflow_only: a.child_workflow_only,
                            header: a.header,
                        },
                    ),
                )?;

                if !target_wf_id.is_empty() {
                    let msg = TemporalActorMsg::SignalExternalWorkflow {
                        now_ms,
                        source_namespace: self.namespace.clone(),
                        source_workflow_id: self.workflow_id.clone(),
                        source_run_id: self.run_id.clone(),
                        source_initiated_event_id: init_id,
                        target_run_id,
                        signal_name: sig_name,
                        input_proto,
                    };
                    if let Ok(payload) = serde_json::to_vec(&msg) {
                        cmds.push(Cmd::send_do(
                            workflow_key(&target_ns, &target_wf_id),
                            payload,
                        ));
                    }
                }
            }
            wire::command::Attributes::CompleteWorkflowExecutionCommandAttributes(a) => {
                let payload_proto = a.result.as_ref().map(|r| r.encode_to_vec());
                self.close_run(
                    wire::workflow_execution_status::COMPLETED,
                    now_ms,
                    wire::event_type::WORKFLOW_EXECUTION_COMPLETED,
                    wire::history_event::Attributes::WorkflowExecutionCompletedEventAttributes(
                        wire::WorkflowExecutionCompletedEventAttributes {
                            result: a.result,
                            workflow_task_completed_event_id: wft_completed_event_id,
                        },
                    ),
                    payload_proto,
                    cmds,
                );
                *closed = true;
            }
            wire::command::Attributes::FailWorkflowExecutionCommandAttributes(a) => {
                let payload_proto = a.failure.as_ref().map(|f| f.encode_to_vec());
                self.close_run(
                    wire::workflow_execution_status::FAILED,
                    now_ms,
                    wire::event_type::WORKFLOW_EXECUTION_FAILED,
                    wire::history_event::Attributes::WorkflowExecutionFailedEventAttributes(
                        wire::WorkflowExecutionFailedEventAttributes {
                            failure: a.failure,
                            retry_state: wire::retry_state::RETRY_POLICY_NOT_SET,
                            workflow_task_completed_event_id: wft_completed_event_id,
                        },
                    ),
                    payload_proto,
                    cmds,
                );
                *closed = true;
            }
            wire::command::Attributes::CancelWorkflowExecutionCommandAttributes(a) => {
                let payload_proto = a.details.as_ref().map(|d| d.encode_to_vec());
                self.close_run(
                    wire::workflow_execution_status::CANCELED,
                    now_ms,
                    wire::event_type::WORKFLOW_EXECUTION_CANCELED,
                    wire::history_event::Attributes::WorkflowExecutionCanceledEventAttributes(
                        wire::WorkflowExecutionCanceledEventAttributes {
                            workflow_task_completed_event_id: wft_completed_event_id,
                            details: a.details,
                        },
                    ),
                    payload_proto,
                    cmds,
                );
                *closed = true;
            }
        }
        Ok(())
    }

    fn close_run(
        &mut self,
        status: i32,
        now_ms: u64,
        event_type: i32,
        attrs: wire::history_event::Attributes,
        child_payload_proto: Option<Vec<u8>>,
        cmds: &mut Vec<Cmd>,
    ) {
        self.status = status;
        self.close_time_ms = Some(now_ms);
        if let Some(wft) = self.pending_wft.take()
            && let Some(sid) = wft.started_event_id
        {
            cmds.push(Cmd::cancel_alarm(format!(
                "wft_timeout:{}:{sid}",
                self.run_id
            )));
        }
        for act in self.pending_activities.values() {
            cmds.push(Cmd::cancel_alarm(format!(
                "act_timeout:{}:{}:{}",
                self.run_id, act.scheduled_event_id, act.attempt
            )));
            cmds.push(Cmd::cancel_alarm(format!(
                "act_retry:{}:{}:{}",
                self.run_id, act.scheduled_event_id, act.attempt
            )));
            if let Some(hb_ms) = act.last_heartbeat_time_ms {
                cmds.push(Cmd::cancel_alarm(format!(
                    "act_hb:{}:{}:{}:{hb_ms}",
                    self.run_id, act.scheduled_event_id, act.attempt
                )));
            }
        }
        for timer in self.pending_timers.values() {
            cmds.push(Cmd::cancel_alarm(format!(
                "timer:{}:{}:{}",
                self.run_id, timer.started_event_id, timer.timer_id
            )));
        }
        if self.workflow_execution_timeout_ms.is_some() || self.workflow_run_timeout_ms.is_some() {
            cmds.push(Cmd::cancel_alarm(format!("wf_timeout:{}", self.run_id)));
        }
        self.pending_activities.clear();
        self.pending_timers.clear();
        let _ = self.append_event(event_type, now_ms, attrs);

        // Notify parent workflow if this run was started as a child workflow.
        if let Some(parent) = &self.parent {
            let msg = TemporalActorMsg::ChildWorkflowClosed {
                now_ms,
                parent_run_id: parent.run_id.clone(),
                initiated_event_id: parent.initiated_event_id,
                child_namespace: self.namespace.clone(),
                child_workflow_id: self.workflow_id.clone(),
                child_run_id: self.run_id.clone(),
                child_workflow_type: self.workflow_type.clone(),
                status,
                payload_proto: child_payload_proto,
            };
            if let Ok(payload) = serde_json::to_vec(&msg) {
                cmds.push(Cmd::send_do(
                    workflow_key(&parent.namespace, &parent.workflow_id),
                    payload,
                ));
            }
        }

        // Notify owning Schedule DO so `SKIP` overlap policy clears.
        if let Some(sched) = &self.schedule {
            let msg = TemporalActorMsg::ScheduledWorkflowClosed {
                now_ms,
                workflow_id: self.workflow_id.clone(),
                run_id: self.run_id.clone(),
                status,
            };
            if let Ok(payload) = serde_json::to_vec(&msg) {
                cmds.push(Cmd::send_do(
                    schedule_key(&sched.namespace, &sched.schedule_id),
                    payload,
                ));
            }
        }
    }
}

/// Evaluate Temporal's server-side activity retry policy.
/// Returns `Some(delay_ms)` if the activity should be retried, or `None` if terminal.
pub fn compute_activity_retry_delay_ms(
    failure: &wire::Failure,
    policy: Option<&wire::RetryPolicy>,
    attempt: i32,
    scheduled_time_ms: u64,
    schedule_to_close_ms: Option<u64>,
    now_ms: u64,
) -> Option<u64> {
    let mut explicit_next_delay_ms: Option<u64> = None;
    if let Some(wire::failure::FailureInfo::ApplicationFailureInfo(app)) = &failure.failure_info {
        if app.non_retryable {
            return None;
        }
        if let Some(p) = policy
            && p.non_retryable_error_types.iter().any(|t| t == &app.r#type)
        {
            return None;
        }
        explicit_next_delay_ms =
            wire::duration_to_ms(app.next_retry_delay.as_ref()).filter(|&ms| ms > 0);
    }

    let max_attempts = policy.map(|p| p.maximum_attempts).unwrap_or(0);
    if max_attempts > 0 && attempt >= max_attempts {
        return None;
    }

    let delay_ms = if let Some(d) = explicit_next_delay_ms {
        d
    } else {
        let initial_ms = policy
            .and_then(|p| wire::duration_to_ms(p.initial_interval.as_ref()))
            .filter(|&ms| ms > 0)
            .unwrap_or(DEFAULT_RETRY_INITIAL_MS);
        let coeff = policy
            .map(|p| p.backoff_coefficient)
            .filter(|&c| c >= 1.0)
            .unwrap_or(DEFAULT_RETRY_BACKOFF);
        let max_ms = policy
            .and_then(|p| wire::duration_to_ms(p.maximum_interval.as_ref()))
            .filter(|&ms| ms > 0)
            .unwrap_or_else(|| initial_ms.saturating_mul(100));
        let exp = (attempt.saturating_sub(1)).min(30);
        let raw = (initial_ms as f64) * coeff.powi(exp);
        (raw.min(max_ms as f64).max(1.0)) as u64
    };

    if let Some(stc) = schedule_to_close_ms
        && now_ms.saturating_add(delay_ms) >= scheduled_time_ms.saturating_add(stc)
    {
        return None;
    }
    Some(delay_ms)
}

fn terminal_retry_state(
    failure: &wire::Failure,
    policy: Option<&wire::RetryPolicy>,
    attempt: i32,
) -> i32 {
    if let Some(wire::failure::FailureInfo::ApplicationFailureInfo(app)) = &failure.failure_info {
        if app.non_retryable {
            return wire::retry_state::NON_RETRYABLE_FAILURE;
        }
        if let Some(p) = policy
            && p.non_retryable_error_types.iter().any(|t| t == &app.r#type)
        {
            return wire::retry_state::NON_RETRYABLE_FAILURE;
        }
    }
    if let Some(p) = policy
        && p.maximum_attempts > 0
        && attempt >= p.maximum_attempts
    {
        return wire::retry_state::MAXIMUM_ATTEMPTS_REACHED;
    }
    wire::retry_state::TIMEOUT
}

fn timestamp_to_ms(ts: Option<&prost_types::Timestamp>) -> u64 {
    let Some(t) = ts else { return 0 };
    if t.seconds < 0 {
        return 0;
    }
    (t.seconds as u64)
        .saturating_mul(1000)
        .saturating_add((t.nanos.max(0) as u64) / 1_000_000)
}

fn decode_payloads_preview(payloads: Option<&wire::Payloads>) -> Option<serde_json::Value> {
    let list = &payloads?.payloads;
    if list.is_empty() {
        return None;
    }
    let decoded: Vec<serde_json::Value> = list
        .iter()
        .map(|p| {
            if let Ok(v) = serde_json::from_slice::<serde_json::Value>(&p.data) {
                v
            } else if let Ok(s) = std::str::from_utf8(&p.data) {
                serde_json::Value::String(s.to_string())
            } else {
                serde_json::Value::String(format!("<{} bytes>", p.data.len()))
            }
        })
        .collect();
    if decoded.len() == 1 {
        Some(decoded.into_iter().next().unwrap())
    } else {
        Some(serde_json::Value::Array(decoded))
    }
}

fn format_failure_preview(f: Option<&wire::Failure>) -> Option<serde_json::Value> {
    let f = f?;
    let mut obj = serde_json::Map::new();
    if !f.message.is_empty() {
        obj.insert(
            "message".into(),
            serde_json::Value::String(f.message.clone()),
        );
    }
    if let Some(info) = &f.failure_info {
        match info {
            wire::failure::FailureInfo::ApplicationFailureInfo(a) => {
                obj.insert("type".into(), serde_json::Value::String(a.r#type.clone()));
                obj.insert(
                    "non_retryable".into(),
                    serde_json::Value::Bool(a.non_retryable),
                );
                if let Some(d) = decode_payloads_preview(a.details.as_ref()) {
                    obj.insert("details".into(), d);
                }
            }
            wire::failure::FailureInfo::TimeoutFailureInfo(t) => {
                obj.insert("timeout_type".into(), serde_json::json!(t.timeout_type));
            }
            wire::failure::FailureInfo::ActivityFailureInfo(a) => {
                obj.insert(
                    "activity_type".into(),
                    serde_json::Value::String(
                        a.activity_type
                            .as_ref()
                            .map(|t| t.name.clone())
                            .unwrap_or_default(),
                    ),
                );
            }
            _ => {}
        }
    }
    if let Some(cause) = f
        .cause
        .as_deref()
        .and_then(|c| format_failure_preview(Some(c)))
    {
        obj.insert("cause".into(), cause);
    }
    Some(serde_json::Value::Object(obj))
}

fn format_history_event_view(ev: &wire::HistoryEvent, wf_start_ms: u64) -> serde_json::Value {
    let time_ms = timestamp_to_ms(ev.event_time.as_ref());
    let elapsed_ms = time_ms.saturating_sub(wf_start_ms);
    let etype = wire::event_type::name(ev.event_type);

    let mut category = "workflow";
    let mut label = String::new();
    let mut detail = String::new();
    let mut link_id: Option<i64> = None;
    let mut payload: Option<serde_json::Value> = None;
    let mut child_key: Option<String> = None;

    if let Some(attrs) = &ev.attributes {
        match attrs {
            wire::history_event::Attributes::WorkflowExecutionStartedEventAttributes(a) => {
                category = "workflow";
                label = a
                    .workflow_type
                    .as_ref()
                    .map(|t| t.name.clone())
                    .unwrap_or_default();
                detail = format!(
                    "queue={}",
                    a.task_queue.as_ref().map(|q| q.name.as_str()).unwrap_or("")
                );
                link_id = Some(ev.event_id);
                payload = decode_payloads_preview(a.input.as_ref());
            }
            wire::history_event::Attributes::WorkflowExecutionCompletedEventAttributes(a) => {
                category = "workflow";
                label = "Completed".into();
                link_id = Some(1);
                payload = decode_payloads_preview(a.result.as_ref());
            }
            wire::history_event::Attributes::WorkflowExecutionFailedEventAttributes(a) => {
                category = "workflow";
                label = "Failed".into();
                detail = a
                    .failure
                    .as_ref()
                    .map(|f| f.message.clone())
                    .unwrap_or_default();
                link_id = Some(1);
                payload = format_failure_preview(a.failure.as_ref());
            }
            wire::history_event::Attributes::WorkflowExecutionCanceledEventAttributes(a) => {
                category = "workflow";
                label = "Canceled".into();
                link_id = Some(1);
                payload = decode_payloads_preview(a.details.as_ref());
            }
            wire::history_event::Attributes::WorkflowExecutionTerminatedEventAttributes(a) => {
                category = "workflow";
                label = "Terminated".into();
                detail = a.reason.clone();
                link_id = Some(1);
                payload = decode_payloads_preview(a.details.as_ref());
            }
            wire::history_event::Attributes::WorkflowExecutionTimedOutEventAttributes(_) => {
                category = "workflow";
                label = "TimedOut".into();
                link_id = Some(1);
            }
            wire::history_event::Attributes::WorkflowTaskScheduledEventAttributes(a) => {
                category = "wft";
                label = "WorkflowTask".into();
                detail = format!("attempt {}", a.attempt);
                link_id = Some(ev.event_id);
            }
            wire::history_event::Attributes::WorkflowTaskStartedEventAttributes(a) => {
                category = "wft";
                label = "WorkflowTask".into();
                detail = a.identity.clone();
                link_id = Some(a.scheduled_event_id);
            }
            wire::history_event::Attributes::WorkflowTaskCompletedEventAttributes(a) => {
                category = "wft";
                label = "WorkflowTask".into();
                detail = a.identity.clone();
                link_id = Some(a.scheduled_event_id);
            }
            wire::history_event::Attributes::WorkflowTaskFailedEventAttributes(a) => {
                category = "wft";
                label = "WorkflowTask".into();
                detail = a
                    .failure
                    .as_ref()
                    .map(|f| f.message.clone())
                    .unwrap_or_default();
                link_id = Some(a.scheduled_event_id);
                payload = format_failure_preview(a.failure.as_ref());
            }
            wire::history_event::Attributes::WorkflowTaskTimedOutEventAttributes(a) => {
                category = "wft";
                label = "WorkflowTask".into();
                detail = "timed out".into();
                link_id = Some(a.scheduled_event_id);
            }
            wire::history_event::Attributes::ActivityTaskScheduledEventAttributes(a) => {
                category = "activity";
                label = a
                    .activity_type
                    .as_ref()
                    .map(|t| t.name.clone())
                    .unwrap_or_else(|| a.activity_id.clone());
                let timeout = wire::duration_to_ms(a.start_to_close_timeout.as_ref())
                    .map(|ms| format!("timeout {ms}ms"))
                    .unwrap_or_default();
                detail = format!("id={} {timeout}", a.activity_id).trim().to_string();
                link_id = Some(ev.event_id);
                payload = decode_payloads_preview(a.input.as_ref());
            }
            wire::history_event::Attributes::ActivityTaskStartedEventAttributes(a) => {
                category = "activity";
                label = format!("attempt {}", a.attempt);
                detail = a.identity.clone();
                link_id = Some(a.scheduled_event_id);
                payload = format_failure_preview(a.last_failure.as_ref());
            }
            wire::history_event::Attributes::ActivityTaskCompletedEventAttributes(a) => {
                category = "activity";
                label = "Completed".into();
                detail = a.identity.clone();
                link_id = Some(a.scheduled_event_id);
                payload = decode_payloads_preview(a.result.as_ref());
            }
            wire::history_event::Attributes::ActivityTaskFailedEventAttributes(a) => {
                category = "activity";
                label = "Failed".into();
                detail = a
                    .failure
                    .as_ref()
                    .map(|f| f.message.clone())
                    .unwrap_or_default();
                link_id = Some(a.scheduled_event_id);
                payload = format_failure_preview(a.failure.as_ref());
            }
            wire::history_event::Attributes::ActivityTaskTimedOutEventAttributes(a) => {
                category = "activity";
                label = "TimedOut".into();
                detail = "timed out".into();
                link_id = Some(a.scheduled_event_id);
                payload = format_failure_preview(a.failure.as_ref());
            }
            wire::history_event::Attributes::TimerStartedEventAttributes(a) => {
                category = "timer";
                let dur = wire::duration_to_ms(a.start_to_fire_timeout.as_ref()).unwrap_or(0);
                label = format!("Timer {}", a.timer_id);
                detail = format!("{dur} ms");
                link_id = Some(ev.event_id);
            }
            wire::history_event::Attributes::TimerFiredEventAttributes(a) => {
                category = "timer";
                label = format!("Timer {}", a.timer_id);
                detail = "fired".into();
                link_id = Some(a.started_event_id);
            }
            wire::history_event::Attributes::TimerCanceledEventAttributes(a) => {
                category = "timer";
                label = format!("Timer {}", a.timer_id);
                detail = "canceled".into();
                link_id = Some(a.started_event_id);
            }
            wire::history_event::Attributes::WorkflowExecutionSignaledEventAttributes(a) => {
                category = "signal";
                label = format!("Signal: {}", a.signal_name);
                detail = a.identity.clone();
                link_id = Some(ev.event_id);
                payload = decode_payloads_preview(a.input.as_ref());
            }
            wire::history_event::Attributes::StartChildWorkflowExecutionInitiatedEventAttributes(a) => {
                category = "child";
                label = a
                    .workflow_type
                    .as_ref()
                    .map(|t| t.name.clone())
                    .unwrap_or_else(|| a.workflow_id.clone());
                detail = a.workflow_id.clone();
                link_id = Some(ev.event_id);
                payload = decode_payloads_preview(a.input.as_ref());
                child_key = Some(format!("{}/{}", a.namespace, a.workflow_id));
            }
            wire::history_event::Attributes::ChildWorkflowExecutionStartedEventAttributes(a) => {
                category = "child";
                label = a
                    .workflow_type
                    .as_ref()
                    .map(|t| t.name.clone())
                    .unwrap_or_default();
                if let Some(ex) = &a.workflow_execution {
                    detail = format!("{} (run {})", ex.workflow_id, &ex.run_id[..ex.run_id.len().min(8)]);
                    child_key = Some(format!("{}/{}", a.namespace, ex.workflow_id));
                }
                link_id = Some(a.initiated_event_id);
            }
            wire::history_event::Attributes::ChildWorkflowExecutionCompletedEventAttributes(a) => {
                category = "child";
                label = "Child Completed".into();
                link_id = Some(a.initiated_event_id);
                payload = decode_payloads_preview(a.result.as_ref());
                if let Some(ex) = &a.workflow_execution {
                    child_key = Some(format!("{}/{}", a.namespace, ex.workflow_id));
                }
            }
            wire::history_event::Attributes::ChildWorkflowExecutionFailedEventAttributes(a) => {
                category = "child";
                label = "Child Failed".into();
                detail = a
                    .failure
                    .as_ref()
                    .map(|f| f.message.clone())
                    .unwrap_or_default();
                link_id = Some(a.initiated_event_id);
                payload = format_failure_preview(a.failure.as_ref());
                if let Some(ex) = &a.workflow_execution {
                    child_key = Some(format!("{}/{}", a.namespace, ex.workflow_id));
                }
            }
            _ => {}
        }
    }

    serde_json::json!({
        "event_id": ev.event_id,
        "time_ms": time_ms,
        "elapsed_ms": elapsed_ms,
        "type": etype,
        "category": category,
        "label": label,
        "detail": detail,
        "link_id": link_id,
        "payload": payload,
        "child_key": child_key,
    })
}
