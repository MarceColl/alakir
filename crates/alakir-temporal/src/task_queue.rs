//! Pure sans-IO `_temporal/TaskQueue/{ns}/{queue}` Durable Object state machine.
//!
//! Stores pending workflow and activity tasks durably across shard failovers with
//! idempotent enqueue dedup so cross-shard `Cmd::send_do` retries never dispatch duplicates.

use std::collections::{BTreeSet, VecDeque};

use alakir_sdk::{Cmd, HttpRequest, HttpResponse};
use serde::{Deserialize, Serialize};

use crate::protocol::{
    PopActivityTaskResp, PopTaskReq, PopWorkflowTaskResp, QueuedActivityTask, QueuedWorkflowTask,
    TemporalActorMsg, TemporalError, TemporalReply,
};

const MAX_RECENT_DEDUP: usize = 4096;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TaskQueueState {
    pub workflow_tasks: VecDeque<QueuedWorkflowTask>,
    pub activity_tasks: VecDeque<QueuedActivityTask>,
    /// Bounded FIFO dedup set of recently enqueued task keys.
    pub seen_keys: BTreeSet<String>,
    pub seen_order: VecDeque<String>,
    pub total_wf_enqueued: u64,
    pub total_wf_popped: u64,
    pub total_act_enqueued: u64,
    pub total_act_popped: u64,
}

impl TaskQueueState {
    pub fn handle_http(&mut self, req: HttpRequest) -> Vec<Cmd> {
        let resp = match req.path.as_str() {
            "/pop_workflow" => {
                let _ = serde_json::from_slice::<PopTaskReq>(&req.body);
                let task = self.workflow_tasks.pop_front();
                if task.is_some() {
                    self.total_wf_popped += 1;
                }
                TemporalReply::ok_json(&PopWorkflowTaskResp {
                    task,
                    backlog_count: self.workflow_tasks.len() as i64,
                })
            }
            "/pop_activity" => {
                let _ = serde_json::from_slice::<PopTaskReq>(&req.body);
                let task = self.activity_tasks.pop_front();
                if task.is_some() {
                    self.total_act_popped += 1;
                }
                TemporalReply::ok_json(&PopActivityTaskResp {
                    task,
                    backlog_count: self.activity_tasks.len() as i64,
                })
            }
            _ => TemporalReply::err(TemporalError::invalid_argument(format!(
                "unknown task queue path: {}",
                req.path
            ))),
        };
        vec![Cmd::reply_http(req.id, resp)]
    }

    pub fn handle_actor(&mut self, msg: TemporalActorMsg) -> Vec<Cmd> {
        match msg {
            TemporalActorMsg::EnqueueWorkflowTask { task } => {
                let key = format!(
                    "w:{}/{}/{}/{}",
                    task.namespace, task.workflow_id, task.run_id, task.scheduled_event_id
                );
                if self.record_dedup(key) {
                    self.workflow_tasks.push_back(task);
                    self.total_wf_enqueued += 1;
                }
            }
            TemporalActorMsg::EnqueueActivityTask { task } => {
                let key = format!(
                    "a:{}/{}/{}/{}/{}",
                    task.namespace,
                    task.workflow_id,
                    task.run_id,
                    task.scheduled_event_id,
                    task.attempt
                );
                if self.record_dedup(key) {
                    self.activity_tasks.push_back(task);
                    self.total_act_enqueued += 1;
                }
            }
            _ => {}
        }
        Vec::new()
    }

    pub fn handle_view(&self, _req: HttpRequest) -> HttpResponse {
        HttpResponse::json(
            200,
            &serde_json::json!({
                "workflow_backlog": self.workflow_tasks.len(),
                "activity_backlog": self.activity_tasks.len(),
                "total_wf_enqueued": self.total_wf_enqueued,
                "total_wf_popped": self.total_wf_popped,
                "total_act_enqueued": self.total_act_enqueued,
                "total_act_popped": self.total_act_popped,
            }),
        )
    }

    fn record_dedup(&mut self, key: String) -> bool {
        if !self.seen_keys.insert(key.clone()) {
            return false;
        }
        self.seen_order.push_back(key);
        while self.seen_order.len() > MAX_RECENT_DEDUP {
            if let Some(old) = self.seen_order.pop_front() {
                self.seen_keys.remove(&old);
            }
        }
        true
    }
}
