//! Pure sans-IO `_temporal/Schedule/{ns}/{schedule_id}` Durable Object state machine.
//!
//! Replaces Temporal Schedules (`CreateSchedule`, `DescribeSchedule`, `UpdateSchedule`,
//! `DeleteSchedule`) using durable `Cmd::set_alarm` UTC cron ticks and `Cmd::send_do`
//! workflow launches with `SKIP` / `ALLOW_ALL` overlap policy enforcement.

use std::collections::BTreeMap;

use alakir_sdk::{Cmd, HttpRequest, HttpResponse};
use prost::Message;
use serde::{Deserialize, Serialize};

use crate::cron::CronExpr;
use crate::protocol::{TemporalActorMsg, TemporalError, TemporalReply, workflow_key};
use crate::wire;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ScheduleDoState {
    pub created: bool,
    pub deleted: bool,
    pub namespace: String,
    pub schedule_id: String,
    /// Encoded `wire::Schedule` protobuf bytes (lossless round-trip for `DescribeSchedule`).
    pub schedule_proto: Vec<u8>,
    pub memo_proto: Option<Vec<u8>>,
    pub search_attributes_proto: Option<Vec<u8>>,
    pub version: u64,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
    pub action_count: i64,
    pub overlap_skipped: i64,
    /// Active scheduled workflow IDs → run IDs (for `SKIP` overlap policy).
    pub running_workflows: BTreeMap<String, String>,
    /// Next scheduled UTC fire timestamp (ms) whose alarm tag is `"tick:<ms>:<version>"`.
    pub next_fire_ms: Option<u64>,
    pub invalid_schedule_error: String,
}

impl ScheduleDoState {
    pub fn handle_http(&mut self, req: HttpRequest, now_ms: u64) -> Vec<Cmd> {
        let mut cmds = Vec::new();
        let resp = match req.path.as_str() {
            "/create" => self.handle_create(&req.body, now_ms, &mut cmds),
            "/describe" => self.handle_describe(now_ms),
            "/update" => self.handle_update(&req.body, now_ms, &mut cmds),
            "/delete" => self.handle_delete(now_ms),
            _ => TemporalReply::err(TemporalError::invalid_argument(format!(
                "unknown schedule path: {}",
                req.path
            ))),
        };
        cmds.push(Cmd::reply_http(req.id, resp));
        cmds
    }

    pub fn handle_alarm(&mut self, tag: &str, fired_at_ms: u64) -> Vec<Cmd> {
        if !self.created || self.deleted {
            return Vec::new();
        }
        // Only process the currently armed alarm tag `"tick:<fire_ms>:<version>"`.
        let expected_tag = self
            .next_fire_ms
            .map(|ms| format!("tick:{ms}:{}", self.version));
        if expected_tag.as_deref() != Some(tag) {
            return Vec::new();
        }

        let Ok(schedule) = wire::Schedule::decode(self.schedule_proto.as_slice()) else {
            return Vec::new();
        };

        let mut cmds = Vec::new();
        let fire_ms = self.next_fire_ms.unwrap_or(fired_at_ms).max(fired_at_ms);

        // Always arm the next tick first so the schedule never stalls.
        self.arm_next_tick(&schedule, fire_ms, &mut cmds);

        let paused = schedule.state.as_ref().is_some_and(|s| s.paused);
        if paused {
            return cmds;
        }
        if let Some(st) = &schedule.state
            && st.limited_actions
            && st.remaining_actions <= 0
        {
            return cmds;
        }

        let overlap = schedule
            .policies
            .as_ref()
            .map(|p| p.overlap_policy)
            .filter(|&p| p != wire::schedule_overlap_policy::UNSPECIFIED)
            .unwrap_or(wire::schedule_overlap_policy::SKIP);

        if overlap == wire::schedule_overlap_policy::SKIP && !self.running_workflows.is_empty() {
            self.overlap_skipped += 1;
            return cmds;
        }

        let Some(wire::schedule_action::Action::StartWorkflow(info)) =
            schedule.action.as_ref().and_then(|a| a.action.as_ref())
        else {
            return cmds;
        };

        let keep_orig = schedule
            .policies
            .as_ref()
            .is_some_and(|p| p.keep_original_workflow_id);
        let base_id = if info.workflow_id.is_empty() {
            self.schedule_id.clone()
        } else {
            info.workflow_id.clone()
        };
        let wf_id = if keep_orig {
            base_id
        } else {
            format!("{base_id}-{}", wire::format_utc_rfc3339(fire_ms))
        };

        let start_req = wire::StartWorkflowExecutionRequest {
            namespace: self.namespace.clone(),
            workflow_id: wf_id.clone(),
            workflow_type: info.workflow_type.clone(),
            task_queue: info.task_queue.clone(),
            input: info.input.clone(),
            workflow_execution_timeout: info.workflow_execution_timeout,
            workflow_run_timeout: info.workflow_run_timeout,
            workflow_task_timeout: info.workflow_task_timeout,
            identity: format!("alakir-schedule:{}", self.schedule_id),
            request_id: format!("sched:{}:{fire_ms}", self.schedule_id),
            workflow_id_reuse_policy: if info.workflow_id_reuse_policy == 0 {
                wire::workflow_id_reuse_policy::ALLOW_DUPLICATE
            } else {
                info.workflow_id_reuse_policy
            },
            retry_policy: info.retry_policy.clone(),
            cron_schedule: String::new(),
            memo: info.memo.clone(),
            search_attributes: info.search_attributes.clone(),
            header: info.header.clone(),
            workflow_id_conflict_policy: wire::workflow_id_conflict_policy::FAIL,
        };

        self.action_count += 1;
        self.running_workflows.insert(wf_id.clone(), String::new());

        let msg = TemporalActorMsg::ScheduleStartWorkflow {
            now_ms: fire_ms,
            schedule_namespace: self.namespace.clone(),
            schedule_id: self.schedule_id.clone(),
            start_req_proto: start_req.encode_to_vec(),
        };
        if let Ok(payload) = serde_json::to_vec(&msg) {
            cmds.push(Cmd::send_do(workflow_key(&self.namespace, &wf_id), payload));
        }
        cmds
    }

    pub fn handle_actor(&mut self, msg: TemporalActorMsg) -> Vec<Cmd> {
        if let TemporalActorMsg::ScheduledWorkflowClosed { workflow_id, .. } = msg {
            self.running_workflows.remove(&workflow_id);
        }
        Vec::new()
    }

    pub fn handle_view(&self, now_ms: u64) -> HttpResponse {
        HttpResponse::json(
            200,
            &serde_json::json!({
                "created": self.created,
                "deleted": self.deleted,
                "namespace": self.namespace,
                "schedule_id": self.schedule_id,
                "version": self.version,
                "action_count": self.action_count,
                "overlap_skipped": self.overlap_skipped,
                "running_workflows": self.running_workflows.keys().collect::<Vec<_>>(),
                "next_fire_ms": self.next_fire_ms,
                "now_ms": now_ms,
            }),
        )
    }

    fn handle_create(&mut self, body: &[u8], now_ms: u64, cmds: &mut Vec<Cmd>) -> HttpResponse {
        let Ok(req) = wire::CreateScheduleRequest::decode(body) else {
            return TemporalReply::err(TemporalError::invalid_argument(
                "invalid CreateScheduleRequest protobuf",
            ));
        };
        if self.created && !self.deleted {
            return TemporalReply::err(TemporalError::schedule_already_exists(&req.schedule_id));
        }
        let Some(schedule) = req.schedule else {
            return TemporalReply::err(TemporalError::invalid_argument("schedule is required"));
        };
        if let Err(e) = validate_schedule_crons(&schedule) {
            return TemporalReply::err(TemporalError::invalid_argument(e));
        }

        self.created = true;
        self.deleted = false;
        self.namespace = req.namespace;
        self.schedule_id = req.schedule_id;
        self.schedule_proto = schedule.encode_to_vec();
        self.memo_proto = req.memo.map(|m| m.encode_to_vec());
        self.search_attributes_proto = req.search_attributes.map(|s| s.encode_to_vec());
        self.version = self.version.saturating_add(1).max(1);
        self.created_at_ms = now_ms;
        self.updated_at_ms = now_ms;
        self.invalid_schedule_error.clear();

        self.arm_next_tick(&schedule, now_ms, cmds);

        TemporalReply::ok_proto(&wire::CreateScheduleResponse {
            conflict_token: self.conflict_token(),
        })
    }

    fn handle_describe(&self, now_ms: u64) -> HttpResponse {
        if !self.created || self.deleted {
            return TemporalReply::err(TemporalError::not_found(format!(
                "Schedule {} not found",
                self.schedule_id
            )));
        }
        let schedule = wire::Schedule::decode(self.schedule_proto.as_slice()).ok();
        let future_action_times = schedule
            .as_ref()
            .map(|s| compute_future_times(s, now_ms, 5))
            .unwrap_or_default();
        let running_workflows = self
            .running_workflows
            .iter()
            .map(|(wf_id, run_id)| wire::WorkflowExecution {
                workflow_id: wf_id.clone(),
                run_id: run_id.clone(),
            })
            .collect();
        let resp = wire::DescribeScheduleResponse {
            schedule,
            info: Some(wire::ScheduleInfo {
                action_count: self.action_count,
                missed_catchup_window: 0,
                overlap_skipped: self.overlap_skipped,
                future_action_times,
                create_time: Some(wire::ms_to_timestamp(self.created_at_ms)),
                update_time: Some(wire::ms_to_timestamp(self.updated_at_ms)),
                invalid_schedule_error: self.invalid_schedule_error.clone(),
                running_workflows,
            }),
            memo: self
                .memo_proto
                .as_deref()
                .and_then(|b| wire::Memo::decode(b).ok()),
            search_attributes: self
                .search_attributes_proto
                .as_deref()
                .and_then(|b| wire::SearchAttributes::decode(b).ok()),
            conflict_token: self.conflict_token(),
        };
        TemporalReply::ok_proto(&resp)
    }

    fn handle_update(&mut self, body: &[u8], now_ms: u64, cmds: &mut Vec<Cmd>) -> HttpResponse {
        let Ok(req) = wire::UpdateScheduleRequest::decode(body) else {
            return TemporalReply::err(TemporalError::invalid_argument(
                "invalid UpdateScheduleRequest protobuf",
            ));
        };
        if !self.created || self.deleted {
            return TemporalReply::err(TemporalError::not_found(format!(
                "Schedule {} not found",
                req.schedule_id
            )));
        }
        if !req.conflict_token.is_empty() && req.conflict_token != self.conflict_token() {
            return TemporalReply::err(TemporalError::failed_precondition(
                "schedule conflict token mismatch",
            ));
        }
        let Some(schedule) = req.schedule else {
            return TemporalReply::err(TemporalError::invalid_argument("schedule is required"));
        };
        if let Err(e) = validate_schedule_crons(&schedule) {
            return TemporalReply::err(TemporalError::invalid_argument(e));
        }

        self.schedule_proto = schedule.encode_to_vec();
        if let Some(m) = req.memo {
            self.memo_proto = Some(m.encode_to_vec());
        }
        if let Some(sa) = req.search_attributes {
            self.search_attributes_proto = Some(sa.encode_to_vec());
        }
        self.version += 1;
        self.updated_at_ms = now_ms;
        self.arm_next_tick(&schedule, now_ms, cmds);
        TemporalReply::ok_proto(&wire::UpdateScheduleResponse {})
    }

    fn handle_delete(&mut self, now_ms: u64) -> HttpResponse {
        if !self.created || self.deleted {
            return TemporalReply::err(TemporalError::not_found(format!(
                "Schedule {} not found",
                self.schedule_id
            )));
        }
        self.deleted = true;
        self.next_fire_ms = None;
        self.updated_at_ms = now_ms;
        TemporalReply::ok_proto(&wire::DeleteScheduleResponse {})
    }

    fn conflict_token(&self) -> Vec<u8> {
        self.version.to_be_bytes().to_vec()
    }

    fn arm_next_tick(&mut self, schedule: &wire::Schedule, after_ms: u64, cmds: &mut Vec<Cmd>) {
        self.next_fire_ms = next_schedule_fire_ms(schedule, after_ms);
        if let Some(fire_ms) = self.next_fire_ms {
            cmds.push(Cmd::set_alarm(
                fire_ms,
                format!("tick:{fire_ms}:{}", self.version),
            ));
        }
    }
}

fn validate_schedule_crons(schedule: &wire::Schedule) -> Result<(), String> {
    if let Some(spec) = &schedule.spec {
        for expr in &spec.cron_string {
            CronExpr::parse(expr)?;
        }
    }
    Ok(())
}

fn next_schedule_fire_ms(schedule: &wire::Schedule, after_ms: u64) -> Option<u64> {
    let spec = schedule.spec.as_ref()?;
    let mut earliest: Option<u64> = None;
    for expr_str in &spec.cron_string {
        if let Ok(cron) = CronExpr::parse(expr_str)
            && let Some(t) = cron.next_fire_ms(after_ms)
        {
            earliest = Some(earliest.map_or(t, |cur| cur.min(t)));
        }
    }
    earliest
}

fn compute_future_times(
    schedule: &wire::Schedule,
    now_ms: u64,
    count: usize,
) -> Vec<prost_types::Timestamp> {
    let mut out = Vec::with_capacity(count);
    let mut cursor = now_ms;
    for _ in 0..count {
        let Some(next) = next_schedule_fire_ms(schedule, cursor) else {
            break;
        };
        out.push(wire::ms_to_timestamp(next));
        cursor = next;
    }
    out
}
