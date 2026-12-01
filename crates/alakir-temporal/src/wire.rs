//! Curated `prost` protobuf wire types matching `go.temporal.io/api v1.62.11` byte-for-byte.
//!
//! Every tag number, oneof discriminant, and enum value is verified directly against
//! `go.temporal.io/api@v1.62.11` so official Go/TS/Python/Rust Temporal SDKs interoperate
//! over HTTP/2 gRPC without needing `protoc` in Nix builds.

use std::collections::BTreeMap;

use base64::Engine as _;
use prost::Message;
use prost_types::{Any, Duration, Timestamp};

// ---------------------------------------------------------------------------
// Timestamp & Duration helpers (deterministic, zero wall-clock calls)
// ---------------------------------------------------------------------------

pub fn ms_to_timestamp(ms: u64) -> Timestamp {
    Timestamp {
        seconds: (ms / 1000) as i64,
        nanos: ((ms % 1000) * 1_000_000) as i32,
    }
}

pub fn ms_to_duration(ms: u64) -> Duration {
    Duration {
        seconds: (ms / 1000) as i64,
        nanos: ((ms % 1000) * 1_000_000) as i32,
    }
}

pub fn duration_to_ms(d: Option<&Duration>) -> Option<u64> {
    let d = d?;
    if d.seconds < 0 || d.nanos < 0 {
        return Some(0);
    }
    let ms = (d.seconds as u64)
        .saturating_mul(1000)
        .saturating_add((d.nanos as u64) / 1_000_000);
    if ms == 0 && d.nanos > 0 {
        Some(1)
    } else {
        Some(ms)
    }
}

pub fn format_utc_rfc3339(ms: u64) -> String {
    let secs = (ms / 1000) as i64;
    let (year, month, day, hour, min, sec) = crate::cron::unix_secs_to_utc(secs);
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{min:02}:{sec:02}Z")
}

// ---------------------------------------------------------------------------
// Enums (temporal.api.enums.v1)
// ---------------------------------------------------------------------------

pub mod event_type {
    pub const UNSPECIFIED: i32 = 0;
    pub const WORKFLOW_EXECUTION_STARTED: i32 = 1;
    pub const WORKFLOW_EXECUTION_COMPLETED: i32 = 2;
    pub const WORKFLOW_EXECUTION_FAILED: i32 = 3;
    pub const WORKFLOW_EXECUTION_TIMED_OUT: i32 = 4;
    pub const WORKFLOW_TASK_SCHEDULED: i32 = 5;
    pub const WORKFLOW_TASK_STARTED: i32 = 6;
    pub const WORKFLOW_TASK_COMPLETED: i32 = 7;
    pub const WORKFLOW_TASK_TIMED_OUT: i32 = 8;
    pub const WORKFLOW_TASK_FAILED: i32 = 9;
    pub const ACTIVITY_TASK_SCHEDULED: i32 = 10;
    pub const ACTIVITY_TASK_STARTED: i32 = 11;
    pub const ACTIVITY_TASK_COMPLETED: i32 = 12;
    pub const ACTIVITY_TASK_FAILED: i32 = 13;
    pub const ACTIVITY_TASK_TIMED_OUT: i32 = 14;
    pub const ACTIVITY_TASK_CANCEL_REQUESTED: i32 = 15;
    pub const ACTIVITY_TASK_CANCELED: i32 = 16;
    pub const TIMER_STARTED: i32 = 17;
    pub const TIMER_FIRED: i32 = 18;
    pub const TIMER_CANCELED: i32 = 19;
    pub const WORKFLOW_EXECUTION_CANCEL_REQUESTED: i32 = 20;
    pub const WORKFLOW_EXECUTION_CANCELED: i32 = 21;
    pub const WORKFLOW_EXECUTION_SIGNALED: i32 = 26;
    pub const WORKFLOW_EXECUTION_TERMINATED: i32 = 27;
    pub const START_CHILD_WORKFLOW_EXECUTION_INITIATED: i32 = 29;
    pub const START_CHILD_WORKFLOW_EXECUTION_FAILED: i32 = 30;
    pub const CHILD_WORKFLOW_EXECUTION_STARTED: i32 = 31;
    pub const CHILD_WORKFLOW_EXECUTION_COMPLETED: i32 = 32;
    pub const CHILD_WORKFLOW_EXECUTION_FAILED: i32 = 33;
    pub const CHILD_WORKFLOW_EXECUTION_CANCELED: i32 = 34;
    pub const CHILD_WORKFLOW_EXECUTION_TIMED_OUT: i32 = 35;
    pub const CHILD_WORKFLOW_EXECUTION_TERMINATED: i32 = 36;
    pub const SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED: i32 = 37;
    pub const EXTERNAL_WORKFLOW_EXECUTION_SIGNALED: i32 = 39;

    pub fn name(t: i32) -> &'static str {
        match t {
            WORKFLOW_EXECUTION_STARTED => "WorkflowExecutionStarted",
            WORKFLOW_EXECUTION_COMPLETED => "WorkflowExecutionCompleted",
            WORKFLOW_EXECUTION_FAILED => "WorkflowExecutionFailed",
            WORKFLOW_EXECUTION_TIMED_OUT => "WorkflowExecutionTimedOut",
            WORKFLOW_TASK_SCHEDULED => "WorkflowTaskScheduled",
            WORKFLOW_TASK_STARTED => "WorkflowTaskStarted",
            WORKFLOW_TASK_COMPLETED => "WorkflowTaskCompleted",
            WORKFLOW_TASK_TIMED_OUT => "WorkflowTaskTimedOut",
            WORKFLOW_TASK_FAILED => "WorkflowTaskFailed",
            ACTIVITY_TASK_SCHEDULED => "ActivityTaskScheduled",
            ACTIVITY_TASK_STARTED => "ActivityTaskStarted",
            ACTIVITY_TASK_COMPLETED => "ActivityTaskCompleted",
            ACTIVITY_TASK_FAILED => "ActivityTaskFailed",
            ACTIVITY_TASK_TIMED_OUT => "ActivityTaskTimedOut",
            ACTIVITY_TASK_CANCEL_REQUESTED => "ActivityTaskCancelRequested",
            ACTIVITY_TASK_CANCELED => "ActivityTaskCanceled",
            TIMER_STARTED => "TimerStarted",
            TIMER_FIRED => "TimerFired",
            TIMER_CANCELED => "TimerCanceled",
            WORKFLOW_EXECUTION_CANCEL_REQUESTED => "WorkflowExecutionCancelRequested",
            WORKFLOW_EXECUTION_CANCELED => "WorkflowExecutionCanceled",
            WORKFLOW_EXECUTION_SIGNALED => "WorkflowExecutionSignaled",
            WORKFLOW_EXECUTION_TERMINATED => "WorkflowExecutionTerminated",
            START_CHILD_WORKFLOW_EXECUTION_INITIATED => "StartChildWorkflowExecutionInitiated",
            START_CHILD_WORKFLOW_EXECUTION_FAILED => "StartChildWorkflowExecutionFailed",
            CHILD_WORKFLOW_EXECUTION_STARTED => "ChildWorkflowExecutionStarted",
            CHILD_WORKFLOW_EXECUTION_COMPLETED => "ChildWorkflowExecutionCompleted",
            CHILD_WORKFLOW_EXECUTION_FAILED => "ChildWorkflowExecutionFailed",
            CHILD_WORKFLOW_EXECUTION_CANCELED => "ChildWorkflowExecutionCanceled",
            CHILD_WORKFLOW_EXECUTION_TIMED_OUT => "ChildWorkflowExecutionTimedOut",
            CHILD_WORKFLOW_EXECUTION_TERMINATED => "ChildWorkflowExecutionTerminated",
            SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED => {
                "SignalExternalWorkflowExecutionInitiated"
            }
            EXTERNAL_WORKFLOW_EXECUTION_SIGNALED => "ExternalWorkflowExecutionSignaled",
            _ => "Unknown",
        }
    }
}

pub mod command_type {
    pub const UNSPECIFIED: i32 = 0;
    pub const SCHEDULE_ACTIVITY_TASK: i32 = 1;
    pub const REQUEST_CANCEL_ACTIVITY_TASK: i32 = 2;
    pub const START_TIMER: i32 = 3;
    pub const COMPLETE_WORKFLOW_EXECUTION: i32 = 4;
    pub const FAIL_WORKFLOW_EXECUTION: i32 = 5;
    pub const CANCEL_TIMER: i32 = 6;
    pub const CANCEL_WORKFLOW_EXECUTION: i32 = 7;
    pub const START_CHILD_WORKFLOW_EXECUTION: i32 = 11;
    pub const SIGNAL_EXTERNAL_WORKFLOW_EXECUTION: i32 = 12;
}

pub mod workflow_id_reuse_policy {
    pub const UNSPECIFIED: i32 = 0;
    pub const ALLOW_DUPLICATE: i32 = 1;
    pub const ALLOW_DUPLICATE_FAILED_ONLY: i32 = 2;
    pub const REJECT_DUPLICATE: i32 = 3;
    pub const TERMINATE_IF_RUNNING: i32 = 4;
}

pub mod workflow_id_conflict_policy {
    pub const UNSPECIFIED: i32 = 0;
    pub const FAIL: i32 = 1;
    pub const USE_EXISTING: i32 = 2;
    pub const TERMINATE_EXISTING: i32 = 3;
}

pub mod workflow_execution_status {
    pub const UNSPECIFIED: i32 = 0;
    pub const RUNNING: i32 = 1;
    pub const COMPLETED: i32 = 2;
    pub const FAILED: i32 = 3;
    pub const CANCELED: i32 = 4;
    pub const TERMINATED: i32 = 5;
    pub const CONTINUED_AS_NEW: i32 = 6;
    pub const TIMED_OUT: i32 = 7;

    pub fn is_closed(s: i32) -> bool {
        matches!(
            s,
            COMPLETED | FAILED | CANCELED | TERMINATED | CONTINUED_AS_NEW | TIMED_OUT
        )
    }

    pub fn is_failed_like(s: i32) -> bool {
        matches!(s, FAILED | CANCELED | TERMINATED | TIMED_OUT)
    }

    pub fn name(s: i32) -> &'static str {
        match s {
            RUNNING => "Running",
            COMPLETED => "Completed",
            FAILED => "Failed",
            CANCELED => "Canceled",
            TERMINATED => "Terminated",
            CONTINUED_AS_NEW => "ContinuedAsNew",
            TIMED_OUT => "TimedOut",
            _ => "Unspecified",
        }
    }
}

pub mod history_event_filter_type {
    pub const UNSPECIFIED: i32 = 0;
    pub const ALL_EVENT: i32 = 1;
    pub const CLOSE_EVENT: i32 = 2;
}

pub mod timeout_type {
    pub const UNSPECIFIED: i32 = 0;
    pub const START_TO_CLOSE: i32 = 1;
    pub const SCHEDULE_TO_START: i32 = 2;
    pub const SCHEDULE_TO_CLOSE: i32 = 3;
    pub const HEARTBEAT: i32 = 4;
}

pub mod retry_state {
    pub const UNSPECIFIED: i32 = 0;
    pub const IN_PROGRESS: i32 = 1;
    pub const NON_RETRYABLE_FAILURE: i32 = 2;
    pub const TIMEOUT: i32 = 3;
    pub const MAXIMUM_ATTEMPTS_REACHED: i32 = 4;
    pub const RETRY_POLICY_NOT_SET: i32 = 5;
    pub const CANCEL_REQUESTED: i32 = 7;
}

pub mod task_queue_kind {
    pub const UNSPECIFIED: i32 = 0;
    pub const NORMAL: i32 = 1;
    pub const STICKY: i32 = 2;
}

pub mod schedule_overlap_policy {
    pub const UNSPECIFIED: i32 = 0;
    pub const SKIP: i32 = 1;
    pub const BUFFER_ONE: i32 = 2;
    pub const BUFFER_ALL: i32 = 3;
    pub const CANCEL_OTHER: i32 = 4;
    pub const TERMINATE_OTHER: i32 = 5;
    pub const ALLOW_ALL: i32 = 6;
}

pub mod namespace_state {
    pub const UNSPECIFIED: i32 = 0;
    pub const REGISTERED: i32 = 1;
    pub const DEPRECATED: i32 = 2;
    pub const DELETED: i32 = 3;
}

pub mod pending_activity_state {
    pub const SCHEDULED: i32 = 1;
    pub const STARTED: i32 = 2;
    pub const CANCEL_REQUESTED: i32 = 3;
}

pub mod pending_workflow_task_state {
    pub const SCHEDULED: i32 = 1;
    pub const STARTED: i32 = 2;
}

// ---------------------------------------------------------------------------
// google.rpc.Status + temporal.api.errordetails.v1 (for grpc-status-details-bin)
// ---------------------------------------------------------------------------

#[derive(Clone, PartialEq, Message)]
pub struct GoogleRpcStatus {
    #[prost(int32, tag = "1")]
    pub code: i32,
    #[prost(string, tag = "2")]
    pub message: String,
    #[prost(message, repeated, tag = "3")]
    pub details: Vec<Any>,
}

#[derive(Clone, PartialEq, Message)]
pub struct NamespaceAlreadyExistsFailure {}

#[derive(Clone, PartialEq, Message)]
pub struct NamespaceNotFoundFailure {
    #[prost(string, tag = "1")]
    pub namespace: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct WorkflowExecutionAlreadyStartedFailure {
    #[prost(string, tag = "1")]
    pub start_request_id: String,
    #[prost(string, tag = "2")]
    pub run_id: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct NotFoundFailure {
    #[prost(string, tag = "1")]
    pub current_cluster: String,
    #[prost(string, tag = "2")]
    pub active_cluster: String,
}

/// Encode a `google.rpc.Status` with optional typed Temporal `errordetails.v1` detail
/// into the base64 value for the HTTP/2 `grpc-status-details-bin` trailer.
pub fn encode_grpc_status_details(
    grpc_code: i32,
    message: impl Into<String>,
    detail_type_url: Option<&str>,
    detail_bytes: Option<Vec<u8>>,
) -> String {
    let mut details = Vec::new();
    if let (Some(type_url), Some(value)) = (detail_type_url, detail_bytes) {
        details.push(Any {
            type_url: type_url.to_string(),
            value,
        });
    }
    let status = GoogleRpcStatus {
        code: grpc_code,
        message: message.into(),
        details,
    };
    base64::engine::general_purpose::STANDARD_NO_PAD.encode(status.encode_to_vec())
}

// ---------------------------------------------------------------------------
// Common types (temporal.api.common.v1 / taskqueue.v1 / failure.v1)
// ---------------------------------------------------------------------------

#[derive(Clone, PartialEq, Message)]
pub struct WorkflowExecution {
    #[prost(string, tag = "1")]
    pub workflow_id: String,
    #[prost(string, tag = "2")]
    pub run_id: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct WorkflowType {
    #[prost(string, tag = "1")]
    pub name: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct ActivityType {
    #[prost(string, tag = "1")]
    pub name: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct Payloads {
    #[prost(message, repeated, tag = "1")]
    pub payloads: Vec<Payload>,
}

#[derive(Clone, PartialEq, Message)]
pub struct Payload {
    #[prost(btree_map = "string, bytes", tag = "1")]
    pub metadata: BTreeMap<String, Vec<u8>>,
    #[prost(bytes = "vec", tag = "2")]
    pub data: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
pub struct RetryPolicy {
    #[prost(message, optional, tag = "1")]
    pub initial_interval: Option<Duration>,
    #[prost(double, tag = "2")]
    pub backoff_coefficient: f64,
    #[prost(message, optional, tag = "3")]
    pub maximum_interval: Option<Duration>,
    #[prost(int32, tag = "4")]
    pub maximum_attempts: i32,
    #[prost(string, repeated, tag = "5")]
    pub non_retryable_error_types: Vec<String>,
}

#[derive(Clone, PartialEq, Message)]
pub struct Header {
    #[prost(btree_map = "string, message", tag = "1")]
    pub fields: BTreeMap<String, Payload>,
}

#[derive(Clone, PartialEq, Message)]
pub struct Memo {
    #[prost(btree_map = "string, message", tag = "1")]
    pub fields: BTreeMap<String, Payload>,
}

#[derive(Clone, PartialEq, Message)]
pub struct SearchAttributes {
    #[prost(btree_map = "string, message", tag = "1")]
    pub indexed_fields: BTreeMap<String, Payload>,
}

#[derive(Clone, PartialEq, Message)]
pub struct TaskQueue {
    #[prost(string, tag = "1")]
    pub name: String,
    #[prost(int32, tag = "2")]
    pub kind: i32,
    #[prost(string, tag = "3")]
    pub normal_name: String,
}

impl TaskQueue {
    /// Resolve the canonical normal task queue name (handling sticky queues cleanly).
    pub fn canonical_name(&self) -> &str {
        if self.kind == task_queue_kind::STICKY && !self.normal_name.is_empty() {
            &self.normal_name
        } else {
            &self.name
        }
    }
}

#[derive(Clone, PartialEq, Message)]
pub struct StickyExecutionAttributes {
    #[prost(message, optional, tag = "1")]
    pub worker_task_queue: Option<TaskQueue>,
    #[prost(message, optional, tag = "2")]
    pub schedule_to_start_timeout: Option<Duration>,
}

#[derive(Clone, PartialEq, Message)]
pub struct Failure {
    #[prost(string, tag = "1")]
    pub message: String,
    #[prost(string, tag = "2")]
    pub source: String,
    #[prost(string, tag = "3")]
    pub stack_trace: String,
    #[prost(message, optional, boxed, tag = "4")]
    pub cause: Option<Box<Failure>>,
    #[prost(message, optional, tag = "20")]
    pub encoded_attributes: Option<Payload>,
    #[prost(oneof = "failure::FailureInfo", tags = "5, 6, 7, 8, 11, 12")]
    pub failure_info: Option<failure::FailureInfo>,
}

pub mod failure {
    use super::*;

    #[derive(Clone, PartialEq, prost::Oneof)]
    pub enum FailureInfo {
        #[prost(message, tag = "5")]
        ApplicationFailureInfo(ApplicationFailureInfo),
        #[prost(message, tag = "6")]
        TimeoutFailureInfo(TimeoutFailureInfo),
        #[prost(message, tag = "7")]
        CanceledFailureInfo(CanceledFailureInfo),
        #[prost(message, tag = "8")]
        TerminatedFailureInfo(TerminatedFailureInfo),
        #[prost(message, tag = "11")]
        ActivityFailureInfo(ActivityFailureInfo),
        #[prost(message, tag = "12")]
        ChildWorkflowExecutionFailureInfo(ChildWorkflowExecutionFailureInfo),
    }
}

#[derive(Clone, PartialEq, Message)]
pub struct ApplicationFailureInfo {
    #[prost(string, tag = "1")]
    pub r#type: String,
    #[prost(bool, tag = "2")]
    pub non_retryable: bool,
    #[prost(message, optional, tag = "3")]
    pub details: Option<Payloads>,
    #[prost(message, optional, tag = "4")]
    pub next_retry_delay: Option<Duration>,
    #[prost(int32, tag = "5")]
    pub category: i32,
}

#[derive(Clone, PartialEq, Message)]
pub struct TimeoutFailureInfo {
    #[prost(int32, tag = "1")]
    pub timeout_type: i32,
    #[prost(message, optional, tag = "2")]
    pub last_heartbeat_details: Option<Payloads>,
}

#[derive(Clone, PartialEq, Message)]
pub struct CanceledFailureInfo {
    #[prost(message, optional, tag = "1")]
    pub details: Option<Payloads>,
}

#[derive(Clone, PartialEq, Message)]
pub struct TerminatedFailureInfo {
    #[prost(string, tag = "1")]
    pub identity: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct ActivityFailureInfo {
    #[prost(int64, tag = "1")]
    pub scheduled_event_id: i64,
    #[prost(int64, tag = "2")]
    pub started_event_id: i64,
    #[prost(string, tag = "3")]
    pub identity: String,
    #[prost(message, optional, tag = "4")]
    pub activity_type: Option<ActivityType>,
    #[prost(string, tag = "5")]
    pub activity_id: String,
    #[prost(int32, tag = "6")]
    pub retry_state: i32,
}

#[derive(Clone, PartialEq, Message)]
pub struct ChildWorkflowExecutionFailureInfo {
    #[prost(string, tag = "1")]
    pub namespace: String,
    #[prost(message, optional, tag = "2")]
    pub workflow_execution: Option<WorkflowExecution>,
    #[prost(message, optional, tag = "3")]
    pub workflow_type: Option<WorkflowType>,
    #[prost(int64, tag = "4")]
    pub initiated_event_id: i64,
    #[prost(int64, tag = "5")]
    pub started_event_id: i64,
    #[prost(int32, tag = "6")]
    pub retry_state: i32,
}

// ---------------------------------------------------------------------------
// Namespace & Workflow Info (temporal.api.namespace.v1 / workflow.v1)
// ---------------------------------------------------------------------------

#[derive(Clone, PartialEq, Message)]
pub struct NamespaceInfo {
    #[prost(string, tag = "1")]
    pub name: String,
    #[prost(int32, tag = "2")]
    pub state: i32,
    #[prost(string, tag = "3")]
    pub description: String,
    #[prost(string, tag = "4")]
    pub owner_email: String,
    #[prost(btree_map = "string, string", tag = "5")]
    pub data: BTreeMap<String, String>,
    #[prost(string, tag = "6")]
    pub id: String,
    #[prost(bool, tag = "100")]
    pub supports_schedules: bool,
}

#[derive(Clone, PartialEq, Message)]
pub struct NamespaceConfig {
    #[prost(message, optional, tag = "1")]
    pub workflow_execution_retention_ttl: Option<Duration>,
}

#[derive(Clone, PartialEq, Message)]
pub struct WorkflowExecutionInfo {
    #[prost(message, optional, tag = "1")]
    pub execution: Option<WorkflowExecution>,
    #[prost(message, optional, tag = "2")]
    pub r#type: Option<WorkflowType>,
    #[prost(message, optional, tag = "3")]
    pub start_time: Option<Timestamp>,
    #[prost(message, optional, tag = "4")]
    pub close_time: Option<Timestamp>,
    #[prost(int32, tag = "5")]
    pub status: i32,
    #[prost(int64, tag = "6")]
    pub history_length: i64,
    #[prost(message, optional, tag = "8")]
    pub parent_execution: Option<WorkflowExecution>,
    #[prost(message, optional, tag = "9")]
    pub execution_time: Option<Timestamp>,
    #[prost(message, optional, tag = "10")]
    pub memo: Option<Memo>,
    #[prost(message, optional, tag = "11")]
    pub search_attributes: Option<SearchAttributes>,
    #[prost(string, tag = "13")]
    pub task_queue: String,
    #[prost(int64, tag = "15")]
    pub history_size_bytes: i64,
    #[prost(string, tag = "21")]
    pub first_run_id: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct NewWorkflowExecutionInfo {
    #[prost(string, tag = "1")]
    pub workflow_id: String,
    #[prost(message, optional, tag = "2")]
    pub workflow_type: Option<WorkflowType>,
    #[prost(message, optional, tag = "3")]
    pub task_queue: Option<TaskQueue>,
    #[prost(message, optional, tag = "4")]
    pub input: Option<Payloads>,
    #[prost(message, optional, tag = "5")]
    pub workflow_execution_timeout: Option<Duration>,
    #[prost(message, optional, tag = "6")]
    pub workflow_run_timeout: Option<Duration>,
    #[prost(message, optional, tag = "7")]
    pub workflow_task_timeout: Option<Duration>,
    #[prost(int32, tag = "8")]
    pub workflow_id_reuse_policy: i32,
    #[prost(message, optional, tag = "9")]
    pub retry_policy: Option<RetryPolicy>,
    #[prost(string, tag = "10")]
    pub cron_schedule: String,
    #[prost(message, optional, tag = "11")]
    pub memo: Option<Memo>,
    #[prost(message, optional, tag = "12")]
    pub search_attributes: Option<SearchAttributes>,
    #[prost(message, optional, tag = "13")]
    pub header: Option<Header>,
}

#[derive(Clone, PartialEq, Message)]
pub struct PendingActivityInfo {
    #[prost(string, tag = "1")]
    pub activity_id: String,
    #[prost(message, optional, tag = "2")]
    pub activity_type: Option<ActivityType>,
    #[prost(int32, tag = "3")]
    pub state: i32,
    #[prost(message, optional, tag = "4")]
    pub heartbeat_details: Option<Payloads>,
    #[prost(message, optional, tag = "5")]
    pub last_heartbeat_time: Option<Timestamp>,
    #[prost(message, optional, tag = "6")]
    pub last_started_time: Option<Timestamp>,
    #[prost(int32, tag = "7")]
    pub attempt: i32,
    #[prost(int32, tag = "8")]
    pub maximum_attempts: i32,
    #[prost(message, optional, tag = "9")]
    pub scheduled_time: Option<Timestamp>,
    #[prost(message, optional, tag = "11")]
    pub last_failure: Option<Failure>,
    #[prost(string, tag = "12")]
    pub last_worker_identity: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct PendingWorkflowTaskInfo {
    #[prost(int32, tag = "1")]
    pub state: i32,
    #[prost(message, optional, tag = "2")]
    pub scheduled_time: Option<Timestamp>,
    #[prost(message, optional, tag = "3")]
    pub original_scheduled_time: Option<Timestamp>,
    #[prost(message, optional, tag = "4")]
    pub started_time: Option<Timestamp>,
    #[prost(int32, tag = "5")]
    pub attempt: i32,
}

// ---------------------------------------------------------------------------
// Schedules (temporal.api.schedule.v1)
// ---------------------------------------------------------------------------

#[derive(Clone, PartialEq, Message)]
pub struct Schedule {
    #[prost(message, optional, tag = "1")]
    pub spec: Option<ScheduleSpec>,
    #[prost(message, optional, tag = "2")]
    pub action: Option<ScheduleAction>,
    #[prost(message, optional, tag = "3")]
    pub policies: Option<SchedulePolicies>,
    #[prost(message, optional, tag = "4")]
    pub state: Option<ScheduleState>,
}

#[derive(Clone, PartialEq, Message)]
pub struct ScheduleSpec {
    #[prost(message, optional, tag = "4")]
    pub start_time: Option<Timestamp>,
    #[prost(message, optional, tag = "5")]
    pub end_time: Option<Timestamp>,
    #[prost(message, optional, tag = "6")]
    pub jitter: Option<Duration>,
    #[prost(string, repeated, tag = "8")]
    pub cron_string: Vec<String>,
    #[prost(string, tag = "10")]
    pub timezone_name: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct ScheduleAction {
    #[prost(oneof = "schedule_action::Action", tags = "1")]
    pub action: Option<schedule_action::Action>,
}

pub mod schedule_action {
    use super::*;

    #[derive(Clone, PartialEq, prost::Oneof)]
    pub enum Action {
        #[prost(message, tag = "1")]
        StartWorkflow(NewWorkflowExecutionInfo),
    }
}

#[derive(Clone, PartialEq, Message)]
pub struct SchedulePolicies {
    #[prost(int32, tag = "1")]
    pub overlap_policy: i32,
    #[prost(message, optional, tag = "2")]
    pub catchup_window: Option<Duration>,
    #[prost(bool, tag = "3")]
    pub pause_on_failure: bool,
    #[prost(bool, tag = "4")]
    pub keep_original_workflow_id: bool,
}

#[derive(Clone, PartialEq, Message)]
pub struct ScheduleState {
    #[prost(string, tag = "1")]
    pub notes: String,
    #[prost(bool, tag = "2")]
    pub paused: bool,
    #[prost(bool, tag = "3")]
    pub limited_actions: bool,
    #[prost(int64, tag = "4")]
    pub remaining_actions: i64,
}

#[derive(Clone, PartialEq, Message)]
pub struct ScheduleInfo {
    #[prost(int64, tag = "1")]
    pub action_count: i64,
    #[prost(int64, tag = "2")]
    pub missed_catchup_window: i64,
    #[prost(int64, tag = "3")]
    pub overlap_skipped: i64,
    #[prost(message, repeated, tag = "5")]
    pub future_action_times: Vec<Timestamp>,
    #[prost(message, optional, tag = "6")]
    pub create_time: Option<Timestamp>,
    #[prost(message, optional, tag = "7")]
    pub update_time: Option<Timestamp>,
    #[prost(string, tag = "8")]
    pub invalid_schedule_error: String,
    #[prost(message, repeated, tag = "9")]
    pub running_workflows: Vec<WorkflowExecution>,
}

// ---------------------------------------------------------------------------
// Commands (temporal.api.command.v1)
// ---------------------------------------------------------------------------

#[derive(Clone, PartialEq, Message)]
pub struct Command {
    #[prost(int32, tag = "1")]
    pub command_type: i32,
    #[prost(oneof = "command::Attributes", tags = "2, 3, 4, 5, 6, 7, 8, 12, 13")]
    pub attributes: Option<command::Attributes>,
}

pub mod command {
    use super::*;

    #[derive(Clone, PartialEq, prost::Oneof)]
    pub enum Attributes {
        #[prost(message, tag = "2")]
        ScheduleActivityTaskCommandAttributes(ScheduleActivityTaskCommandAttributes),
        #[prost(message, tag = "3")]
        StartTimerCommandAttributes(StartTimerCommandAttributes),
        #[prost(message, tag = "4")]
        CompleteWorkflowExecutionCommandAttributes(CompleteWorkflowExecutionCommandAttributes),
        #[prost(message, tag = "5")]
        FailWorkflowExecutionCommandAttributes(FailWorkflowExecutionCommandAttributes),
        #[prost(message, tag = "6")]
        RequestCancelActivityTaskCommandAttributes(RequestCancelActivityTaskCommandAttributes),
        #[prost(message, tag = "7")]
        CancelTimerCommandAttributes(CancelTimerCommandAttributes),
        #[prost(message, tag = "8")]
        CancelWorkflowExecutionCommandAttributes(CancelWorkflowExecutionCommandAttributes),
        #[prost(message, tag = "12")]
        StartChildWorkflowExecutionCommandAttributes(StartChildWorkflowExecutionCommandAttributes),
        #[prost(message, tag = "13")]
        SignalExternalWorkflowExecutionCommandAttributes(
            SignalExternalWorkflowExecutionCommandAttributes,
        ),
    }
}

#[derive(Clone, PartialEq, Message)]
pub struct ScheduleActivityTaskCommandAttributes {
    #[prost(string, tag = "1")]
    pub activity_id: String,
    #[prost(message, optional, tag = "2")]
    pub activity_type: Option<ActivityType>,
    #[prost(message, optional, tag = "4")]
    pub task_queue: Option<TaskQueue>,
    #[prost(message, optional, tag = "5")]
    pub header: Option<Header>,
    #[prost(message, optional, tag = "6")]
    pub input: Option<Payloads>,
    #[prost(message, optional, tag = "7")]
    pub schedule_to_close_timeout: Option<Duration>,
    #[prost(message, optional, tag = "8")]
    pub schedule_to_start_timeout: Option<Duration>,
    #[prost(message, optional, tag = "9")]
    pub start_to_close_timeout: Option<Duration>,
    #[prost(message, optional, tag = "10")]
    pub heartbeat_timeout: Option<Duration>,
    #[prost(message, optional, tag = "11")]
    pub retry_policy: Option<RetryPolicy>,
}

#[derive(Clone, PartialEq, Message)]
pub struct RequestCancelActivityTaskCommandAttributes {
    #[prost(int64, tag = "1")]
    pub scheduled_event_id: i64,
}

#[derive(Clone, PartialEq, Message)]
pub struct StartTimerCommandAttributes {
    #[prost(string, tag = "1")]
    pub timer_id: String,
    #[prost(message, optional, tag = "2")]
    pub start_to_fire_timeout: Option<Duration>,
}

#[derive(Clone, PartialEq, Message)]
pub struct CancelTimerCommandAttributes {
    #[prost(string, tag = "1")]
    pub timer_id: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct CompleteWorkflowExecutionCommandAttributes {
    #[prost(message, optional, tag = "1")]
    pub result: Option<Payloads>,
}

#[derive(Clone, PartialEq, Message)]
pub struct FailWorkflowExecutionCommandAttributes {
    #[prost(message, optional, tag = "1")]
    pub failure: Option<Failure>,
}

#[derive(Clone, PartialEq, Message)]
pub struct CancelWorkflowExecutionCommandAttributes {
    #[prost(message, optional, tag = "1")]
    pub details: Option<Payloads>,
}

#[derive(Clone, PartialEq, Message)]
pub struct StartChildWorkflowExecutionCommandAttributes {
    #[prost(string, tag = "1")]
    pub namespace: String,
    #[prost(string, tag = "2")]
    pub workflow_id: String,
    #[prost(message, optional, tag = "3")]
    pub workflow_type: Option<WorkflowType>,
    #[prost(message, optional, tag = "4")]
    pub task_queue: Option<TaskQueue>,
    #[prost(message, optional, tag = "5")]
    pub input: Option<Payloads>,
    #[prost(message, optional, tag = "6")]
    pub workflow_execution_timeout: Option<Duration>,
    #[prost(message, optional, tag = "7")]
    pub workflow_run_timeout: Option<Duration>,
    #[prost(message, optional, tag = "8")]
    pub workflow_task_timeout: Option<Duration>,
    #[prost(int32, tag = "9")]
    pub parent_close_policy: i32,
    #[prost(string, tag = "10")]
    pub control: String,
    #[prost(int32, tag = "11")]
    pub workflow_id_reuse_policy: i32,
    #[prost(message, optional, tag = "12")]
    pub retry_policy: Option<RetryPolicy>,
    #[prost(string, tag = "13")]
    pub cron_schedule: String,
    #[prost(message, optional, tag = "14")]
    pub header: Option<Header>,
    #[prost(message, optional, tag = "15")]
    pub memo: Option<Memo>,
    #[prost(message, optional, tag = "16")]
    pub search_attributes: Option<SearchAttributes>,
}

#[derive(Clone, PartialEq, Message)]
pub struct SignalExternalWorkflowExecutionCommandAttributes {
    #[prost(string, tag = "1")]
    pub namespace: String,
    #[prost(message, optional, tag = "2")]
    pub execution: Option<WorkflowExecution>,
    #[prost(string, tag = "3")]
    pub signal_name: String,
    #[prost(message, optional, tag = "4")]
    pub input: Option<Payloads>,
    #[prost(string, tag = "5")]
    pub control: String,
    #[prost(bool, tag = "6")]
    pub child_workflow_only: bool,
    #[prost(message, optional, tag = "7")]
    pub header: Option<Header>,
}

// ---------------------------------------------------------------------------
// History & HistoryEvents (temporal.api.history.v1)
// ---------------------------------------------------------------------------

#[derive(Clone, PartialEq, Message)]
pub struct History {
    #[prost(message, repeated, tag = "1")]
    pub events: Vec<HistoryEvent>,
}

#[derive(Clone, PartialEq, Message)]
pub struct HistoryEvent {
    #[prost(int64, tag = "1")]
    pub event_id: i64,
    #[prost(message, optional, tag = "2")]
    pub event_time: Option<Timestamp>,
    #[prost(int32, tag = "3")]
    pub event_type: i32,
    #[prost(int64, tag = "4")]
    pub version: i64,
    #[prost(int64, tag = "5")]
    pub task_id: i64,
    #[prost(
        oneof = "history_event::Attributes",
        tags = "6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 26, 27, 28, 29, 34, 35, 36, 37, 38, 39, 40, 41, 42, 44"
    )]
    pub attributes: Option<history_event::Attributes>,
}

pub mod history_event {
    use super::*;

    #[derive(Clone, PartialEq, prost::Oneof)]
    pub enum Attributes {
        #[prost(message, tag = "6")]
        WorkflowExecutionStartedEventAttributes(WorkflowExecutionStartedEventAttributes),
        #[prost(message, tag = "7")]
        WorkflowExecutionCompletedEventAttributes(WorkflowExecutionCompletedEventAttributes),
        #[prost(message, tag = "8")]
        WorkflowExecutionFailedEventAttributes(WorkflowExecutionFailedEventAttributes),
        #[prost(message, tag = "9")]
        WorkflowExecutionTimedOutEventAttributes(WorkflowExecutionTimedOutEventAttributes),
        #[prost(message, tag = "10")]
        WorkflowTaskScheduledEventAttributes(WorkflowTaskScheduledEventAttributes),
        #[prost(message, tag = "11")]
        WorkflowTaskStartedEventAttributes(WorkflowTaskStartedEventAttributes),
        #[prost(message, tag = "12")]
        WorkflowTaskCompletedEventAttributes(WorkflowTaskCompletedEventAttributes),
        #[prost(message, tag = "13")]
        WorkflowTaskTimedOutEventAttributes(WorkflowTaskTimedOutEventAttributes),
        #[prost(message, tag = "14")]
        WorkflowTaskFailedEventAttributes(WorkflowTaskFailedEventAttributes),
        #[prost(message, tag = "15")]
        ActivityTaskScheduledEventAttributes(ActivityTaskScheduledEventAttributes),
        #[prost(message, tag = "16")]
        ActivityTaskStartedEventAttributes(ActivityTaskStartedEventAttributes),
        #[prost(message, tag = "17")]
        ActivityTaskCompletedEventAttributes(ActivityTaskCompletedEventAttributes),
        #[prost(message, tag = "18")]
        ActivityTaskFailedEventAttributes(ActivityTaskFailedEventAttributes),
        #[prost(message, tag = "19")]
        ActivityTaskTimedOutEventAttributes(ActivityTaskTimedOutEventAttributes),
        #[prost(message, tag = "20")]
        TimerStartedEventAttributes(TimerStartedEventAttributes),
        #[prost(message, tag = "21")]
        TimerFiredEventAttributes(TimerFiredEventAttributes),
        #[prost(message, tag = "22")]
        ActivityTaskCancelRequestedEventAttributes(ActivityTaskCancelRequestedEventAttributes),
        #[prost(message, tag = "23")]
        ActivityTaskCanceledEventAttributes(ActivityTaskCanceledEventAttributes),
        #[prost(message, tag = "24")]
        TimerCanceledEventAttributes(TimerCanceledEventAttributes),
        #[prost(message, tag = "26")]
        WorkflowExecutionSignaledEventAttributes(WorkflowExecutionSignaledEventAttributes),
        #[prost(message, tag = "27")]
        WorkflowExecutionTerminatedEventAttributes(WorkflowExecutionTerminatedEventAttributes),
        #[prost(message, tag = "28")]
        WorkflowExecutionCancelRequestedEventAttributes(
            WorkflowExecutionCancelRequestedEventAttributes,
        ),
        #[prost(message, tag = "29")]
        WorkflowExecutionCanceledEventAttributes(WorkflowExecutionCanceledEventAttributes),
        #[prost(message, tag = "34")]
        StartChildWorkflowExecutionInitiatedEventAttributes(
            StartChildWorkflowExecutionInitiatedEventAttributes,
        ),
        #[prost(message, tag = "35")]
        StartChildWorkflowExecutionFailedEventAttributes(
            StartChildWorkflowExecutionFailedEventAttributes,
        ),
        #[prost(message, tag = "36")]
        ChildWorkflowExecutionStartedEventAttributes(ChildWorkflowExecutionStartedEventAttributes),
        #[prost(message, tag = "37")]
        ChildWorkflowExecutionCompletedEventAttributes(
            ChildWorkflowExecutionCompletedEventAttributes,
        ),
        #[prost(message, tag = "38")]
        ChildWorkflowExecutionFailedEventAttributes(ChildWorkflowExecutionFailedEventAttributes),
        #[prost(message, tag = "39")]
        ChildWorkflowExecutionCanceledEventAttributes(
            ChildWorkflowExecutionCanceledEventAttributes,
        ),
        #[prost(message, tag = "40")]
        ChildWorkflowExecutionTimedOutEventAttributes(
            ChildWorkflowExecutionTimedOutEventAttributes,
        ),
        #[prost(message, tag = "41")]
        ChildWorkflowExecutionTerminatedEventAttributes(
            ChildWorkflowExecutionTerminatedEventAttributes,
        ),
        #[prost(message, tag = "42")]
        SignalExternalWorkflowExecutionInitiatedEventAttributes(
            SignalExternalWorkflowExecutionInitiatedEventAttributes,
        ),
        #[prost(message, tag = "44")]
        ExternalWorkflowExecutionSignaledEventAttributes(
            ExternalWorkflowExecutionSignaledEventAttributes,
        ),
    }
}

#[derive(Clone, PartialEq, Message)]
pub struct WorkflowExecutionStartedEventAttributes {
    #[prost(message, optional, tag = "1")]
    pub workflow_type: Option<WorkflowType>,
    #[prost(string, tag = "2")]
    pub parent_workflow_namespace: String,
    #[prost(message, optional, tag = "3")]
    pub parent_workflow_execution: Option<WorkflowExecution>,
    #[prost(int64, tag = "4")]
    pub parent_initiated_event_id: i64,
    #[prost(message, optional, tag = "5")]
    pub task_queue: Option<TaskQueue>,
    #[prost(message, optional, tag = "6")]
    pub input: Option<Payloads>,
    #[prost(message, optional, tag = "7")]
    pub workflow_execution_timeout: Option<Duration>,
    #[prost(message, optional, tag = "8")]
    pub workflow_run_timeout: Option<Duration>,
    #[prost(message, optional, tag = "9")]
    pub workflow_task_timeout: Option<Duration>,
    #[prost(string, tag = "14")]
    pub original_execution_run_id: String,
    #[prost(string, tag = "15")]
    pub identity: String,
    #[prost(string, tag = "16")]
    pub first_execution_run_id: String,
    #[prost(message, optional, tag = "17")]
    pub retry_policy: Option<RetryPolicy>,
    #[prost(int32, tag = "18")]
    pub attempt: i32,
    #[prost(string, tag = "20")]
    pub cron_schedule: String,
    #[prost(message, optional, tag = "22")]
    pub memo: Option<Memo>,
    #[prost(message, optional, tag = "23")]
    pub search_attributes: Option<SearchAttributes>,
    #[prost(message, optional, tag = "25")]
    pub header: Option<Header>,
    #[prost(string, tag = "28")]
    pub workflow_id: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct WorkflowExecutionCompletedEventAttributes {
    #[prost(message, optional, tag = "1")]
    pub result: Option<Payloads>,
    #[prost(int64, tag = "2")]
    pub workflow_task_completed_event_id: i64,
}

#[derive(Clone, PartialEq, Message)]
pub struct WorkflowExecutionFailedEventAttributes {
    #[prost(message, optional, tag = "1")]
    pub failure: Option<Failure>,
    #[prost(int32, tag = "2")]
    pub retry_state: i32,
    #[prost(int64, tag = "3")]
    pub workflow_task_completed_event_id: i64,
}

#[derive(Clone, PartialEq, Message)]
pub struct WorkflowExecutionTimedOutEventAttributes {
    #[prost(int32, tag = "1")]
    pub retry_state: i32,
}

#[derive(Clone, PartialEq, Message)]
pub struct WorkflowExecutionCanceledEventAttributes {
    #[prost(int64, tag = "1")]
    pub workflow_task_completed_event_id: i64,
    #[prost(message, optional, tag = "2")]
    pub details: Option<Payloads>,
}

#[derive(Clone, PartialEq, Message)]
pub struct WorkflowExecutionTerminatedEventAttributes {
    #[prost(string, tag = "1")]
    pub reason: String,
    #[prost(message, optional, tag = "2")]
    pub details: Option<Payloads>,
    #[prost(string, tag = "3")]
    pub identity: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct WorkflowExecutionSignaledEventAttributes {
    #[prost(string, tag = "1")]
    pub signal_name: String,
    #[prost(message, optional, tag = "2")]
    pub input: Option<Payloads>,
    #[prost(string, tag = "3")]
    pub identity: String,
    #[prost(message, optional, tag = "4")]
    pub header: Option<Header>,
    #[prost(message, optional, tag = "6")]
    pub external_workflow_execution: Option<WorkflowExecution>,
    #[prost(string, tag = "7")]
    pub request_id: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct WorkflowExecutionCancelRequestedEventAttributes {
    #[prost(string, tag = "1")]
    pub cause: String,
    #[prost(int64, tag = "2")]
    pub external_initiated_event_id: i64,
    #[prost(message, optional, tag = "3")]
    pub external_workflow_execution: Option<WorkflowExecution>,
    #[prost(string, tag = "4")]
    pub identity: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct WorkflowTaskScheduledEventAttributes {
    #[prost(message, optional, tag = "1")]
    pub task_queue: Option<TaskQueue>,
    #[prost(message, optional, tag = "2")]
    pub start_to_close_timeout: Option<Duration>,
    #[prost(int32, tag = "3")]
    pub attempt: i32,
}

#[derive(Clone, PartialEq, Message)]
pub struct WorkflowTaskStartedEventAttributes {
    #[prost(int64, tag = "1")]
    pub scheduled_event_id: i64,
    #[prost(string, tag = "2")]
    pub identity: String,
    #[prost(string, tag = "3")]
    pub request_id: String,
    #[prost(int64, tag = "5")]
    pub history_size_bytes: i64,
}

#[derive(Clone, PartialEq, Message)]
pub struct WorkflowTaskCompletedEventAttributes {
    #[prost(int64, tag = "1")]
    pub scheduled_event_id: i64,
    #[prost(int64, tag = "2")]
    pub started_event_id: i64,
    #[prost(string, tag = "3")]
    pub identity: String,
    #[prost(string, tag = "4")]
    pub binary_checksum: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct WorkflowTaskTimedOutEventAttributes {
    #[prost(int64, tag = "1")]
    pub scheduled_event_id: i64,
    #[prost(int64, tag = "2")]
    pub started_event_id: i64,
    #[prost(int32, tag = "3")]
    pub timeout_type: i32,
}

#[derive(Clone, PartialEq, Message)]
pub struct WorkflowTaskFailedEventAttributes {
    #[prost(int64, tag = "1")]
    pub scheduled_event_id: i64,
    #[prost(int64, tag = "2")]
    pub started_event_id: i64,
    #[prost(int32, tag = "3")]
    pub cause: i32,
    #[prost(message, optional, tag = "4")]
    pub failure: Option<Failure>,
    #[prost(string, tag = "5")]
    pub identity: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct ActivityTaskScheduledEventAttributes {
    #[prost(string, tag = "1")]
    pub activity_id: String,
    #[prost(message, optional, tag = "2")]
    pub activity_type: Option<ActivityType>,
    #[prost(message, optional, tag = "4")]
    pub task_queue: Option<TaskQueue>,
    #[prost(message, optional, tag = "5")]
    pub header: Option<Header>,
    #[prost(message, optional, tag = "6")]
    pub input: Option<Payloads>,
    #[prost(message, optional, tag = "7")]
    pub schedule_to_close_timeout: Option<Duration>,
    #[prost(message, optional, tag = "8")]
    pub schedule_to_start_timeout: Option<Duration>,
    #[prost(message, optional, tag = "9")]
    pub start_to_close_timeout: Option<Duration>,
    #[prost(message, optional, tag = "10")]
    pub heartbeat_timeout: Option<Duration>,
    #[prost(int64, tag = "11")]
    pub workflow_task_completed_event_id: i64,
    #[prost(message, optional, tag = "12")]
    pub retry_policy: Option<RetryPolicy>,
}

#[derive(Clone, PartialEq, Message)]
pub struct ActivityTaskStartedEventAttributes {
    #[prost(int64, tag = "1")]
    pub scheduled_event_id: i64,
    #[prost(string, tag = "2")]
    pub identity: String,
    #[prost(string, tag = "3")]
    pub request_id: String,
    #[prost(int32, tag = "4")]
    pub attempt: i32,
    #[prost(message, optional, tag = "5")]
    pub last_failure: Option<Failure>,
}

#[derive(Clone, PartialEq, Message)]
pub struct ActivityTaskCompletedEventAttributes {
    #[prost(message, optional, tag = "1")]
    pub result: Option<Payloads>,
    #[prost(int64, tag = "2")]
    pub scheduled_event_id: i64,
    #[prost(int64, tag = "3")]
    pub started_event_id: i64,
    #[prost(string, tag = "4")]
    pub identity: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct ActivityTaskFailedEventAttributes {
    #[prost(message, optional, tag = "1")]
    pub failure: Option<Failure>,
    #[prost(int64, tag = "2")]
    pub scheduled_event_id: i64,
    #[prost(int64, tag = "3")]
    pub started_event_id: i64,
    #[prost(string, tag = "4")]
    pub identity: String,
    #[prost(int32, tag = "5")]
    pub retry_state: i32,
}

#[derive(Clone, PartialEq, Message)]
pub struct ActivityTaskTimedOutEventAttributes {
    #[prost(message, optional, tag = "1")]
    pub failure: Option<Failure>,
    #[prost(int64, tag = "2")]
    pub scheduled_event_id: i64,
    #[prost(int64, tag = "3")]
    pub started_event_id: i64,
    #[prost(int32, tag = "4")]
    pub retry_state: i32,
}

#[derive(Clone, PartialEq, Message)]
pub struct ActivityTaskCancelRequestedEventAttributes {
    #[prost(int64, tag = "1")]
    pub scheduled_event_id: i64,
    #[prost(int64, tag = "2")]
    pub workflow_task_completed_event_id: i64,
}

#[derive(Clone, PartialEq, Message)]
pub struct ActivityTaskCanceledEventAttributes {
    #[prost(message, optional, tag = "1")]
    pub details: Option<Payloads>,
    #[prost(int64, tag = "2")]
    pub latest_cancel_requested_event_id: i64,
    #[prost(int64, tag = "3")]
    pub scheduled_event_id: i64,
    #[prost(int64, tag = "4")]
    pub started_event_id: i64,
    #[prost(string, tag = "5")]
    pub identity: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct TimerStartedEventAttributes {
    #[prost(string, tag = "1")]
    pub timer_id: String,
    #[prost(message, optional, tag = "2")]
    pub start_to_fire_timeout: Option<Duration>,
    #[prost(int64, tag = "3")]
    pub workflow_task_completed_event_id: i64,
}

#[derive(Clone, PartialEq, Message)]
pub struct TimerFiredEventAttributes {
    #[prost(string, tag = "1")]
    pub timer_id: String,
    #[prost(int64, tag = "2")]
    pub started_event_id: i64,
}

#[derive(Clone, PartialEq, Message)]
pub struct TimerCanceledEventAttributes {
    #[prost(string, tag = "1")]
    pub timer_id: String,
    #[prost(int64, tag = "2")]
    pub started_event_id: i64,
    #[prost(int64, tag = "3")]
    pub workflow_task_completed_event_id: i64,
    #[prost(string, tag = "4")]
    pub identity: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct StartChildWorkflowExecutionInitiatedEventAttributes {
    #[prost(string, tag = "1")]
    pub namespace: String,
    #[prost(string, tag = "2")]
    pub workflow_id: String,
    #[prost(message, optional, tag = "3")]
    pub workflow_type: Option<WorkflowType>,
    #[prost(message, optional, tag = "4")]
    pub task_queue: Option<TaskQueue>,
    #[prost(message, optional, tag = "5")]
    pub input: Option<Payloads>,
    #[prost(message, optional, tag = "6")]
    pub workflow_execution_timeout: Option<Duration>,
    #[prost(message, optional, tag = "7")]
    pub workflow_run_timeout: Option<Duration>,
    #[prost(message, optional, tag = "8")]
    pub workflow_task_timeout: Option<Duration>,
    #[prost(int32, tag = "9")]
    pub parent_close_policy: i32,
    #[prost(string, tag = "10")]
    pub control: String,
    #[prost(int64, tag = "11")]
    pub workflow_task_completed_event_id: i64,
    #[prost(int32, tag = "12")]
    pub workflow_id_reuse_policy: i32,
    #[prost(message, optional, tag = "13")]
    pub retry_policy: Option<RetryPolicy>,
    #[prost(string, tag = "14")]
    pub cron_schedule: String,
    #[prost(message, optional, tag = "15")]
    pub header: Option<Header>,
    #[prost(message, optional, tag = "16")]
    pub memo: Option<Memo>,
    #[prost(message, optional, tag = "17")]
    pub search_attributes: Option<SearchAttributes>,
}

#[derive(Clone, PartialEq, Message)]
pub struct StartChildWorkflowExecutionFailedEventAttributes {
    #[prost(string, tag = "1")]
    pub namespace: String,
    #[prost(string, tag = "2")]
    pub workflow_id: String,
    #[prost(message, optional, tag = "3")]
    pub workflow_type: Option<WorkflowType>,
    #[prost(int32, tag = "4")]
    pub cause: i32,
    #[prost(string, tag = "5")]
    pub control: String,
    #[prost(int64, tag = "6")]
    pub initiated_event_id: i64,
    #[prost(int64, tag = "7")]
    pub workflow_task_completed_event_id: i64,
}

#[derive(Clone, PartialEq, Message)]
pub struct ChildWorkflowExecutionStartedEventAttributes {
    #[prost(string, tag = "1")]
    pub namespace: String,
    #[prost(int64, tag = "2")]
    pub initiated_event_id: i64,
    #[prost(message, optional, tag = "3")]
    pub workflow_execution: Option<WorkflowExecution>,
    #[prost(message, optional, tag = "4")]
    pub workflow_type: Option<WorkflowType>,
    #[prost(message, optional, tag = "5")]
    pub header: Option<Header>,
}

#[derive(Clone, PartialEq, Message)]
pub struct ChildWorkflowExecutionCompletedEventAttributes {
    #[prost(message, optional, tag = "1")]
    pub result: Option<Payloads>,
    #[prost(string, tag = "2")]
    pub namespace: String,
    #[prost(message, optional, tag = "3")]
    pub workflow_execution: Option<WorkflowExecution>,
    #[prost(message, optional, tag = "4")]
    pub workflow_type: Option<WorkflowType>,
    #[prost(int64, tag = "5")]
    pub initiated_event_id: i64,
    #[prost(int64, tag = "6")]
    pub started_event_id: i64,
}

#[derive(Clone, PartialEq, Message)]
pub struct ChildWorkflowExecutionFailedEventAttributes {
    #[prost(message, optional, tag = "1")]
    pub failure: Option<Failure>,
    #[prost(string, tag = "2")]
    pub namespace: String,
    #[prost(message, optional, tag = "3")]
    pub workflow_execution: Option<WorkflowExecution>,
    #[prost(message, optional, tag = "4")]
    pub workflow_type: Option<WorkflowType>,
    #[prost(int64, tag = "5")]
    pub initiated_event_id: i64,
    #[prost(int64, tag = "6")]
    pub started_event_id: i64,
    #[prost(int32, tag = "7")]
    pub retry_state: i32,
}

#[derive(Clone, PartialEq, Message)]
pub struct ChildWorkflowExecutionCanceledEventAttributes {
    #[prost(message, optional, tag = "1")]
    pub details: Option<Payloads>,
    #[prost(string, tag = "2")]
    pub namespace: String,
    #[prost(message, optional, tag = "3")]
    pub workflow_execution: Option<WorkflowExecution>,
    #[prost(message, optional, tag = "4")]
    pub workflow_type: Option<WorkflowType>,
    #[prost(int64, tag = "5")]
    pub initiated_event_id: i64,
    #[prost(int64, tag = "6")]
    pub started_event_id: i64,
}

#[derive(Clone, PartialEq, Message)]
pub struct ChildWorkflowExecutionTimedOutEventAttributes {
    #[prost(string, tag = "1")]
    pub namespace: String,
    #[prost(message, optional, tag = "2")]
    pub workflow_execution: Option<WorkflowExecution>,
    #[prost(message, optional, tag = "3")]
    pub workflow_type: Option<WorkflowType>,
    #[prost(int64, tag = "4")]
    pub initiated_event_id: i64,
    #[prost(int64, tag = "5")]
    pub started_event_id: i64,
    #[prost(int32, tag = "6")]
    pub retry_state: i32,
}

#[derive(Clone, PartialEq, Message)]
pub struct ChildWorkflowExecutionTerminatedEventAttributes {
    #[prost(string, tag = "1")]
    pub namespace: String,
    #[prost(message, optional, tag = "2")]
    pub workflow_execution: Option<WorkflowExecution>,
    #[prost(message, optional, tag = "3")]
    pub workflow_type: Option<WorkflowType>,
    #[prost(int64, tag = "4")]
    pub initiated_event_id: i64,
    #[prost(int64, tag = "5")]
    pub started_event_id: i64,
}

#[derive(Clone, PartialEq, Message)]
pub struct SignalExternalWorkflowExecutionInitiatedEventAttributes {
    #[prost(int64, tag = "1")]
    pub workflow_task_completed_event_id: i64,
    #[prost(string, tag = "2")]
    pub namespace: String,
    #[prost(message, optional, tag = "3")]
    pub workflow_execution: Option<WorkflowExecution>,
    #[prost(string, tag = "4")]
    pub signal_name: String,
    #[prost(message, optional, tag = "5")]
    pub input: Option<Payloads>,
    #[prost(string, tag = "6")]
    pub control: String,
    #[prost(bool, tag = "7")]
    pub child_workflow_only: bool,
    #[prost(message, optional, tag = "8")]
    pub header: Option<Header>,
}

#[derive(Clone, PartialEq, Message)]
pub struct ExternalWorkflowExecutionSignaledEventAttributes {
    #[prost(int64, tag = "1")]
    pub initiated_event_id: i64,
    #[prost(string, tag = "2")]
    pub namespace: String,
    #[prost(message, optional, tag = "3")]
    pub workflow_execution: Option<WorkflowExecution>,
    #[prost(string, tag = "4")]
    pub control: String,
}

// ---------------------------------------------------------------------------
// WorkflowService RPC Request/Response Messages (temporal.api.workflowservice.v1)
// ---------------------------------------------------------------------------

#[derive(Clone, PartialEq, Message)]
pub struct GetSystemInfoRequest {}

#[derive(Clone, PartialEq, Message)]
pub struct GetSystemInfoCapabilities {
    #[prost(bool, tag = "1")]
    pub signal_and_query_header: bool,
    #[prost(bool, tag = "2")]
    pub internal_error_differentiation: bool,
    #[prost(bool, tag = "3")]
    pub activity_failure_include_heartbeat: bool,
    #[prost(bool, tag = "4")]
    pub supports_schedules: bool,
    #[prost(bool, tag = "5")]
    pub encoded_failure_attributes: bool,
    #[prost(bool, tag = "8")]
    pub eager_workflow_start: bool,
    #[prost(bool, tag = "9")]
    pub sdk_metadata: bool,
}

#[derive(Clone, PartialEq, Message)]
pub struct GetSystemInfoResponse {
    #[prost(string, tag = "1")]
    pub server_version: String,
    #[prost(message, optional, tag = "2")]
    pub capabilities: Option<GetSystemInfoCapabilities>,
}

#[derive(Clone, PartialEq, Message)]
pub struct RegisterNamespaceRequest {
    #[prost(string, tag = "1")]
    pub namespace: String,
    #[prost(string, tag = "2")]
    pub description: String,
    #[prost(string, tag = "3")]
    pub owner_email: String,
    #[prost(message, optional, tag = "4")]
    pub workflow_execution_retention_period: Option<Duration>,
    #[prost(btree_map = "string, string", tag = "7")]
    pub data: BTreeMap<String, String>,
}

#[derive(Clone, PartialEq, Message)]
pub struct RegisterNamespaceResponse {}

#[derive(Clone, PartialEq, Message)]
pub struct DescribeNamespaceRequest {
    #[prost(string, tag = "1")]
    pub namespace: String,
    #[prost(string, tag = "2")]
    pub id: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct DescribeNamespaceResponse {
    #[prost(message, optional, tag = "1")]
    pub namespace_info: Option<NamespaceInfo>,
    #[prost(message, optional, tag = "2")]
    pub config: Option<NamespaceConfig>,
}

#[derive(Clone, PartialEq, Message)]
pub struct StartWorkflowExecutionRequest {
    #[prost(string, tag = "1")]
    pub namespace: String,
    #[prost(string, tag = "2")]
    pub workflow_id: String,
    #[prost(message, optional, tag = "3")]
    pub workflow_type: Option<WorkflowType>,
    #[prost(message, optional, tag = "4")]
    pub task_queue: Option<TaskQueue>,
    #[prost(message, optional, tag = "5")]
    pub input: Option<Payloads>,
    #[prost(message, optional, tag = "6")]
    pub workflow_execution_timeout: Option<Duration>,
    #[prost(message, optional, tag = "7")]
    pub workflow_run_timeout: Option<Duration>,
    #[prost(message, optional, tag = "8")]
    pub workflow_task_timeout: Option<Duration>,
    #[prost(string, tag = "9")]
    pub identity: String,
    #[prost(string, tag = "10")]
    pub request_id: String,
    #[prost(int32, tag = "11")]
    pub workflow_id_reuse_policy: i32,
    #[prost(message, optional, tag = "12")]
    pub retry_policy: Option<RetryPolicy>,
    #[prost(string, tag = "13")]
    pub cron_schedule: String,
    #[prost(message, optional, tag = "14")]
    pub memo: Option<Memo>,
    #[prost(message, optional, tag = "15")]
    pub search_attributes: Option<SearchAttributes>,
    #[prost(message, optional, tag = "16")]
    pub header: Option<Header>,
    #[prost(int32, tag = "22")]
    pub workflow_id_conflict_policy: i32,
}

#[derive(Clone, PartialEq, Message)]
pub struct StartWorkflowExecutionResponse {
    #[prost(string, tag = "1")]
    pub run_id: String,
    #[prost(bool, tag = "3")]
    pub started: bool,
    #[prost(int32, tag = "5")]
    pub status: i32,
}

#[derive(Clone, PartialEq, Message)]
pub struct GetWorkflowExecutionHistoryRequest {
    #[prost(string, tag = "1")]
    pub namespace: String,
    #[prost(message, optional, tag = "2")]
    pub execution: Option<WorkflowExecution>,
    #[prost(int32, tag = "3")]
    pub maximum_page_size: i32,
    #[prost(bytes = "vec", tag = "4")]
    pub next_page_token: Vec<u8>,
    #[prost(bool, tag = "5")]
    pub wait_new_event: bool,
    #[prost(int32, tag = "6")]
    pub history_event_filter_type: i32,
}

#[derive(Clone, PartialEq, Message)]
pub struct GetWorkflowExecutionHistoryResponse {
    #[prost(message, optional, tag = "1")]
    pub history: Option<History>,
    #[prost(bytes = "vec", tag = "3")]
    pub next_page_token: Vec<u8>,
    #[prost(bool, tag = "4")]
    pub archived: bool,
}

#[derive(Clone, PartialEq, Message)]
pub struct DescribeWorkflowExecutionRequest {
    #[prost(string, tag = "1")]
    pub namespace: String,
    #[prost(message, optional, tag = "2")]
    pub execution: Option<WorkflowExecution>,
}

#[derive(Clone, PartialEq, Message)]
pub struct DescribeWorkflowExecutionResponse {
    #[prost(message, optional, tag = "2")]
    pub workflow_execution_info: Option<WorkflowExecutionInfo>,
    #[prost(message, repeated, tag = "3")]
    pub pending_activities: Vec<PendingActivityInfo>,
    #[prost(message, optional, tag = "5")]
    pub pending_workflow_task: Option<PendingWorkflowTaskInfo>,
}

#[derive(Clone, PartialEq, Message)]
pub struct SignalWorkflowExecutionRequest {
    #[prost(string, tag = "1")]
    pub namespace: String,
    #[prost(message, optional, tag = "2")]
    pub workflow_execution: Option<WorkflowExecution>,
    #[prost(string, tag = "3")]
    pub signal_name: String,
    #[prost(message, optional, tag = "4")]
    pub input: Option<Payloads>,
    #[prost(string, tag = "5")]
    pub identity: String,
    #[prost(string, tag = "6")]
    pub request_id: String,
    #[prost(string, tag = "7")]
    pub control: String,
    #[prost(message, optional, tag = "8")]
    pub header: Option<Header>,
}

#[derive(Clone, PartialEq, Message)]
pub struct SignalWorkflowExecutionResponse {}

#[derive(Clone, PartialEq, Message)]
pub struct RequestCancelWorkflowExecutionRequest {
    #[prost(string, tag = "1")]
    pub namespace: String,
    #[prost(message, optional, tag = "2")]
    pub workflow_execution: Option<WorkflowExecution>,
    #[prost(string, tag = "3")]
    pub identity: String,
    #[prost(string, tag = "4")]
    pub request_id: String,
    #[prost(string, tag = "5")]
    pub first_execution_run_id: String,
    #[prost(string, tag = "6")]
    pub reason: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct RequestCancelWorkflowExecutionResponse {}

#[derive(Clone, PartialEq, Message)]
pub struct TerminateWorkflowExecutionRequest {
    #[prost(string, tag = "1")]
    pub namespace: String,
    #[prost(message, optional, tag = "2")]
    pub workflow_execution: Option<WorkflowExecution>,
    #[prost(string, tag = "3")]
    pub reason: String,
    #[prost(message, optional, tag = "4")]
    pub details: Option<Payloads>,
    #[prost(string, tag = "5")]
    pub identity: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct TerminateWorkflowExecutionResponse {}

#[derive(Clone, PartialEq, Message)]
pub struct PollWorkflowTaskQueueRequest {
    #[prost(string, tag = "1")]
    pub namespace: String,
    #[prost(message, optional, tag = "2")]
    pub task_queue: Option<TaskQueue>,
    #[prost(string, tag = "3")]
    pub identity: String,
    #[prost(string, tag = "4")]
    pub binary_checksum: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct PollWorkflowTaskQueueResponse {
    #[prost(bytes = "vec", tag = "1")]
    pub task_token: Vec<u8>,
    #[prost(message, optional, tag = "2")]
    pub workflow_execution: Option<WorkflowExecution>,
    #[prost(message, optional, tag = "3")]
    pub workflow_type: Option<WorkflowType>,
    #[prost(int64, tag = "4")]
    pub previous_started_event_id: i64,
    #[prost(int64, tag = "5")]
    pub started_event_id: i64,
    #[prost(int32, tag = "6")]
    pub attempt: i32,
    #[prost(int64, tag = "7")]
    pub backlog_count_hint: i64,
    #[prost(message, optional, tag = "8")]
    pub history: Option<History>,
    #[prost(bytes = "vec", tag = "9")]
    pub next_page_token: Vec<u8>,
    #[prost(message, optional, tag = "11")]
    pub workflow_execution_task_queue: Option<TaskQueue>,
    #[prost(message, optional, tag = "12")]
    pub scheduled_time: Option<Timestamp>,
    #[prost(message, optional, tag = "13")]
    pub started_time: Option<Timestamp>,
}

#[derive(Clone, PartialEq, Message)]
pub struct RespondWorkflowTaskCompletedRequest {
    #[prost(bytes = "vec", tag = "1")]
    pub task_token: Vec<u8>,
    #[prost(message, repeated, tag = "2")]
    pub commands: Vec<Command>,
    #[prost(string, tag = "3")]
    pub identity: String,
    #[prost(message, optional, tag = "4")]
    pub sticky_attributes: Option<StickyExecutionAttributes>,
    #[prost(bool, tag = "5")]
    pub return_new_workflow_task: bool,
    #[prost(bool, tag = "6")]
    pub force_create_new_workflow_task: bool,
    #[prost(string, tag = "7")]
    pub binary_checksum: String,
    #[prost(string, tag = "9")]
    pub namespace: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct RespondWorkflowTaskCompletedResponse {
    #[prost(message, optional, tag = "1")]
    pub workflow_task: Option<PollWorkflowTaskQueueResponse>,
    #[prost(message, repeated, tag = "2")]
    pub activity_tasks: Vec<PollActivityTaskQueueResponse>,
}

#[derive(Clone, PartialEq, Message)]
pub struct RespondWorkflowTaskFailedRequest {
    #[prost(bytes = "vec", tag = "1")]
    pub task_token: Vec<u8>,
    #[prost(int32, tag = "2")]
    pub cause: i32,
    #[prost(message, optional, tag = "3")]
    pub failure: Option<Failure>,
    #[prost(string, tag = "4")]
    pub identity: String,
    #[prost(string, tag = "5")]
    pub binary_checksum: String,
    #[prost(string, tag = "6")]
    pub namespace: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct RespondWorkflowTaskFailedResponse {}

#[derive(Clone, PartialEq, Message)]
pub struct PollActivityTaskQueueRequest {
    #[prost(string, tag = "1")]
    pub namespace: String,
    #[prost(message, optional, tag = "2")]
    pub task_queue: Option<TaskQueue>,
    #[prost(string, tag = "3")]
    pub identity: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct PollActivityTaskQueueResponse {
    #[prost(bytes = "vec", tag = "1")]
    pub task_token: Vec<u8>,
    #[prost(string, tag = "2")]
    pub workflow_namespace: String,
    #[prost(message, optional, tag = "3")]
    pub workflow_type: Option<WorkflowType>,
    #[prost(message, optional, tag = "4")]
    pub workflow_execution: Option<WorkflowExecution>,
    #[prost(message, optional, tag = "5")]
    pub activity_type: Option<ActivityType>,
    #[prost(string, tag = "6")]
    pub activity_id: String,
    #[prost(message, optional, tag = "7")]
    pub header: Option<Header>,
    #[prost(message, optional, tag = "8")]
    pub input: Option<Payloads>,
    #[prost(message, optional, tag = "9")]
    pub heartbeat_details: Option<Payloads>,
    #[prost(message, optional, tag = "10")]
    pub scheduled_time: Option<Timestamp>,
    #[prost(message, optional, tag = "11")]
    pub current_attempt_scheduled_time: Option<Timestamp>,
    #[prost(message, optional, tag = "12")]
    pub started_time: Option<Timestamp>,
    #[prost(int32, tag = "13")]
    pub attempt: i32,
    #[prost(message, optional, tag = "14")]
    pub schedule_to_close_timeout: Option<Duration>,
    #[prost(message, optional, tag = "15")]
    pub start_to_close_timeout: Option<Duration>,
    #[prost(message, optional, tag = "16")]
    pub heartbeat_timeout: Option<Duration>,
    #[prost(message, optional, tag = "17")]
    pub retry_policy: Option<RetryPolicy>,
}

#[derive(Clone, PartialEq, Message)]
pub struct RespondActivityTaskCompletedRequest {
    #[prost(bytes = "vec", tag = "1")]
    pub task_token: Vec<u8>,
    #[prost(message, optional, tag = "2")]
    pub result: Option<Payloads>,
    #[prost(string, tag = "3")]
    pub identity: String,
    #[prost(string, tag = "4")]
    pub namespace: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct RespondActivityTaskCompletedResponse {}

#[derive(Clone, PartialEq, Message)]
pub struct RespondActivityTaskFailedRequest {
    #[prost(bytes = "vec", tag = "1")]
    pub task_token: Vec<u8>,
    #[prost(message, optional, tag = "2")]
    pub failure: Option<Failure>,
    #[prost(string, tag = "3")]
    pub identity: String,
    #[prost(string, tag = "4")]
    pub namespace: String,
    #[prost(message, optional, tag = "5")]
    pub last_heartbeat_details: Option<Payloads>,
}

#[derive(Clone, PartialEq, Message)]
pub struct RespondActivityTaskFailedResponse {
    #[prost(message, repeated, tag = "1")]
    pub failures: Vec<Failure>,
}

#[derive(Clone, PartialEq, Message)]
pub struct RecordActivityTaskHeartbeatRequest {
    #[prost(bytes = "vec", tag = "1")]
    pub task_token: Vec<u8>,
    #[prost(message, optional, tag = "2")]
    pub details: Option<Payloads>,
    #[prost(string, tag = "3")]
    pub identity: String,
    #[prost(string, tag = "4")]
    pub namespace: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct RecordActivityTaskHeartbeatResponse {
    #[prost(bool, tag = "1")]
    pub cancel_requested: bool,
}

#[derive(Clone, PartialEq, Message)]
pub struct CreateScheduleRequest {
    #[prost(string, tag = "1")]
    pub namespace: String,
    #[prost(string, tag = "2")]
    pub schedule_id: String,
    #[prost(message, optional, tag = "3")]
    pub schedule: Option<Schedule>,
    #[prost(string, tag = "5")]
    pub identity: String,
    #[prost(string, tag = "6")]
    pub request_id: String,
    #[prost(message, optional, tag = "7")]
    pub memo: Option<Memo>,
    #[prost(message, optional, tag = "8")]
    pub search_attributes: Option<SearchAttributes>,
}

#[derive(Clone, PartialEq, Message)]
pub struct CreateScheduleResponse {
    #[prost(bytes = "vec", tag = "1")]
    pub conflict_token: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
pub struct DescribeScheduleRequest {
    #[prost(string, tag = "1")]
    pub namespace: String,
    #[prost(string, tag = "2")]
    pub schedule_id: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct DescribeScheduleResponse {
    #[prost(message, optional, tag = "1")]
    pub schedule: Option<Schedule>,
    #[prost(message, optional, tag = "2")]
    pub info: Option<ScheduleInfo>,
    #[prost(message, optional, tag = "3")]
    pub memo: Option<Memo>,
    #[prost(message, optional, tag = "4")]
    pub search_attributes: Option<SearchAttributes>,
    #[prost(bytes = "vec", tag = "5")]
    pub conflict_token: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
pub struct UpdateScheduleRequest {
    #[prost(string, tag = "1")]
    pub namespace: String,
    #[prost(string, tag = "2")]
    pub schedule_id: String,
    #[prost(message, optional, tag = "3")]
    pub schedule: Option<Schedule>,
    #[prost(bytes = "vec", tag = "4")]
    pub conflict_token: Vec<u8>,
    #[prost(string, tag = "5")]
    pub identity: String,
    #[prost(string, tag = "6")]
    pub request_id: String,
    #[prost(message, optional, tag = "7")]
    pub search_attributes: Option<SearchAttributes>,
    #[prost(message, optional, tag = "8")]
    pub memo: Option<Memo>,
}

#[derive(Clone, PartialEq, Message)]
pub struct UpdateScheduleResponse {}

#[derive(Clone, PartialEq, Message)]
pub struct DeleteScheduleRequest {
    #[prost(string, tag = "1")]
    pub namespace: String,
    #[prost(string, tag = "2")]
    pub schedule_id: String,
    #[prost(string, tag = "3")]
    pub identity: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct DeleteScheduleResponse {}
