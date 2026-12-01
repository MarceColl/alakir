//! Internal DO addressing, typed RPC envelopes, cross-DO actor messages, and gRPC error mapping.

use alakir_sdk::{HttpResponse, ObjectKey};
use base64::Engine as _;
use prost::Message;
use serde::{Deserialize, Serialize};

use crate::wire;

/// Reserved Alakir worker name dispatched directly to [`crate::TemporalNativeActor`].
pub const TEMPORAL_WORKER: &str = "_temporal";

pub const CLASS_NAMESPACE: &str = "Namespace";
pub const CLASS_WORKFLOW: &str = "Workflow";
pub const CLASS_TASK_QUEUE: &str = "TaskQueue";
pub const CLASS_SCHEDULE: &str = "Schedule";

/// Header injected by the gRPC frontend carrying deterministic `now_ms` into pure DO steps.
pub const HEADER_NOW_MS: &str = "x-temporal-now-ms";

pub fn namespace_key(namespace: &str) -> ObjectKey {
    ObjectKey::new(TEMPORAL_WORKER, CLASS_NAMESPACE, namespace)
}

pub fn workflow_key(namespace: &str, workflow_id: &str) -> ObjectKey {
    ObjectKey::new(
        TEMPORAL_WORKER,
        CLASS_WORKFLOW,
        format!("{namespace}/{workflow_id}"),
    )
}

pub fn task_queue_key(namespace: &str, task_queue: &str) -> ObjectKey {
    ObjectKey::new(
        TEMPORAL_WORKER,
        CLASS_TASK_QUEUE,
        format!("{namespace}/{task_queue}"),
    )
}

pub fn schedule_key(namespace: &str, schedule_id: &str) -> ObjectKey {
    ObjectKey::new(
        TEMPORAL_WORKER,
        CLASS_SCHEDULE,
        format!("{namespace}/{schedule_id}"),
    )
}

/// Opaque task token exchanged between Alakir and Temporal workers on Poll/Respond RPCs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskToken {
    pub namespace: String,
    pub workflow_id: String,
    pub run_id: String,
    pub scheduled_event_id: i64,
    pub started_event_id: i64,
    pub attempt: i32,
    pub kind: TaskTokenKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TaskTokenKind {
    Workflow,
    Activity,
}

impl TaskToken {
    pub fn encode(&self) -> Vec<u8> {
        serde_json::to_vec(self).unwrap_or_default()
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, TemporalError> {
        serde_json::from_slice(bytes)
            .map_err(|e| TemporalError::invalid_argument(format!("invalid task token: {e}")))
    }
}

/// Standard gRPC status codes used by Temporal SDKs.
pub mod grpc_code {
    pub const OK: i32 = 0;
    pub const INVALID_ARGUMENT: i32 = 3;
    pub const NOT_FOUND: i32 = 5;
    pub const ALREADY_EXISTS: i32 = 6;
    pub const PERMISSION_DENIED: i32 = 7;
    pub const RESOURCE_EXHAUSTED: i32 = 8;
    pub const FAILED_PRECONDITION: i32 = 9;
    pub const INTERNAL: i32 = 13;
    pub const UNAVAILABLE: i32 = 14;
}

/// Structured Temporal error that maps cleanly to gRPC status + `grpc-status-details-bin`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TemporalError {
    pub grpc_code: i32,
    pub message: String,
    pub detail_type_url: Option<String>,
    pub detail_b64: Option<String>,
}

impl TemporalError {
    pub fn invalid_argument(msg: impl Into<String>) -> Self {
        Self {
            grpc_code: grpc_code::INVALID_ARGUMENT,
            message: msg.into(),
            detail_type_url: None,
            detail_b64: None,
        }
    }

    pub fn not_found(msg: impl Into<String>) -> Self {
        let detail = wire::NotFoundFailure {
            current_cluster: "alakir".into(),
            active_cluster: "alakir".into(),
        };
        Self::with_detail(
            grpc_code::NOT_FOUND,
            msg,
            "type.googleapis.com/temporal.api.errordetails.v1.NotFoundFailure",
            detail.encode_to_vec(),
        )
    }

    pub fn namespace_not_found(ns: &str) -> Self {
        let detail = wire::NamespaceNotFoundFailure {
            namespace: ns.to_string(),
        };
        Self::with_detail(
            grpc_code::NOT_FOUND,
            format!("Namespace {ns} is not found."),
            "type.googleapis.com/temporal.api.errordetails.v1.NamespaceNotFoundFailure",
            detail.encode_to_vec(),
        )
    }

    pub fn namespace_already_exists(ns: &str) -> Self {
        let detail = wire::NamespaceAlreadyExistsFailure {};
        Self::with_detail(
            grpc_code::ALREADY_EXISTS,
            format!("Namespace {ns} already exists."),
            "type.googleapis.com/temporal.api.errordetails.v1.NamespaceAlreadyExistsFailure",
            detail.encode_to_vec(),
        )
    }

    pub fn workflow_already_started(
        workflow_id: &str,
        start_request_id: String,
        run_id: String,
    ) -> Self {
        let detail = wire::WorkflowExecutionAlreadyStartedFailure {
            start_request_id,
            run_id,
        };
        Self::with_detail(
            grpc_code::ALREADY_EXISTS,
            format!("Workflow execution is already running. WorkflowId: {workflow_id}"),
            "type.googleapis.com/temporal.api.errordetails.v1.WorkflowExecutionAlreadyStartedFailure",
            detail.encode_to_vec(),
        )
    }

    pub fn schedule_already_exists(schedule_id: &str) -> Self {
        let detail = wire::WorkflowExecutionAlreadyStartedFailure {
            start_request_id: String::new(),
            run_id: format!("schedule-{schedule_id}"),
        };
        Self::with_detail(
            grpc_code::ALREADY_EXISTS,
            format!("Schedule {schedule_id} already exists."),
            "type.googleapis.com/temporal.api.errordetails.v1.WorkflowExecutionAlreadyStartedFailure",
            detail.encode_to_vec(),
        )
    }

    pub fn resource_exhausted(msg: impl Into<String>) -> Self {
        Self {
            grpc_code: grpc_code::RESOURCE_EXHAUSTED,
            message: msg.into(),
            detail_type_url: None,
            detail_b64: None,
        }
    }

    pub fn failed_precondition(msg: impl Into<String>) -> Self {
        Self {
            grpc_code: grpc_code::FAILED_PRECONDITION,
            message: msg.into(),
            detail_type_url: None,
            detail_b64: None,
        }
    }

    fn with_detail(
        grpc_code: i32,
        msg: impl Into<String>,
        type_url: &str,
        detail_bytes: Vec<u8>,
    ) -> Self {
        Self {
            grpc_code,
            message: msg.into(),
            detail_type_url: Some(type_url.to_string()),
            detail_b64: Some(base64::engine::general_purpose::STANDARD_NO_PAD.encode(detail_bytes)),
        }
    }

    /// Encode the base64 `grpc-status-details-bin` trailer value.
    pub fn grpc_status_details_bin(&self) -> Option<String> {
        let type_url = self.detail_type_url.as_deref()?;
        let detail_bytes = self.detail_b64.as_deref().and_then(|s| {
            base64::engine::general_purpose::STANDARD_NO_PAD
                .decode(s)
                .ok()
        })?;
        Some(wire::encode_grpc_status_details(
            self.grpc_code,
            self.message.clone(),
            Some(type_url),
            Some(detail_bytes),
        ))
    }
}

/// Standardized envelope returned inside `HttpResponse` from `_temporal/*` DO calls.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind")]
pub enum TemporalReply {
    Ok {
        /// Base64-encoded protobuf response bytes for the gRPC method.
        proto_b64: String,
    },
    Err(TemporalError),
}

impl TemporalReply {
    pub fn ok_proto<M: Message>(msg: &M) -> HttpResponse {
        let reply = Self::Ok {
            proto_b64: base64::engine::general_purpose::STANDARD.encode(msg.encode_to_vec()),
        };
        HttpResponse::json(200, &reply)
    }

    pub fn ok_json<T: Serialize>(val: &T) -> HttpResponse {
        HttpResponse::json(200, val)
    }

    pub fn err(e: TemporalError) -> HttpResponse {
        let status = match e.grpc_code {
            grpc_code::NOT_FOUND => 404,
            grpc_code::ALREADY_EXISTS => 409,
            grpc_code::INVALID_ARGUMENT => 400,
            grpc_code::RESOURCE_EXHAUSTED => 429,
            grpc_code::FAILED_PRECONDITION => 412,
            _ => 500,
        };
        HttpResponse::json(status, &Self::Err(e))
    }

    pub fn decode_proto<M: Message + Default>(resp: &HttpResponse) -> Result<M, TemporalError> {
        let reply: Self = serde_json::from_slice(&resp.body)
            .map_err(|e| TemporalError::invalid_argument(format!("bad temporal reply: {e}")))?;
        match reply {
            Self::Ok { proto_b64 } => {
                let bytes = base64::engine::general_purpose::STANDARD
                    .decode(&proto_b64)
                    .map_err(|e| TemporalError::invalid_argument(format!("bad reply b64: {e}")))?;
                M::decode(bytes.as_slice())
                    .map_err(|e| TemporalError::invalid_argument(format!("bad reply proto: {e}")))
            }
            Self::Err(e) => Err(e),
        }
    }
}

/// Request sent to `_temporal/Workflow/{ns}/{wf_id}` when a worker pops a workflow task.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StartWorkflowTaskReq {
    pub run_id: String,
    pub scheduled_event_id: i64,
    pub identity: String,
    pub backlog_count_hint: i64,
}

/// Request sent to `_temporal/Workflow/{ns}/{wf_id}` when a worker pops an activity task.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StartActivityTaskReq {
    pub run_id: String,
    pub scheduled_event_id: i64,
    pub attempt: i32,
    pub identity: String,
}

/// Request sent to `_temporal/TaskQueue/{ns}/{queue}` to pop the next queued task.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PopTaskReq {
    pub identity: String,
}

/// Response from `_temporal/TaskQueue/{ns}/{queue}` pop.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PopWorkflowTaskResp {
    pub task: Option<QueuedWorkflowTask>,
    pub backlog_count: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PopActivityTaskResp {
    pub task: Option<QueuedActivityTask>,
    pub backlog_count: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueuedWorkflowTask {
    pub namespace: String,
    pub workflow_id: String,
    pub run_id: String,
    pub scheduled_event_id: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueuedActivityTask {
    pub namespace: String,
    pub workflow_id: String,
    pub run_id: String,
    pub scheduled_event_id: i64,
    pub attempt: i32,
}

/// Cross-DO durable messages delivered via `Cmd::send_do` (Temporal's Transfer Queue).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum TemporalActorMsg {
    EnqueueWorkflowTask {
        task: QueuedWorkflowTask,
    },
    EnqueueActivityTask {
        task: QueuedActivityTask,
    },
    StartChildWorkflow {
        now_ms: u64,
        parent_namespace: String,
        parent_workflow_id: String,
        parent_run_id: String,
        parent_initiated_event_id: i64,
        /// Encoded `StartWorkflowExecutionRequest` proto bytes.
        start_req_proto: Vec<u8>,
    },
    ChildWorkflowStarted {
        now_ms: u64,
        parent_run_id: String,
        initiated_event_id: i64,
        child_namespace: String,
        child_workflow_id: String,
        child_run_id: String,
        child_workflow_type: String,
    },
    ChildWorkflowStartFailed {
        now_ms: u64,
        parent_run_id: String,
        initiated_event_id: i64,
        child_namespace: String,
        child_workflow_id: String,
        child_workflow_type: String,
        cause: i32,
    },
    ChildWorkflowClosed {
        now_ms: u64,
        parent_run_id: String,
        initiated_event_id: i64,
        child_namespace: String,
        child_workflow_id: String,
        child_run_id: String,
        child_workflow_type: String,
        status: i32,
        /// Encoded `Payloads` (for Completed/Canceled) or `Failure` (for Failed).
        payload_proto: Option<Vec<u8>>,
    },
    SignalExternalWorkflow {
        now_ms: u64,
        source_namespace: String,
        source_workflow_id: String,
        source_run_id: String,
        source_initiated_event_id: i64,
        target_run_id: String,
        signal_name: String,
        input_proto: Option<Vec<u8>>,
    },
    ExternalSignalDelivered {
        now_ms: u64,
        source_run_id: String,
        initiated_event_id: i64,
        target_namespace: String,
        target_workflow_id: String,
        target_run_id: String,
    },
    ScheduleStartWorkflow {
        now_ms: u64,
        schedule_namespace: String,
        schedule_id: String,
        /// Encoded `StartWorkflowExecutionRequest` proto bytes.
        start_req_proto: Vec<u8>,
    },
    ScheduledWorkflowClosed {
        now_ms: u64,
        workflow_id: String,
        run_id: String,
        status: i32,
    },
}

/// Pure helper to generate a deterministic UUID-v4-formatted run ID without OS randomness.
pub fn deterministic_run_id(namespace: &str, workflow_id: &str, seq: u64, now_ms: u64) -> String {
    let mut h1: u64 = 0xcbf2_9ce4_8422_2325;
    let mut h2: u64 = 0x9e37_79b9_7f4a_7c15;
    for chunk in [
        namespace.as_bytes(),
        b"/",
        workflow_id.as_bytes(),
        &seq.to_le_bytes(),
        &now_ms.to_le_bytes(),
    ] {
        for &b in chunk {
            h1 ^= u64::from(b);
            h1 = h1.wrapping_mul(0x0100_0000_01b3);
            h2 = h2
                .wrapping_mul(6364136223846793005)
                .wrapping_add(u64::from(b) ^ seq);
        }
    }
    let a = (h1 >> 32) as u32;
    let b = ((h1 >> 16) & 0xffff) as u16;
    let c = ((h1 & 0x0fff) as u16) | 0x4000;
    let d = (((h2 >> 48) & 0x3fff) as u16) | 0x8000;
    let e = h2 & 0x0000_ffff_ffff_ffff;
    format!("{a:08x}-{b:04x}-{c:04x}-{d:04x}-{e:012x}")
}
