//! Native HTTP/2 gRPC frontend (`:7233`) implementing Temporal's
//! `temporal.api.workflowservice.v1.WorkflowService` directly on top of Alakir's
//! Multi-Raft + S3 PageServer Durable Object shards (`_temporal/*`).
//!
//! Built on Alakir's existing `hyper` HTTP/2 server + `prost` (zero `tonic`/`protoc` bloat),
//! emitting exact HTTP/2 gRPC trailers (`grpc-status`, `grpc-message`, `grpc-status-details-bin`)
//! compatible with `go.temporal.io/sdk v1.43.0`, TypeScript, Python, and Rust SDKs.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use alakir_core::do_shard::ObjectKey;
use alakir_sdk::{HttpRequest as SdkHttpRequest, HttpResponse as SdkHttpResponse};
use alakir_temporal::protocol::{
    HEADER_NOW_MS, PopActivityTaskResp, PopTaskReq, PopWorkflowTaskResp, StartActivityTaskReq,
    StartWorkflowTaskReq, TaskToken, TemporalError, TemporalReply, grpc_code, namespace_key,
    schedule_key, task_queue_key, workflow_key,
};
use alakir_temporal::wire;
use bytes::{BufMut, Bytes, BytesMut};
use http_body_util::BodyExt;
use hyper::body::{Body, Frame, Incoming};
use hyper::header::{HeaderName, HeaderValue};
use hyper::server::conn::http2;
use hyper::service::service_fn;
use hyper::{HeaderMap, Request, Response, StatusCode};
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use prost::Message;
use tokio::net::TcpListener;
use tokio::sync::watch;

use crate::do_backend::DoGateway;
use crate::do_runtime::{DoExecError, DoRuntime};

const LONG_POLL_TIMEOUT: Duration = Duration::from_secs(20);
const LONG_POLL_FALLBACK_TICK: Duration = Duration::from_millis(120);
const DO_CALL_TIMEOUT: Duration = Duration::from_secs(8);

/// Spawn the Temporal gRPC HTTP/2 listener on `bind_addr`, returning the bound `SocketAddr`.
pub async fn spawn_temporal_grpc(
    bind_addr: SocketAddr,
    do_gateway: Arc<DoGateway>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> io::Result<SocketAddr> {
    let listener = TcpListener::bind(bind_addr).await?;
    let local_addr = listener.local_addr()?;

    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                }
                accept = listener.accept() => {
                    let Ok((stream, _peer)) = accept else {
                        continue;
                    };
                    let _ = stream.set_nodelay(true);
                    let gw = do_gateway.clone();
                    tokio::spawn(async move {
                        let io = TokioIo::new(stream);
                        let svc = service_fn(move |req: Request<Incoming>| {
                            let gw = gw.clone();
                            async move { Ok::<_, Infallible>(handle_grpc_request(gw, req).await) }
                        });
                        let mut h2 = http2::Builder::new(TokioExecutor::new());
                        h2.timer(TokioTimer::new());
                        h2.keep_alive_interval(Some(Duration::from_secs(30)));
                        let _ = h2.serve_connection(io, svc).await;
                    });
                }
            }
        }
    });

    Ok(local_addr)
}

// ---------------------------------------------------------------------------
// HTTP/2 gRPC Body with Trailers
// ---------------------------------------------------------------------------

struct GrpcBody {
    data: Option<Bytes>,
    trailers: Option<HeaderMap>,
}

impl GrpcBody {
    fn ok(proto_bytes: Vec<u8>) -> Self {
        let mut buf = BytesMut::with_capacity(5 + proto_bytes.len());
        buf.put_u8(0); // uncompressed
        buf.put_u32(proto_bytes.len() as u32);
        buf.put_slice(&proto_bytes);
        let mut trailers = HeaderMap::new();
        trailers.insert(
            HeaderName::from_static("grpc-status"),
            HeaderValue::from_static("0"),
        );
        Self {
            data: Some(buf.freeze()),
            trailers: Some(trailers),
        }
    }

    fn err(err: &TemporalError) -> Self {
        let mut trailers = HeaderMap::new();
        if let Ok(v) = HeaderValue::from_str(&err.grpc_code.to_string()) {
            trailers.insert(HeaderName::from_static("grpc-status"), v);
        }
        if let Ok(v) = HeaderValue::from_str(&percent_encode_grpc_message(&err.message)) {
            trailers.insert(HeaderName::from_static("grpc-message"), v);
        }
        if let Some(details_b64) = err.grpc_status_details_bin()
            && let Ok(v) = HeaderValue::from_str(&details_b64)
        {
            trailers.insert(HeaderName::from_static("grpc-status-details-bin"), v);
        }
        Self {
            data: None,
            trailers: Some(trailers),
        }
    }
}

impl Body for GrpcBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        if let Some(data) = self.data.take() {
            return Poll::Ready(Some(Ok(Frame::data(data))));
        }
        if let Some(trailers) = self.trailers.take() {
            return Poll::Ready(Some(Ok(Frame::trailers(trailers))));
        }
        Poll::Ready(None)
    }

    fn is_end_stream(&self) -> bool {
        self.data.is_none() && self.trailers.is_none()
    }
}

fn grpc_response(body: GrpcBody) -> Response<GrpcBody> {
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "application/grpc")
        .body(body)
        .unwrap()
}

fn percent_encode_grpc_message(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if (0x20..=0x7E).contains(&b) && b != b'%' {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

fn decode_grpc_frame(raw: &[u8]) -> Result<&[u8], TemporalError> {
    if raw.len() < 5 {
        return Err(TemporalError::invalid_argument(
            "gRPC frame shorter than 5 bytes",
        ));
    }
    let compressed = raw[0];
    if compressed != 0 {
        return Err(TemporalError {
            grpc_code: 12, // UNIMPLEMENTED
            message: "compressed gRPC requests are not supported".into(),
            detail_type_url: None,
            detail_b64: None,
        });
    }
    let len = u32::from_be_bytes([raw[1], raw[2], raw[3], raw[4]]) as usize;
    if raw.len() < 5 + len {
        return Err(TemporalError::invalid_argument("truncated gRPC frame"));
    }
    Ok(&raw[5..5 + len])
}

// ---------------------------------------------------------------------------
// RPC Router
// ---------------------------------------------------------------------------

async fn handle_grpc_request(gw: Arc<DoGateway>, req: Request<Incoming>) -> Response<GrpcBody> {
    let path = req.uri().path().to_string();
    let collected = match req.into_body().collect().await {
        Ok(c) => c.to_bytes(),
        Err(e) => {
            return grpc_response(GrpcBody::err(&TemporalError {
                grpc_code: grpc_code::INTERNAL,
                message: format!("failed reading gRPC body: {e}"),
                detail_type_url: None,
                detail_b64: None,
            }));
        }
    };
    let payload = match decode_grpc_frame(&collected) {
        Ok(p) => p,
        Err(e) => return grpc_response(GrpcBody::err(&e)),
    };

    let method = path
        .strip_prefix("/temporal.api.workflowservice.v1.WorkflowService/")
        .unwrap_or("");

    let res = match method {
        "GetSystemInfo" => Ok(handle_get_system_info()),
        "RegisterNamespace" => rpc_register_namespace(&gw, payload).await,
        "DescribeNamespace" => rpc_describe_namespace(&gw, payload).await,
        "StartWorkflowExecution" => rpc_start_workflow(&gw, payload).await,
        "GetWorkflowExecutionHistory" => rpc_get_history(&gw, payload).await,
        "DescribeWorkflowExecution" => rpc_describe_workflow(&gw, payload).await,
        "SignalWorkflowExecution" => rpc_signal_workflow(&gw, payload).await,
        "RequestCancelWorkflowExecution" => rpc_cancel_workflow(&gw, payload).await,
        "TerminateWorkflowExecution" => rpc_terminate_workflow(&gw, payload).await,
        "PollWorkflowTaskQueue" => rpc_poll_workflow_task(&gw, payload).await,
        "RespondWorkflowTaskCompleted" => rpc_respond_wft_completed(&gw, payload).await,
        "RespondWorkflowTaskFailed" => rpc_respond_wft_failed(&gw, payload).await,
        "PollActivityTaskQueue" => rpc_poll_activity_task(&gw, payload).await,
        "RespondActivityTaskCompleted" => rpc_respond_act_completed(&gw, payload).await,
        "RespondActivityTaskFailed" => rpc_respond_act_failed(&gw, payload).await,
        "RecordActivityTaskHeartbeat" => rpc_heartbeat_activity(&gw, payload).await,
        "CreateSchedule" => rpc_create_schedule(&gw, payload).await,
        "DescribeSchedule" => rpc_describe_schedule(&gw, payload).await,
        "UpdateSchedule" => rpc_update_schedule(&gw, payload).await,
        "DeleteSchedule" => rpc_delete_schedule(&gw, payload).await,
        other => Err(TemporalError {
            grpc_code: 12, // UNIMPLEMENTED
            message: format!("unimplemented Temporal RPC: {other}"),
            detail_type_url: None,
            detail_b64: None,
        }),
    };

    match res {
        Ok(bytes) => grpc_response(GrpcBody::ok(bytes)),
        Err(e) => grpc_response(GrpcBody::err(&e)),
    }
}

fn handle_get_system_info() -> Vec<u8> {
    wire::GetSystemInfoResponse {
        server_version: "1.25.0-alakir".into(),
        capabilities: Some(wire::GetSystemInfoCapabilities {
            signal_and_query_header: true,
            internal_error_differentiation: true,
            activity_failure_include_heartbeat: true,
            supports_schedules: true,
            encoded_failure_attributes: false,
            eager_workflow_start: false,
            sdk_metadata: true,
        }),
    }
    .encode_to_vec()
}

// ---------------------------------------------------------------------------
// Helpers to bridge `DoGateway` <-> `_temporal/*` DOs
// ---------------------------------------------------------------------------

fn to_core_key(k: alakir_sdk::ObjectKey) -> ObjectKey {
    ObjectKey::new(k.worker, k.class, k.id)
}

async fn call_temporal_do_raw(
    gw: &DoGateway,
    sdk_key: alakir_sdk::ObjectKey,
    path: &str,
    body: Vec<u8>,
) -> Result<SdkHttpResponse, TemporalError> {
    gw.ensure_shards_ready().await.map_err(|e| TemporalError {
        grpc_code: grpc_code::UNAVAILABLE,
        message: format!("DO shards not ready: {e}"),
        detail_type_url: None,
        detail_b64: None,
    })?;
    let key = to_core_key(sdk_key);
    let mut headers = BTreeMap::new();
    headers.insert(HEADER_NOW_MS.to_string(), DoRuntime::now_ms().to_string());
    let req = SdkHttpRequest {
        id: 0,
        method: "POST".into(),
        path: path.into(),
        query: BTreeMap::new(),
        headers,
        body,
    };
    let (_lsn, resp) = gw
        .invoke_http(&key, req, DO_CALL_TIMEOUT, true)
        .await
        .map_err(map_do_err)?;
    Ok(resp)
}

async fn call_temporal_do_proto<Resp: Message + Default>(
    gw: &DoGateway,
    sdk_key: alakir_sdk::ObjectKey,
    path: &str,
    body: Vec<u8>,
) -> Result<Resp, TemporalError> {
    let resp = call_temporal_do_raw(gw, sdk_key, path, body).await?;
    TemporalReply::decode_proto(&resp)
}

fn map_do_err(e: DoExecError) -> TemporalError {
    match e {
        DoExecError::NotFound(m) => TemporalError::not_found(m),
        DoExecError::Unavailable(m) | DoExecError::Conflict(m) => TemporalError {
            grpc_code: grpc_code::UNAVAILABLE,
            message: m,
            detail_type_url: None,
            detail_b64: None,
        },
        DoExecError::NotLeader { shard, .. } => TemporalError {
            grpc_code: grpc_code::UNAVAILABLE,
            message: format!("shard {} leader transition; retry", shard.0),
            detail_type_url: None,
            detail_b64: None,
        },
        other => TemporalError {
            grpc_code: grpc_code::INTERNAL,
            message: other.to_string(),
            detail_type_url: None,
            detail_b64: None,
        },
    }
}

fn decode_req<M: Message + Default>(payload: &[u8]) -> Result<M, TemporalError> {
    M::decode(payload)
        .map_err(|e| TemporalError::invalid_argument(format!("invalid protobuf request: {e}")))
}

fn non_empty_ns(ns: &str) -> &str {
    if ns.is_empty() { "default" } else { ns }
}

// ---------------------------------------------------------------------------
// Individual RPC implementations
// ---------------------------------------------------------------------------

async fn rpc_register_namespace(gw: &DoGateway, payload: &[u8]) -> Result<Vec<u8>, TemporalError> {
    let req: wire::RegisterNamespaceRequest = decode_req(payload)?;
    let ns = non_empty_ns(&req.namespace).to_string();
    let resp: wire::RegisterNamespaceResponse =
        call_temporal_do_proto(gw, namespace_key(&ns), "/register", payload.to_vec()).await?;
    Ok(resp.encode_to_vec())
}

async fn rpc_describe_namespace(gw: &DoGateway, payload: &[u8]) -> Result<Vec<u8>, TemporalError> {
    let req: wire::DescribeNamespaceRequest = decode_req(payload)?;
    let ns = non_empty_ns(&req.namespace).to_string();
    let resp: wire::DescribeNamespaceResponse =
        call_temporal_do_proto(gw, namespace_key(&ns), "/describe", payload.to_vec()).await?;
    Ok(resp.encode_to_vec())
}

async fn rpc_start_workflow(gw: &DoGateway, payload: &[u8]) -> Result<Vec<u8>, TemporalError> {
    let mut req: wire::StartWorkflowExecutionRequest = decode_req(payload)?;
    if req.namespace.is_empty() {
        req.namespace = "default".into();
    }
    let key = workflow_key(&req.namespace, &req.workflow_id);
    let resp: wire::StartWorkflowExecutionResponse =
        call_temporal_do_proto(gw, key, "/start", req.encode_to_vec()).await?;
    Ok(resp.encode_to_vec())
}

async fn rpc_get_history(gw: &DoGateway, payload: &[u8]) -> Result<Vec<u8>, TemporalError> {
    let req: wire::GetWorkflowExecutionHistoryRequest = decode_req(payload)?;
    let ns = non_empty_ns(&req.namespace);
    let wf_id = req
        .execution
        .as_ref()
        .map(|e| e.workflow_id.as_str())
        .unwrap_or("");
    if wf_id.is_empty() {
        return Err(TemporalError::invalid_argument("workflow_id is required"));
    }
    let sdk_key = workflow_key(ns, wf_id);
    let core_key = to_core_key(sdk_key.clone());

    if !req.wait_new_event {
        let resp: wire::GetWorkflowExecutionHistoryResponse =
            call_temporal_do_proto(gw, sdk_key, "/history", payload.to_vec()).await?;
        return Ok(resp.encode_to_vec());
    }

    let deadline = tokio::time::Instant::now() + LONG_POLL_TIMEOUT;
    loop {
        let notify = gw.wakeup_notify(&core_key);
        let notified = notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        let resp: wire::GetWorkflowExecutionHistoryResponse =
            call_temporal_do_proto(gw, sdk_key.clone(), "/history", payload.to_vec()).await?;
        let has_events = resp.history.as_ref().is_some_and(|h| !h.events.is_empty());
        if has_events || tokio::time::Instant::now() >= deadline {
            return Ok(resp.encode_to_vec());
        }
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let wait = remaining.min(LONG_POLL_FALLBACK_TICK);
        let _ = tokio::time::timeout(wait, notified).await;
    }
}

async fn rpc_describe_workflow(gw: &DoGateway, payload: &[u8]) -> Result<Vec<u8>, TemporalError> {
    let req: wire::DescribeWorkflowExecutionRequest = decode_req(payload)?;
    let ns = non_empty_ns(&req.namespace);
    let wf_id = req
        .execution
        .as_ref()
        .map(|e| e.workflow_id.as_str())
        .unwrap_or("");
    if wf_id.is_empty() {
        return Err(TemporalError::invalid_argument("workflow_id is required"));
    }
    let resp: wire::DescribeWorkflowExecutionResponse =
        call_temporal_do_proto(gw, workflow_key(ns, wf_id), "/describe", payload.to_vec()).await?;
    Ok(resp.encode_to_vec())
}

async fn rpc_signal_workflow(gw: &DoGateway, payload: &[u8]) -> Result<Vec<u8>, TemporalError> {
    let req: wire::SignalWorkflowExecutionRequest = decode_req(payload)?;
    let ns = non_empty_ns(&req.namespace);
    let wf_id = req
        .workflow_execution
        .as_ref()
        .map(|e| e.workflow_id.as_str())
        .unwrap_or("");
    if wf_id.is_empty() {
        return Err(TemporalError::invalid_argument("workflow_id is required"));
    }
    let resp: wire::SignalWorkflowExecutionResponse =
        call_temporal_do_proto(gw, workflow_key(ns, wf_id), "/signal", payload.to_vec()).await?;
    Ok(resp.encode_to_vec())
}

async fn rpc_cancel_workflow(gw: &DoGateway, payload: &[u8]) -> Result<Vec<u8>, TemporalError> {
    let req: wire::RequestCancelWorkflowExecutionRequest = decode_req(payload)?;
    let ns = non_empty_ns(&req.namespace);
    let wf_id = req
        .workflow_execution
        .as_ref()
        .map(|e| e.workflow_id.as_str())
        .unwrap_or("");
    if wf_id.is_empty() {
        return Err(TemporalError::invalid_argument("workflow_id is required"));
    }
    let resp: wire::RequestCancelWorkflowExecutionResponse =
        call_temporal_do_proto(gw, workflow_key(ns, wf_id), "/cancel", payload.to_vec()).await?;
    Ok(resp.encode_to_vec())
}

async fn rpc_terminate_workflow(gw: &DoGateway, payload: &[u8]) -> Result<Vec<u8>, TemporalError> {
    let req: wire::TerminateWorkflowExecutionRequest = decode_req(payload)?;
    let ns = non_empty_ns(&req.namespace);
    let wf_id = req
        .workflow_execution
        .as_ref()
        .map(|e| e.workflow_id.as_str())
        .unwrap_or("");
    if wf_id.is_empty() {
        return Err(TemporalError::invalid_argument("workflow_id is required"));
    }
    let resp: wire::TerminateWorkflowExecutionResponse =
        call_temporal_do_proto(gw, workflow_key(ns, wf_id), "/terminate", payload.to_vec()).await?;
    Ok(resp.encode_to_vec())
}

async fn rpc_poll_workflow_task(gw: &DoGateway, payload: &[u8]) -> Result<Vec<u8>, TemporalError> {
    let req: wire::PollWorkflowTaskQueueRequest = decode_req(payload)?;
    let ns = non_empty_ns(&req.namespace).to_string();
    let Some(tq) = req.task_queue.as_ref() else {
        return Err(TemporalError::invalid_argument("task_queue is required"));
    };

    // Sticky workflow task pollers are parked cleanly; all tasks dispatch on the normal queue
    // with full history replay (100% spec-compliant for all Temporal SDKs).
    if tq.kind == wire::task_queue_kind::STICKY {
        tokio::time::sleep(LONG_POLL_TIMEOUT).await;
        return Ok(wire::PollWorkflowTaskQueueResponse::default().encode_to_vec());
    }

    let queue_name = tq.canonical_name().to_string();
    let tq_sdk_key = task_queue_key(&ns, &queue_name);
    let tq_core_key = to_core_key(tq_sdk_key.clone());
    let pop_body = serde_json::to_vec(&PopTaskReq {
        identity: req.identity.clone(),
    })
    .unwrap_or_default();

    let deadline = tokio::time::Instant::now() + LONG_POLL_TIMEOUT;
    loop {
        let notify = gw.wakeup_notify(&tq_core_key);
        let notified = notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        let pop_resp =
            call_temporal_do_raw(gw, tq_sdk_key.clone(), "/pop_workflow", pop_body.clone()).await?;
        let popped: PopWorkflowTaskResp = serde_json::from_slice(&pop_resp.body)
            .map_err(|e| TemporalError::invalid_argument(format!("bad pop_workflow resp: {e}")))?;

        if let Some(task) = popped.task {
            let start_body = serde_json::to_vec(&StartWorkflowTaskReq {
                run_id: task.run_id,
                scheduled_event_id: task.scheduled_event_id,
                identity: req.identity.clone(),
                backlog_count_hint: popped.backlog_count,
            })
            .unwrap_or_default();
            match call_temporal_do_proto::<wire::PollWorkflowTaskQueueResponse>(
                gw,
                workflow_key(&task.namespace, &task.workflow_id),
                "/start_workflow_task",
                start_body,
            )
            .await
            {
                Ok(resp) => return Ok(resp.encode_to_vec()),
                Err(e) if e.grpc_code == grpc_code::NOT_FOUND => {
                    // Task was already handled or run closed; pop next queued item immediately.
                    continue;
                }
                Err(e) => return Err(e),
            }
        }

        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Ok(wire::PollWorkflowTaskQueueResponse::default().encode_to_vec());
        }
        let _ = tokio::time::timeout(remaining.min(LONG_POLL_FALLBACK_TICK), notified).await;
    }
}

async fn rpc_respond_wft_completed(
    gw: &DoGateway,
    payload: &[u8],
) -> Result<Vec<u8>, TemporalError> {
    let req: wire::RespondWorkflowTaskCompletedRequest = decode_req(payload)?;
    let tok = TaskToken::decode(&req.task_token)?;
    let resp: wire::RespondWorkflowTaskCompletedResponse = call_temporal_do_proto(
        gw,
        workflow_key(&tok.namespace, &tok.workflow_id),
        "/respond_workflow_task_completed",
        payload.to_vec(),
    )
    .await?;
    Ok(resp.encode_to_vec())
}

async fn rpc_respond_wft_failed(gw: &DoGateway, payload: &[u8]) -> Result<Vec<u8>, TemporalError> {
    let req: wire::RespondWorkflowTaskFailedRequest = decode_req(payload)?;
    let tok = TaskToken::decode(&req.task_token)?;
    let resp: wire::RespondWorkflowTaskFailedResponse = call_temporal_do_proto(
        gw,
        workflow_key(&tok.namespace, &tok.workflow_id),
        "/respond_workflow_task_failed",
        payload.to_vec(),
    )
    .await?;
    Ok(resp.encode_to_vec())
}

async fn rpc_poll_activity_task(gw: &DoGateway, payload: &[u8]) -> Result<Vec<u8>, TemporalError> {
    let req: wire::PollActivityTaskQueueRequest = decode_req(payload)?;
    let ns = non_empty_ns(&req.namespace).to_string();
    let Some(tq) = req.task_queue.as_ref() else {
        return Err(TemporalError::invalid_argument("task_queue is required"));
    };
    let queue_name = tq.canonical_name().to_string();
    let tq_sdk_key = task_queue_key(&ns, &queue_name);
    let tq_core_key = to_core_key(tq_sdk_key.clone());
    let pop_body = serde_json::to_vec(&PopTaskReq {
        identity: req.identity.clone(),
    })
    .unwrap_or_default();

    let deadline = tokio::time::Instant::now() + LONG_POLL_TIMEOUT;
    loop {
        let notify = gw.wakeup_notify(&tq_core_key);
        let notified = notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        let pop_resp =
            call_temporal_do_raw(gw, tq_sdk_key.clone(), "/pop_activity", pop_body.clone()).await?;
        let popped: PopActivityTaskResp = serde_json::from_slice(&pop_resp.body)
            .map_err(|e| TemporalError::invalid_argument(format!("bad pop_activity resp: {e}")))?;

        if let Some(task) = popped.task {
            let start_body = serde_json::to_vec(&StartActivityTaskReq {
                run_id: task.run_id,
                scheduled_event_id: task.scheduled_event_id,
                attempt: task.attempt,
                identity: req.identity.clone(),
            })
            .unwrap_or_default();
            match call_temporal_do_proto::<wire::PollActivityTaskQueueResponse>(
                gw,
                workflow_key(&task.namespace, &task.workflow_id),
                "/start_activity_task",
                start_body,
            )
            .await
            {
                Ok(resp) => return Ok(resp.encode_to_vec()),
                Err(e) if e.grpc_code == grpc_code::NOT_FOUND => continue,
                Err(e) => return Err(e),
            }
        }

        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Ok(wire::PollActivityTaskQueueResponse::default().encode_to_vec());
        }
        let _ = tokio::time::timeout(remaining.min(LONG_POLL_FALLBACK_TICK), notified).await;
    }
}

async fn rpc_respond_act_completed(
    gw: &DoGateway,
    payload: &[u8],
) -> Result<Vec<u8>, TemporalError> {
    let req: wire::RespondActivityTaskCompletedRequest = decode_req(payload)?;
    let tok = TaskToken::decode(&req.task_token)?;
    let resp: wire::RespondActivityTaskCompletedResponse = call_temporal_do_proto(
        gw,
        workflow_key(&tok.namespace, &tok.workflow_id),
        "/respond_activity_task_completed",
        payload.to_vec(),
    )
    .await?;
    Ok(resp.encode_to_vec())
}

async fn rpc_respond_act_failed(gw: &DoGateway, payload: &[u8]) -> Result<Vec<u8>, TemporalError> {
    let req: wire::RespondActivityTaskFailedRequest = decode_req(payload)?;
    let tok = TaskToken::decode(&req.task_token)?;
    let resp: wire::RespondActivityTaskFailedResponse = call_temporal_do_proto(
        gw,
        workflow_key(&tok.namespace, &tok.workflow_id),
        "/respond_activity_task_failed",
        payload.to_vec(),
    )
    .await?;
    Ok(resp.encode_to_vec())
}

async fn rpc_heartbeat_activity(gw: &DoGateway, payload: &[u8]) -> Result<Vec<u8>, TemporalError> {
    let req: wire::RecordActivityTaskHeartbeatRequest = decode_req(payload)?;
    let tok = TaskToken::decode(&req.task_token)?;
    let resp: wire::RecordActivityTaskHeartbeatResponse = call_temporal_do_proto(
        gw,
        workflow_key(&tok.namespace, &tok.workflow_id),
        "/heartbeat_activity",
        payload.to_vec(),
    )
    .await?;
    Ok(resp.encode_to_vec())
}

async fn rpc_create_schedule(gw: &DoGateway, payload: &[u8]) -> Result<Vec<u8>, TemporalError> {
    let mut req: wire::CreateScheduleRequest = decode_req(payload)?;
    if req.namespace.is_empty() {
        req.namespace = "default".into();
    }
    let key = schedule_key(&req.namespace, &req.schedule_id);
    let resp: wire::CreateScheduleResponse =
        call_temporal_do_proto(gw, key, "/create", req.encode_to_vec()).await?;
    Ok(resp.encode_to_vec())
}

async fn rpc_describe_schedule(gw: &DoGateway, payload: &[u8]) -> Result<Vec<u8>, TemporalError> {
    let req: wire::DescribeScheduleRequest = decode_req(payload)?;
    let ns = non_empty_ns(&req.namespace);
    let resp: wire::DescribeScheduleResponse = call_temporal_do_proto(
        gw,
        schedule_key(ns, &req.schedule_id),
        "/describe",
        payload.to_vec(),
    )
    .await?;
    Ok(resp.encode_to_vec())
}

async fn rpc_update_schedule(gw: &DoGateway, payload: &[u8]) -> Result<Vec<u8>, TemporalError> {
    let mut req: wire::UpdateScheduleRequest = decode_req(payload)?;
    if req.namespace.is_empty() {
        req.namespace = "default".into();
    }
    let key = schedule_key(&req.namespace, &req.schedule_id);
    let resp: wire::UpdateScheduleResponse =
        call_temporal_do_proto(gw, key, "/update", req.encode_to_vec()).await?;
    Ok(resp.encode_to_vec())
}

async fn rpc_delete_schedule(gw: &DoGateway, payload: &[u8]) -> Result<Vec<u8>, TemporalError> {
    let req: wire::DeleteScheduleRequest = decode_req(payload)?;
    let ns = non_empty_ns(&req.namespace);
    let resp: wire::DeleteScheduleResponse = call_temporal_do_proto(
        gw,
        schedule_key(ns, &req.schedule_id),
        "/delete",
        payload.to_vec(),
    )
    .await?;
    Ok(resp.encode_to_vec())
}
