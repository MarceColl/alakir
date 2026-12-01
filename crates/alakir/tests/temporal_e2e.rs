//! End-to-end integration test for Mini-Temporal HTTP/2 gRPC server (`:7233`)
//! on a live Alakir daemon: verifies gRPC framing, `grpc-status-details-bin` typed errors,
//! lazy DO shard bootstrap, `Poll/Respond` long-poll wakeups, and auto-injected service env.

mod common;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use alakir::api::ApiClient;
use alakir::config::NodeConfig;
use alakir::daemon::spawn_daemon_with_ingress;
use alakir::ingress::IngressConfig;
use alakir::runtime::mock::MockRuntime;
use alakir::wg::mock::MockWgRuntime;
use alakir_temporal::wire;
use bytes::{BufMut, Bytes, BytesMut};
use http_body_util::{BodyExt, Full};
use hyper::Request;
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use prost::Message;

use common::{TempDir, engine_cfg, free_local_addr, make_spec, wait_until};

async fn grpc_call<Req: Message, Resp: Message + Default>(
    addr: std::net::SocketAddr,
    method: &str,
    req: &Req,
) -> Result<Resp, (i32, String, Option<String>)> {
    let mut connector = HttpConnector::new();
    connector.enforce_http(false);
    let client: Client<HttpConnector, Full<Bytes>> = Client::builder(TokioExecutor::new())
        .http2_only(true)
        .build(connector);

    let proto = req.encode_to_vec();
    let mut frame = BytesMut::with_capacity(5 + proto.len());
    frame.put_u8(0);
    frame.put_u32(proto.len() as u32);
    frame.put_slice(&proto);

    let uri = format!("http://{addr}/temporal.api.workflowservice.v1.WorkflowService/{method}");
    let http_req = Request::builder()
        .method("POST")
        .uri(&uri)
        .header("content-type", "application/grpc")
        .header("te", "trailers")
        .body(Full::new(frame.freeze()))
        .unwrap();

    let resp = client.request(http_req).await.expect("h2c request");
    let collected = resp.into_body().collect().await.expect("collect body");
    let trailers = collected.trailers().cloned().unwrap_or_default();
    let status: i32 = trailers
        .get("grpc-status")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    if status != 0 {
        let msg = trailers
            .get("grpc-message")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        let details = trailers
            .get("grpc-status-details-bin")
            .and_then(|v| v.to_str().ok())
            .map(|s| s.to_string());
        return Err((status, msg, details));
    }
    let body = collected.to_bytes();
    assert!(body.len() >= 5, "short grpc response frame");
    let len = u32::from_be_bytes([body[1], body[2], body[3], body[4]]) as usize;
    Ok(Resp::decode(&body[5..5 + len]).expect("decode proto resp"))
}

#[tokio::test]
async fn test_temporal_grpc_e2e_and_service_env_injection() {
    let dir = TempDir::new("temporal-e2e");
    let cfg = NodeConfig::init_cluster(
        &dir.0,
        "127.0.0.1:0".into(),
        free_local_addr(),
        None,
        BTreeMap::new(),
    )
    .unwrap();
    let api_token = cfg.api_token.clone().unwrap();

    let runtime = Arc::new(MockRuntime::new());
    let wg = Arc::new(MockWgRuntime::new());
    let ingress_cfg = IngressConfig {
        temporal_addr: Some("127.0.0.1:0".into()),
        ..Default::default()
    };
    let handle = spawn_daemon_with_ingress(&dir.0, runtime.clone(), wg, engine_cfg(), ingress_cfg)
        .await
        .unwrap();

    let taddr = handle.temporal_addr.expect("temporal_addr bound");
    let api_addr = handle.api_addr.to_string();
    wait_until(&api_addr, &api_token, Duration::from_secs(5), |st| {
        st.is_leader && st.state.nodes.len() == 1
    })
    .await;

    // 1. GetSystemInfo
    let sys: wire::GetSystemInfoResponse =
        grpc_call(taddr, "GetSystemInfo", &wire::GetSystemInfoRequest {})
            .await
            .unwrap();
    assert!(sys.capabilities.unwrap().supports_schedules);

    // 2. RegisterNamespace + duplicate NamespaceAlreadyExists + DescribeNamespace
    grpc_call::<_, wire::RegisterNamespaceResponse>(
        taddr,
        "RegisterNamespace",
        &wire::RegisterNamespaceRequest {
            namespace: "cch-go".into(),
            description: "test".into(),
            workflow_execution_retention_period: Some(wire::ms_to_duration(86_400_000)),
            ..Default::default()
        },
    )
    .await
    .expect("RegisterNamespace");

    let (dup_code, _, dup_details) = grpc_call::<_, wire::RegisterNamespaceResponse>(
        taddr,
        "RegisterNamespace",
        &wire::RegisterNamespaceRequest {
            namespace: "cch-go".into(),
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    assert_eq!(dup_code, 6); // ALREADY_EXISTS
    assert!(dup_details.is_some());

    let desc: wire::DescribeNamespaceResponse = grpc_call(
        taddr,
        "DescribeNamespace",
        &wire::DescribeNamespaceRequest {
            namespace: "cch-go".into(),
            id: String::new(),
        },
    )
    .await
    .unwrap();
    assert_eq!(desc.namespace_info.unwrap().name, "cch-go");

    // 3. Full workflow round-trip over HTTP/2 gRPC (including wait_new_event long-poll!)
    let start: wire::StartWorkflowExecutionResponse = grpc_call(
        taddr,
        "StartWorkflowExecution",
        &wire::StartWorkflowExecutionRequest {
            namespace: "cch-go".into(),
            workflow_id: "hello-grpc-1".into(),
            workflow_type: Some(wire::WorkflowType {
                name: "HelloWorkflow".into(),
            }),
            task_queue: Some(wire::TaskQueue {
                name: "cch-go".into(),
                kind: wire::task_queue_kind::NORMAL,
                normal_name: String::new(),
            }),
            request_id: "req-1".into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    // Start long-poll GetWorkflowExecutionHistory(CLOSE_EVENT, wait_new_event=true) in background!
    let run_id_clone = start.run_id.clone();
    let waiter = tokio::spawn(async move {
        grpc_call::<_, wire::GetWorkflowExecutionHistoryResponse>(
            taddr,
            "GetWorkflowExecutionHistory",
            &wire::GetWorkflowExecutionHistoryRequest {
                namespace: "cch-go".into(),
                execution: Some(wire::WorkflowExecution {
                    workflow_id: "hello-grpc-1".into(),
                    run_id: run_id_clone,
                }),
                wait_new_event: true,
                history_event_filter_type: wire::history_event_filter_type::CLOSE_EVENT,
                ..Default::default()
            },
        )
        .await
        .unwrap()
    });

    // Worker polls WFT and completes workflow!
    let wft1: wire::PollWorkflowTaskQueueResponse = grpc_call(
        taddr,
        "PollWorkflowTaskQueue",
        &wire::PollWorkflowTaskQueueRequest {
            namespace: "cch-go".into(),
            task_queue: Some(wire::TaskQueue {
                name: "cch-go".into(),
                kind: wire::task_queue_kind::NORMAL,
                normal_name: String::new(),
            }),
            identity: "test-worker".into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(!wft1.task_token.is_empty());

    grpc_call::<_, wire::RespondWorkflowTaskCompletedResponse>(
        taddr,
        "RespondWorkflowTaskCompleted",
        &wire::RespondWorkflowTaskCompletedRequest {
            task_token: wft1.task_token,
            identity: "test-worker".into(),
            commands: vec![wire::Command {
                command_type: wire::command_type::COMPLETE_WORKFLOW_EXECUTION,
                attributes: Some(
                    wire::command::Attributes::CompleteWorkflowExecutionCommandAttributes(
                        wire::CompleteWorkflowExecutionCommandAttributes::default(),
                    ),
                ),
            }],
            ..Default::default()
        },
    )
    .await
    .unwrap();

    // The background wait_new_event long-poll wakes immediately with WorkflowExecutionCompleted!
    let close_hist = tokio::time::timeout(Duration::from_secs(3), waiter)
        .await
        .expect("long-poll woke promptly")
        .unwrap();
    let evs = &close_hist.history.unwrap().events;
    assert_eq!(evs.len(), 1);
    assert_eq!(
        evs[0].event_type,
        wire::event_type::WORKFLOW_EXECUTION_COMPLETED
    );

    // 4. Verify auto-injected TEMPORAL_HOSTPORT & TEMPORAL_NAMESPACE on deployed services!
    let api = ApiClient::new(&api_addr).with_token(Some(api_token));
    let mut spec = make_spec("my-app", "fake-my-app", 1, "my-app.alakir.test");
    spec.healthcheck = None;
    let _: serde_json::Value = api.post("/v1/deploy", &spec).await.unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let units = runtime.snapshot();
        if let Some(u) = units.values().find(|u| u.alloc.service.0 == "my-app") {
            assert_eq!(
                u.alloc
                    .spec
                    .env
                    .get("TEMPORAL_HOSTPORT")
                    .map(String::as_str),
                Some(format!("127.0.0.1:{}", taddr.port()).as_str())
            );
            assert_eq!(
                u.alloc
                    .spec
                    .env
                    .get("TEMPORAL_NAMESPACE")
                    .map(String::as_str),
                Some("my-app")
            );
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "service start timeout"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    handle.shutdown().await.unwrap();
}
