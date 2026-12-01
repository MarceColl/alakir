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

#[tokio::test]
async fn test_temporal_3node_leader_failover_and_s3_wake() {
    use alakir::cli::{JoinOpts, join_cluster};
    use alakir::daemon::spawn_daemon_with_pg;
    use alakir::discovery::DiscoveryConfig;
    use alakir::do_shard::DoShardStatus;
    use alakir::pg::MockPgRuntime;
    use alakir_core::do_shard::{ObjectKey, shard_for_key};
    use alakir_core::types::{NodeId, NodeRole};

    let s3_dir = TempDir::new("temporal-3n-s3");
    let d1 = TempDir::new("temporal-3n-n1");
    let d2 = TempDir::new("temporal-3n-n2");
    let d3 = TempDir::new("temporal-3n-n3");

    // SAFETY: integration tests in this binary run sequentially for S3 env.
    unsafe {
        std::env::set_var(
            "ALAKIR_DO_S3_TARGET",
            format!("file://{}", s3_dir.0.display()),
        );
    }

    let cfg1 = NodeConfig::init_cluster(
        &d1.0,
        "127.0.0.1:0".into(),
        free_local_addr(),
        None,
        BTreeMap::new(),
    )
    .unwrap();
    let api_token = cfg1.api_token.clone().unwrap();
    let join_token = cfg1.join_token.clone().unwrap();

    let h1 = spawn_daemon_with_pg(
        &d1.0,
        Arc::new(MockRuntime::new()),
        Arc::new(MockWgRuntime::new()),
        Arc::new(MockPgRuntime::new()),
        engine_cfg(),
        IngressConfig {
            temporal_addr: Some("127.0.0.1:0".into()),
            ..Default::default()
        },
        DiscoveryConfig::default(),
    )
    .await
    .unwrap();
    let api1 = h1.api_addr.to_string();
    wait_until(&api1, &api_token, Duration::from_secs(5), |st| {
        st.is_leader && st.state.nodes.len() == 1
    })
    .await;

    let mut handles: BTreeMap<NodeId, alakir::daemon::DaemonHandle> = BTreeMap::new();
    let mut taddrs: BTreeMap<NodeId, std::net::SocketAddr> = BTreeMap::new();
    let mut api_addrs: BTreeMap<NodeId, String> = BTreeMap::new();
    taddrs.insert(NodeId(1), h1.temporal_addr.unwrap());
    api_addrs.insert(NodeId(1), api1.clone());
    handles.insert(NodeId(1), h1);

    for (idx, dir) in [&d2, &d3].into_iter().enumerate() {
        let peer_addr = free_local_addr();
        let nid = loop {
            match join_cluster(JoinOpts {
                leader_api: api1.clone(),
                token: join_token.clone(),
                role: NodeRole::Voter,
                peer_addr: peer_addr.clone(),
                data_dir: dir.0.clone(),
                api_addr: "127.0.0.1:0".into(),
                binary_cache: None,
                labels: BTreeMap::new(),
            })
            .await
            {
                Ok(cfg) => break cfg.node_id,
                Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
            }
        };
        let h = spawn_daemon_with_pg(
            &dir.0,
            Arc::new(MockRuntime::new()),
            Arc::new(MockWgRuntime::new()),
            Arc::new(MockPgRuntime::new()),
            engine_cfg(),
            IngressConfig {
                temporal_addr: Some("127.0.0.1:0".into()),
                ..Default::default()
            },
            DiscoveryConfig::default(),
        )
        .await
        .unwrap();
        taddrs.insert(nid, h.temporal_addr.unwrap());
        api_addrs.insert(nid, h.api_addr.to_string());
        handles.insert(nid, h);
        let want = idx + 2;
        wait_until(&api1, &api_token, Duration::from_secs(10), |st| {
            st.voters.len() == want && st.state.nodes.len() == want
        })
        .await;
    }

    wait_until(&api1, &api_token, Duration::from_secs(10), |st| {
        st.state.nodes.len() == 3 && st.voters.len() == 3
    })
    .await;

    // 1. Register namespace and start workflow on node-1's Temporal gRPC endpoint.
    let t1 = taddrs[&NodeId(1)];
    grpc_call::<_, wire::RegisterNamespaceResponse>(
        t1,
        "RegisterNamespace",
        &wire::RegisterNamespaceRequest {
            namespace: "prod".into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let start: wire::StartWorkflowExecutionResponse = grpc_call(
        t1,
        "StartWorkflowExecution",
        &wire::StartWorkflowExecutionRequest {
            namespace: "prod".into(),
            workflow_id: "failover-wf-1".into(),
            workflow_type: Some(wire::WorkflowType {
                name: "FailoverWf".into(),
            }),
            task_queue: Some(wire::TaskQueue {
                name: "q-failover".into(),
                kind: wire::task_queue_kind::NORMAL,
                normal_name: String::new(),
            }),
            request_id: "req-fo-1".into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    // Poll WFT1 via node-2 (proves cross-node routing!) and schedule an activity.
    let wft1: wire::PollWorkflowTaskQueueResponse = grpc_call(
        taddrs[&NodeId(2)],
        "PollWorkflowTaskQueue",
        &wire::PollWorkflowTaskQueueRequest {
            namespace: "prod".into(),
            task_queue: Some(wire::TaskQueue {
                name: "q-failover".into(),
                kind: wire::task_queue_kind::NORMAL,
                normal_name: String::new(),
            }),
            identity: "w-n2".into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(!wft1.task_token.is_empty());

    grpc_call::<_, wire::RespondWorkflowTaskCompletedResponse>(
        taddrs[&NodeId(2)],
        "RespondWorkflowTaskCompleted",
        &wire::RespondWorkflowTaskCompletedRequest {
            task_token: wft1.task_token,
            identity: "w-n2".into(),
            commands: vec![wire::Command {
                command_type: wire::command_type::SCHEDULE_ACTIVITY_TASK,
                attributes: Some(
                    wire::command::Attributes::ScheduleActivityTaskCommandAttributes(
                        wire::ScheduleActivityTaskCommandAttributes {
                            activity_id: "act-1".into(),
                            activity_type: Some(wire::ActivityType {
                                name: "DoWork".into(),
                            }),
                            start_to_close_timeout: Some(wire::ms_to_duration(15_000)),
                            ..Default::default()
                        },
                    ),
                ),
            }],
            ..Default::default()
        },
    )
    .await
    .unwrap();

    // Poll activity task before crashing the workflow's shard leader!
    let act1: wire::PollActivityTaskQueueResponse = grpc_call(
        taddrs[&NodeId(3)],
        "PollActivityTaskQueue",
        &wire::PollActivityTaskQueueRequest {
            namespace: "prod".into(),
            task_queue: Some(wire::TaskQueue {
                name: "q-failover".into(),
                kind: wire::task_queue_kind::NORMAL,
                normal_name: String::new(),
            }),
            identity: "w-n3".into(),
        },
    )
    .await
    .unwrap();
    assert_eq!(act1.activity_id, "act-1");

    // 2. Find the shard leader owning `_temporal/Workflow/prod/failover-wf-1` and KILL IT!
    let wf_key = ObjectKey::new("_temporal", "Workflow", "prod/failover-wf-1");
    let st = common::get_state(&api1, &api_token).await;
    let wf_shard = shard_for_key(&st.state.do_shards, &wf_key).unwrap();
    let shards: Vec<DoShardStatus> = ApiClient::new(&api1)
        .with_token(Some(api_token.clone()))
        .get("/v1/do/shards")
        .await
        .unwrap();
    let victim_id = shards
        .iter()
        .find(|s| s.shard_id == wf_shard)
        .and_then(|s| s.leader)
        .unwrap_or(NodeId(1));

    let victim = handles.remove(&victim_id).unwrap();
    victim.shutdown().await.unwrap();

    // Pick a surviving node and complete the activity + workflow through it!
    let survivor_id = *handles.keys().next().unwrap();
    let survivor_t = taddrs[&survivor_id];

    // Wait briefly for Raft re-election on the 2 surviving voters.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let res = grpc_call::<_, wire::RespondActivityTaskCompletedResponse>(
            survivor_t,
            "RespondActivityTaskCompleted",
            &wire::RespondActivityTaskCompletedRequest {
                task_token: act1.task_token.clone(),
                identity: "w-survivor".into(),
                namespace: "prod".into(),
                ..Default::default()
            },
        )
        .await;
        if res.is_ok() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "activity completion failed after leader crash: {res:?}"
        );
        tokio::time::sleep(Duration::from_millis(120)).await;
    }

    // Poll WFT2 on survivor and complete the workflow!
    let wft2: wire::PollWorkflowTaskQueueResponse = grpc_call(
        survivor_t,
        "PollWorkflowTaskQueue",
        &wire::PollWorkflowTaskQueueRequest {
            namespace: "prod".into(),
            task_queue: Some(wire::TaskQueue {
                name: "q-failover".into(),
                kind: wire::task_queue_kind::NORMAL,
                normal_name: String::new(),
            }),
            identity: "w-survivor".into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(!wft2.task_token.is_empty());

    grpc_call::<_, wire::RespondWorkflowTaskCompletedResponse>(
        survivor_t,
        "RespondWorkflowTaskCompleted",
        &wire::RespondWorkflowTaskCompletedRequest {
            task_token: wft2.task_token,
            identity: "w-survivor".into(),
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

    // 3. Verify unbroken 11-event history & COMPLETED status on survivor (RPO=0!).
    let hist: wire::GetWorkflowExecutionHistoryResponse = grpc_call(
        survivor_t,
        "GetWorkflowExecutionHistory",
        &wire::GetWorkflowExecutionHistoryRequest {
            namespace: "prod".into(),
            execution: Some(wire::WorkflowExecution {
                workflow_id: "failover-wf-1".into(),
                run_id: start.run_id,
            }),
            history_event_filter_type: wire::history_event_filter_type::ALL_EVENT,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let evs = &hist.history.unwrap().events;
    assert_eq!(evs.len(), 11);
    assert_eq!(
        evs.last().unwrap().event_type,
        wire::event_type::WORKFLOW_EXECUTION_COMPLETED
    );

    for (_, h) in handles {
        h.shutdown().await.unwrap();
    }
}
