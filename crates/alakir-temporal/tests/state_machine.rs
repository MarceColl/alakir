//! Deterministic multi-DO harness exercising `TemporalNativeActor` across all 4 classes:
//! Namespace, Workflow, TaskQueue, and Schedule (including cross-DO `SendDo` & `Alarm` delivery).

use std::collections::{BTreeMap, VecDeque};

use alakir_sdk::{Cmd, HttpRequest, HttpResponse, Msg, ObjectKey, StepInput, ViewInput};
use alakir_temporal::protocol::{
    HEADER_NOW_MS, PopActivityTaskResp, PopTaskReq, PopWorkflowTaskResp, StartActivityTaskReq,
    StartWorkflowTaskReq, TemporalReply, grpc_code, namespace_key, schedule_key, task_queue_key,
    workflow_key,
};
use alakir_temporal::{TemporalNativeActor, wire};
use prost::Message;

struct SimCluster {
    actor: TemporalNativeActor,
    states: BTreeMap<ObjectKey, Vec<u8>>,
    inbox: VecDeque<(ObjectKey, Vec<u8>)>,
    alarms: Vec<(ObjectKey, u64, String)>,
    now_ms: u64,
    next_req_id: u64,
}

impl SimCluster {
    fn new(start_ms: u64) -> Self {
        Self {
            actor: TemporalNativeActor,
            states: BTreeMap::new(),
            inbox: VecDeque::new(),
            alarms: Vec::new(),
            now_ms: start_ms,
            next_req_id: 1,
        }
    }

    fn call_http(&mut self, key: ObjectKey, path: &str, body: Vec<u8>) -> HttpResponse {
        let req_id = self.next_req_id;
        self.next_req_id += 1;
        let mut headers = BTreeMap::new();
        headers.insert(HEADER_NOW_MS.to_string(), self.now_ms.to_string());
        let req = HttpRequest {
            id: req_id,
            method: "POST".into(),
            path: path.into(),
            query: BTreeMap::new(),
            headers,
            body,
        };
        let replies = self.step_one(&key, Msg::Http(req));
        self.drain_inbox();
        replies
            .into_iter()
            .find(|(id, _)| *id == req_id)
            .map(|(_, r)| r)
            .expect("missing ReplyHttp")
    }

    fn call_proto<Req: Message, Resp: Message + Default>(
        &mut self,
        key: ObjectKey,
        path: &str,
        req: &Req,
    ) -> Result<Resp, alakir_temporal::protocol::TemporalError> {
        let resp = self.call_http(key, path, req.encode_to_vec());
        TemporalReply::decode_proto(&resp)
    }

    fn view(&self, key: &ObjectKey) -> HttpResponse {
        let state = self.states.get(key).cloned().unwrap_or_default();
        let mut headers = BTreeMap::new();
        headers.insert(HEADER_NOW_MS.to_string(), self.now_ms.to_string());
        let out = self
            .actor
            .view(&ViewInput {
                class: key.class.clone(),
                state,
                req: HttpRequest {
                    id: 0,
                    method: "GET".into(),
                    path: "/view".into(),
                    query: BTreeMap::new(),
                    headers,
                    body: Vec::new(),
                },
                ctx: alakir_sdk::ViewContext {
                    now_ms: self.now_ms,
                    ..Default::default()
                },
            })
            .expect("view");
        out.response.expect("view response")
    }

    fn advance_and_fire_alarms(&mut self, to_ms: u64) {
        self.now_ms = to_ms;
        loop {
            let mut due = Vec::new();
            let mut remaining = Vec::new();
            for item in self.alarms.drain(..) {
                if item.1 <= self.now_ms {
                    due.push(item);
                } else {
                    remaining.push(item);
                }
            }
            self.alarms = remaining;
            if due.is_empty() {
                break;
            }
            due.sort_by_key(|(_, fire_at, _)| *fire_at);
            for (key, fire_at, tag) in due {
                self.step_one(
                    &key,
                    Msg::Alarm {
                        tag,
                        fired_at_ms: fire_at,
                    },
                );
                self.drain_inbox();
            }
        }
    }

    fn drain_inbox(&mut self) {
        while let Some((target, payload)) = self.inbox.pop_front() {
            self.step_one(
                &target,
                Msg::Actor {
                    from: ObjectKey::new("_temporal", "sim", "sim"),
                    payload,
                },
            );
        }
    }

    fn step_one(&mut self, key: &ObjectKey, msg: Msg) -> Vec<(u64, HttpResponse)> {
        let prev = self.states.get(key).cloned().unwrap_or_default();
        let out = self
            .actor
            .step(&StepInput {
                class: key.class.clone(),
                state: prev,
                msg,
                ctx: alakir_sdk::StepContext {
                    now_ms: self.now_ms,
                    ..Default::default()
                },
            })
            .expect("step");
        self.states.insert(key.clone(), out.state);
        let mut replies = Vec::new();
        for cmd in out.cmds {
            match cmd {
                Cmd::ReplyHttp { req_id, response } => replies.push((req_id, response)),
                Cmd::SendDo { target, payload } => self.inbox.push_back((target, payload)),
                Cmd::SetAlarm { fire_at_ms, tag } => {
                    self.alarms.push((key.clone(), fire_at_ms, tag));
                }
                _ => {}
            }
        }
        replies
    }

    fn pop_workflow_task(
        &mut self,
        ns: &str,
        tq: &str,
        identity: &str,
    ) -> Option<wire::PollWorkflowTaskQueueResponse> {
        let resp = self.call_http(
            task_queue_key(ns, tq),
            "/pop_workflow",
            serde_json::to_vec(&PopTaskReq {
                identity: identity.into(),
            })
            .unwrap(),
        );
        let popped: PopWorkflowTaskResp = serde_json::from_slice(&resp.body).unwrap();
        let task = popped.task?;
        let start_req = StartWorkflowTaskReq {
            run_id: task.run_id,
            scheduled_event_id: task.scheduled_event_id,
            identity: identity.into(),
            backlog_count_hint: popped.backlog_count,
        };
        let wf_resp = self.call_http(
            workflow_key(&task.namespace, &task.workflow_id),
            "/start_workflow_task",
            serde_json::to_vec(&start_req).unwrap(),
        );
        Some(TemporalReply::decode_proto(&wf_resp).expect("start_workflow_task"))
    }

    fn pop_activity_task(
        &mut self,
        ns: &str,
        tq: &str,
        identity: &str,
    ) -> Option<wire::PollActivityTaskQueueResponse> {
        let resp = self.call_http(
            task_queue_key(ns, tq),
            "/pop_activity",
            serde_json::to_vec(&PopTaskReq {
                identity: identity.into(),
            })
            .unwrap(),
        );
        let popped: PopActivityTaskResp = serde_json::from_slice(&resp.body).unwrap();
        let task = popped.task?;
        let start_req = StartActivityTaskReq {
            run_id: task.run_id,
            scheduled_event_id: task.scheduled_event_id,
            attempt: task.attempt,
            identity: identity.into(),
        };
        let wf_resp = self.call_http(
            workflow_key(&task.namespace, &task.workflow_id),
            "/start_activity_task",
            serde_json::to_vec(&start_req).unwrap(),
        );
        Some(TemporalReply::decode_proto(&wf_resp).expect("start_activity_task"))
    }
}

fn json_payloads(s: &str) -> wire::Payloads {
    let mut metadata = BTreeMap::new();
    metadata.insert("encoding".into(), b"json/plain".to_vec());
    wire::Payloads {
        payloads: vec![wire::Payload {
            metadata,
            data: s.as_bytes().to_vec(),
        }],
    }
}

#[test]
fn namespace_register_describe_and_typed_errors() {
    let mut sim = SimCluster::new(1_700_000_000_000);
    let ns_key = namespace_key("cch-go");

    // Describe before register returns NamespaceNotFoundFailure.
    let err: alakir_temporal::protocol::TemporalError = sim
        .call_proto::<_, wire::DescribeNamespaceResponse>(
            ns_key.clone(),
            "/describe",
            &wire::DescribeNamespaceRequest {
                namespace: "cch-go".into(),
                id: String::new(),
            },
        )
        .unwrap_err();
    assert_eq!(err.grpc_code, grpc_code::NOT_FOUND);
    assert!(err.grpc_status_details_bin().is_some());

    // Register succeeds.
    sim.call_proto::<_, wire::RegisterNamespaceResponse>(
        ns_key.clone(),
        "/register",
        &wire::RegisterNamespaceRequest {
            namespace: "cch-go".into(),
            description: "Cheap Charming Houses".into(),
            owner_email: "marce@example.com".into(),
            workflow_execution_retention_period: Some(wire::ms_to_duration(86_400_000 * 7)),
            data: BTreeMap::new(),
        },
    )
    .unwrap();

    // Duplicate register returns NamespaceAlreadyExistsFailure.
    let dup = sim
        .call_proto::<_, wire::RegisterNamespaceResponse>(
            ns_key.clone(),
            "/register",
            &wire::RegisterNamespaceRequest {
                namespace: "cch-go".into(),
                ..Default::default()
            },
        )
        .unwrap_err();
    assert_eq!(dup.grpc_code, grpc_code::ALREADY_EXISTS);
    assert_eq!(
        dup.detail_type_url.as_deref(),
        Some("type.googleapis.com/temporal.api.errordetails.v1.NamespaceAlreadyExistsFailure")
    );

    // Describe returns REGISTERED + supports_schedules = true.
    let desc: wire::DescribeNamespaceResponse = sim
        .call_proto(
            ns_key,
            "/describe",
            &wire::DescribeNamespaceRequest {
                namespace: "cch-go".into(),
                id: String::new(),
            },
        )
        .unwrap();
    let info = desc.namespace_info.unwrap();
    assert_eq!(info.name, "cch-go");
    assert_eq!(info.state, wire::namespace_state::REGISTERED);
    assert!(info.supports_schedules);
}

#[test]
fn hello_workflow_full_replay_event_linkage() {
    let mut sim = SimCluster::new(1_700_000_000_000);
    let wf_key = workflow_key("default", "hello-1");

    let start: wire::StartWorkflowExecutionResponse = sim
        .call_proto(
            wf_key.clone(),
            "/start",
            &wire::StartWorkflowExecutionRequest {
                namespace: "default".into(),
                workflow_id: "hello-1".into(),
                workflow_type: Some(wire::WorkflowType {
                    name: "HelloWorkflow".into(),
                }),
                task_queue: Some(wire::TaskQueue {
                    name: "cch-go".into(),
                    kind: wire::task_queue_kind::NORMAL,
                    normal_name: String::new(),
                }),
                input: Some(json_payloads(r#"{"Name":"Marce"}"#)),
                request_id: "req-1".into(),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(start.started);
    assert!(!start.run_id.is_empty());

    // Poll first workflow task: events 1..=3, previous_started_event_id = 0, started_event_id = 3.
    let wft1 = sim
        .pop_workflow_task("default", "cch-go", "worker-1")
        .unwrap();
    assert_eq!(wft1.previous_started_event_id, 0);
    assert_eq!(wft1.started_event_id, 3);
    let evs = &wft1.history.as_ref().unwrap().events;
    assert_eq!(evs.len(), 3);
    assert_eq!(
        evs[0].event_type,
        wire::event_type::WORKFLOW_EXECUTION_STARTED
    );
    assert_eq!(evs[1].event_type, wire::event_type::WORKFLOW_TASK_SCHEDULED);
    assert_eq!(evs[2].event_type, wire::event_type::WORKFLOW_TASK_STARTED);

    // Worker schedules HelloActivity.
    sim.call_proto::<_, wire::RespondWorkflowTaskCompletedResponse>(
        wf_key.clone(),
        "/respond_workflow_task_completed",
        &wire::RespondWorkflowTaskCompletedRequest {
            task_token: wft1.task_token,
            identity: "worker-1".into(),
            commands: vec![wire::Command {
                command_type: wire::command_type::SCHEDULE_ACTIVITY_TASK,
                attributes: Some(
                    wire::command::Attributes::ScheduleActivityTaskCommandAttributes(
                        wire::ScheduleActivityTaskCommandAttributes {
                            activity_id: "5".into(),
                            activity_type: Some(wire::ActivityType {
                                name: "HelloActivity".into(),
                            }),
                            task_queue: Some(wire::TaskQueue {
                                name: "cch-go".into(),
                                kind: wire::task_queue_kind::NORMAL,
                                normal_name: String::new(),
                            }),
                            input: Some(json_payloads(r#""Marce""#)),
                            start_to_close_timeout: Some(wire::ms_to_duration(10_000)),
                            ..Default::default()
                        },
                    ),
                ),
            }],
            ..Default::default()
        },
    )
    .unwrap();

    // Poll activity task & complete it.
    let act = sim
        .pop_activity_task("default", "cch-go", "worker-1")
        .unwrap();
    assert_eq!(act.activity_type.unwrap().name, "HelloActivity");
    assert_eq!(act.attempt, 1);

    sim.call_proto::<_, wire::RespondActivityTaskCompletedResponse>(
        wf_key.clone(),
        "/respond_activity_task_completed",
        &wire::RespondActivityTaskCompletedRequest {
            task_token: act.task_token,
            result: Some(json_payloads(r#""Hello, Marce!""#)),
            identity: "worker-1".into(),
            namespace: "default".into(),
        },
    )
    .unwrap();

    // Poll second workflow task: previous_started_event_id = 3, started_event_id = 9!
    let wft2 = sim
        .pop_workflow_task("default", "cch-go", "worker-1")
        .unwrap();
    assert_eq!(wft2.previous_started_event_id, 3);
    assert_eq!(wft2.started_event_id, 9);
    let evs2 = &wft2.history.as_ref().unwrap().events;
    assert_eq!(evs2.len(), 9);
    assert_eq!(evs2[5].event_type, wire::event_type::ACTIVITY_TASK_STARTED);
    assert_eq!(
        evs2[6].event_type,
        wire::event_type::ACTIVITY_TASK_COMPLETED
    );
    assert_eq!(
        evs2[7].event_type,
        wire::event_type::WORKFLOW_TASK_SCHEDULED
    );
    assert_eq!(evs2[8].event_type, wire::event_type::WORKFLOW_TASK_STARTED);

    // Complete workflow execution.
    sim.call_proto::<_, wire::RespondWorkflowTaskCompletedResponse>(
        wf_key.clone(),
        "/respond_workflow_task_completed",
        &wire::RespondWorkflowTaskCompletedRequest {
            task_token: wft2.task_token,
            identity: "worker-1".into(),
            commands: vec![wire::Command {
                command_type: wire::command_type::COMPLETE_WORKFLOW_EXECUTION,
                attributes: Some(
                    wire::command::Attributes::CompleteWorkflowExecutionCommandAttributes(
                        wire::CompleteWorkflowExecutionCommandAttributes {
                            result: Some(json_payloads(r#""Hello, Marce!""#)),
                        },
                    ),
                ),
            }],
            ..Default::default()
        },
    )
    .unwrap();

    // GetWorkflowExecutionHistory with CLOSE_EVENT returns Event 11!
    let hist: wire::GetWorkflowExecutionHistoryResponse = sim
        .call_proto(
            wf_key.clone(),
            "/history",
            &wire::GetWorkflowExecutionHistoryRequest {
                namespace: "default".into(),
                execution: Some(wire::WorkflowExecution {
                    workflow_id: "hello-1".into(),
                    run_id: start.run_id,
                }),
                history_event_filter_type: wire::history_event_filter_type::CLOSE_EVENT,
                ..Default::default()
            },
        )
        .unwrap();
    let close_events = &hist.history.unwrap().events;
    assert_eq!(close_events.len(), 1);
    assert_eq!(close_events[0].event_id, 11);
    assert_eq!(
        close_events[0].event_type,
        wire::event_type::WORKFLOW_EXECUTION_COMPLETED
    );

    // View endpoint returns human-readable JSON summary for Alakir UI.
    let view = sim.view(&wf_key);
    assert_eq!(view.status, 200);
    let v: serde_json::Value = serde_json::from_slice(&view.body).unwrap();
    assert_eq!(v["current"]["status"], "Completed");
}

#[test]
fn stripe_dedup_server_side_retry_and_non_retryable_errors() {
    let mut sim = SimCluster::new(1_700_000_000_000);
    let wf_key = workflow_key("cch-go", "stripe-event-evt_1");

    let start_req = wire::StartWorkflowExecutionRequest {
        namespace: "cch-go".into(),
        workflow_id: "stripe-event-evt_1".into(),
        workflow_type: Some(wire::WorkflowType {
            name: "ProcessStripeEventWorkflow".into(),
        }),
        task_queue: Some(wire::TaskQueue {
            name: "cch-go".into(),
            kind: wire::task_queue_kind::NORMAL,
            normal_name: String::new(),
        }),
        request_id: "req-stripe-1".into(),
        ..Default::default()
    };
    let s1: wire::StartWorkflowExecutionResponse = sim
        .call_proto(wf_key.clone(), "/start", &start_req)
        .unwrap();

    // Same request_id is idempotent.
    let s1_idem: wire::StartWorkflowExecutionResponse = sim
        .call_proto(wf_key.clone(), "/start", &start_req)
        .unwrap();
    assert_eq!(s1.run_id, s1_idem.run_id);

    // Different request_id while running rejects with WorkflowExecutionAlreadyStartedFailure.
    let mut dup_req = start_req.clone();
    dup_req.request_id = "req-stripe-2".into();
    let dup_err = sim
        .call_proto::<_, wire::StartWorkflowExecutionResponse>(wf_key.clone(), "/start", &dup_req)
        .unwrap_err();
    assert_eq!(dup_err.grpc_code, grpc_code::ALREADY_EXISTS);
    assert_eq!(
        dup_err.detail_type_url.as_deref(),
        Some(
            "type.googleapis.com/temporal.api.errordetails.v1.WorkflowExecutionAlreadyStartedFailure"
        )
    );

    // Schedule ApplyEvent with cch-go's exact RetryPolicy.
    let wft1 = sim.pop_workflow_task("cch-go", "cch-go", "w1").unwrap();
    sim.call_proto::<_, wire::RespondWorkflowTaskCompletedResponse>(
        wf_key.clone(),
        "/respond_workflow_task_completed",
        &wire::RespondWorkflowTaskCompletedRequest {
            task_token: wft1.task_token,
            identity: "w1".into(),
            commands: vec![wire::Command {
                command_type: wire::command_type::SCHEDULE_ACTIVITY_TASK,
                attributes: Some(
                    wire::command::Attributes::ScheduleActivityTaskCommandAttributes(
                        wire::ScheduleActivityTaskCommandAttributes {
                            activity_id: "apply".into(),
                            activity_type: Some(wire::ActivityType {
                                name: "ApplyEvent".into(),
                            }),
                            start_to_close_timeout: Some(wire::ms_to_duration(30_000)),
                            retry_policy: Some(wire::RetryPolicy {
                                initial_interval: Some(wire::ms_to_duration(1_000)),
                                backoff_coefficient: 2.0,
                                maximum_interval: Some(wire::ms_to_duration(30_000)),
                                maximum_attempts: 5,
                                non_retryable_error_types: vec!["BadEventPayload".into()],
                            }),
                            ..Default::default()
                        },
                    ),
                ),
            }],
            ..Default::default()
        },
    )
    .unwrap();

    // Attempt 1 fails with retryable error (missing pay_customers row).
    let act1 = sim.pop_activity_task("cch-go", "cch-go", "w1").unwrap();
    assert_eq!(act1.attempt, 1);
    sim.call_proto::<_, wire::RespondActivityTaskFailedResponse>(
        wf_key.clone(),
        "/respond_activity_task_failed",
        &wire::RespondActivityTaskFailedRequest {
            task_token: act1.task_token,
            failure: Some(wire::Failure {
                message: "no pay_customers row yet".into(),
                failure_info: Some(wire::failure::FailureInfo::ApplicationFailureInfo(
                    wire::ApplicationFailureInfo {
                        r#type: "TransientDB".into(),
                        non_retryable: false,
                        ..Default::default()
                    },
                )),
                ..Default::default()
            }),
            identity: "w1".into(),
            namespace: "cch-go".into(),
            ..Default::default()
        },
    )
    .unwrap();

    // Workflow should NOT be woken yet, and queue should be empty until 1000ms backoff elapses.
    assert!(sim.pop_workflow_task("cch-go", "cch-go", "w1").is_none());
    assert!(sim.pop_activity_task("cch-go", "cch-go", "w1").is_none());

    // Advance 1000ms → retry alarm fires → attempt 2 dispatched!
    sim.advance_and_fire_alarms(1_700_000_001_000);
    let act2 = sim.pop_activity_task("cch-go", "cch-go", "w1").unwrap();
    assert_eq!(act2.attempt, 2);

    // Attempt 2 fails with NonRetryableErrorType "BadEventPayload" → terminal immediately!
    sim.call_proto::<_, wire::RespondActivityTaskFailedResponse>(
        wf_key.clone(),
        "/respond_activity_task_failed",
        &wire::RespondActivityTaskFailedRequest {
            task_token: act2.task_token,
            failure: Some(wire::Failure {
                message: "decode stripe.Event".into(),
                failure_info: Some(wire::failure::FailureInfo::ApplicationFailureInfo(
                    wire::ApplicationFailureInfo {
                        r#type: "BadEventPayload".into(),
                        non_retryable: false,
                        ..Default::default()
                    },
                )),
                ..Default::default()
            }),
            identity: "w1".into(),
            namespace: "cch-go".into(),
            ..Default::default()
        },
    )
    .unwrap();

    // Workflow is immediately woken with ActivityTaskFailed (NON_RETRYABLE_FAILURE).
    let wft2 = sim.pop_workflow_task("cch-go", "cch-go", "w1").unwrap();
    let evs = &wft2.history.unwrap().events;
    let failed_ev = evs
        .iter()
        .find(|e| e.event_type == wire::event_type::ACTIVITY_TASK_FAILED)
        .expect("ActivityTaskFailed");
    let Some(wire::history_event::Attributes::ActivityTaskFailedEventAttributes(attrs)) =
        &failed_ev.attributes
    else {
        panic!("wrong attrs");
    };
    assert_eq!(attrs.retry_state, wire::retry_state::NON_RETRYABLE_FAILURE);
}

#[test]
fn signal_coalescing_timers_and_child_workflow() {
    let mut sim = SimCluster::new(1_700_000_000_000);
    let parent_key = workflow_key("cch-go", "ig-daily-2026-12-01");
    let child_key = workflow_key("cch-go", "watermark-house-42");

    sim.call_proto::<_, wire::StartWorkflowExecutionResponse>(
        parent_key.clone(),
        "/start",
        &wire::StartWorkflowExecutionRequest {
            namespace: "cch-go".into(),
            workflow_id: "ig-daily-2026-12-01".into(),
            workflow_type: Some(wire::WorkflowType {
                name: "PublishDailyWorkflow".into(),
            }),
            task_queue: Some(wire::TaskQueue {
                name: "cch-go".into(),
                kind: wire::task_queue_kind::NORMAL,
                normal_name: String::new(),
            }),
            ..Default::default()
        },
    )
    .unwrap();

    // Parent WFT1 starts.
    let pwft1 = sim.pop_workflow_task("cch-go", "cch-go", "w1").unwrap();

    // Signal arrives WHILE WFT1 is in-flight!
    sim.call_proto::<_, wire::SignalWorkflowExecutionResponse>(
        parent_key.clone(),
        "/signal",
        &wire::SignalWorkflowExecutionRequest {
            namespace: "cch-go".into(),
            workflow_execution: Some(wire::WorkflowExecution {
                workflow_id: "ig-daily-2026-12-01".into(),
                run_id: String::new(),
            }),
            signal_name: "instagram-review".into(),
            input: Some(json_payloads(r#"{"action":"approve"}"#)),
            ..Default::default()
        },
    )
    .unwrap();
    // Must NOT enqueue a second concurrent workflow task while WFT1 is still running!
    assert!(sim.pop_workflow_task("cch-go", "cch-go", "w1").is_none());

    // Parent completes WFT1 by starting a timer + child watermark workflow.
    sim.call_proto::<_, wire::RespondWorkflowTaskCompletedResponse>(
        parent_key.clone(),
        "/respond_workflow_task_completed",
        &wire::RespondWorkflowTaskCompletedRequest {
            task_token: pwft1.task_token,
            identity: "w1".into(),
            commands: vec![
                wire::Command {
                    command_type: wire::command_type::START_TIMER,
                    attributes: Some(wire::command::Attributes::StartTimerCommandAttributes(
                        wire::StartTimerCommandAttributes {
                            timer_id: "review-timeout".into(),
                            start_to_fire_timeout: Some(wire::ms_to_duration(60_000)),
                        },
                    )),
                },
                wire::Command {
                    command_type: wire::command_type::START_CHILD_WORKFLOW_EXECUTION,
                    attributes: Some(
                        wire::command::Attributes::StartChildWorkflowExecutionCommandAttributes(
                            wire::StartChildWorkflowExecutionCommandAttributes {
                                namespace: "cch-go".into(),
                                workflow_id: "watermark-house-42".into(),
                                workflow_type: Some(wire::WorkflowType {
                                    name: "EnsureHouseWatermarkCleanWorkflow".into(),
                                }),
                                task_queue: Some(wire::TaskQueue {
                                    name: "cch-go".into(),
                                    kind: wire::task_queue_kind::NORMAL,
                                    normal_name: String::new(),
                                }),
                                ..Default::default()
                            },
                        ),
                    ),
                },
            ],
            ..Default::default()
        },
    )
    .unwrap();

    // Both parent WFT2 (coalesced for the concurrent signal + child started) and child WFT1 are queued!
    let mut got_parent = None;
    let mut got_child = None;
    while let Some(wft) = sim.pop_workflow_task("cch-go", "cch-go", "w1") {
        let wid = wft.workflow_execution.as_ref().unwrap().workflow_id.clone();
        if wid == "ig-daily-2026-12-01" {
            got_parent = Some(wft);
        } else if wid == "watermark-house-42" {
            got_child = Some(wft);
        }
    }
    let pwft2 = got_parent.expect("parent coalesced WFT2");
    let cwft1 = got_child.expect("child WFT1");

    // Parent cancels the review-timeout timer since it received the approve signal.
    sim.call_proto::<_, wire::RespondWorkflowTaskCompletedResponse>(
        parent_key.clone(),
        "/respond_workflow_task_completed",
        &wire::RespondWorkflowTaskCompletedRequest {
            task_token: pwft2.task_token,
            identity: "w1".into(),
            commands: vec![wire::Command {
                command_type: wire::command_type::CANCEL_TIMER,
                attributes: Some(wire::command::Attributes::CancelTimerCommandAttributes(
                    wire::CancelTimerCommandAttributes {
                        timer_id: "review-timeout".into(),
                    },
                )),
            }],
            ..Default::default()
        },
    )
    .unwrap();

    // Child completes → notifies parent via SendDo!
    sim.call_proto::<_, wire::RespondWorkflowTaskCompletedResponse>(
        child_key,
        "/respond_workflow_task_completed",
        &wire::RespondWorkflowTaskCompletedRequest {
            task_token: cwft1.task_token,
            identity: "w1".into(),
            commands: vec![wire::Command {
                command_type: wire::command_type::COMPLETE_WORKFLOW_EXECUTION,
                attributes: Some(
                    wire::command::Attributes::CompleteWorkflowExecutionCommandAttributes(
                        wire::CompleteWorkflowExecutionCommandAttributes {
                            result: Some(json_payloads(r#"{"clean":true}"#)),
                        },
                    ),
                ),
            }],
            ..Default::default()
        },
    )
    .unwrap();

    // Advance past 60s canceled timer: canceled timer must NOT fire TimerFired!
    sim.advance_and_fire_alarms(1_700_000_100_000);

    let pwft3 = sim.pop_workflow_task("cch-go", "cch-go", "w1").unwrap();
    let evs = &pwft3.history.unwrap().events;
    assert!(
        evs.iter()
            .any(|e| e.event_type == wire::event_type::CHILD_WORKFLOW_EXECUTION_COMPLETED)
    );
    assert!(
        !evs.iter()
            .any(|e| e.event_type == wire::event_type::TIMER_FIRED)
    );
}

#[test]
fn schedule_skip_and_allow_all_overlap_policies() {
    // 2026-12-01 01:59:00 UTC
    let start_ms = (alakir_temporal::cron::utc_to_unix_secs(2026, 12, 1, 1, 59, 0) as u64) * 1000;
    let mut sim = SimCluster::new(start_ms);
    let skey = schedule_key("cch-go", "saved-search-reconcile");

    let make_schedule = |overlap: i32| wire::Schedule {
        spec: Some(wire::ScheduleSpec {
            cron_string: vec!["*/5 * * * *".into()],
            timezone_name: "UTC".into(),
            ..Default::default()
        }),
        action: Some(wire::ScheduleAction {
            action: Some(wire::schedule_action::Action::StartWorkflow(
                wire::NewWorkflowExecutionInfo {
                    workflow_id: "saved-search".into(),
                    workflow_type: Some(wire::WorkflowType {
                        name: "ReconcileSavedSearchesWorkflow".into(),
                    }),
                    task_queue: Some(wire::TaskQueue {
                        name: "cch-go".into(),
                        kind: wire::task_queue_kind::NORMAL,
                        normal_name: String::new(),
                    }),
                    ..Default::default()
                },
            )),
        }),
        policies: Some(wire::SchedulePolicies {
            overlap_policy: overlap,
            ..Default::default()
        }),
        state: Some(wire::ScheduleState::default()),
    };

    // Create schedule with SKIP policy.
    let created: wire::CreateScheduleResponse = sim
        .call_proto(
            skey.clone(),
            "/create",
            &wire::CreateScheduleRequest {
                namespace: "cch-go".into(),
                schedule_id: "saved-search-reconcile".into(),
                schedule: Some(make_schedule(wire::schedule_overlap_policy::SKIP)),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(!created.conflict_token.is_empty());

    // Duplicate create fails with ALREADY_EXISTS.
    let dup = sim
        .call_proto::<_, wire::CreateScheduleResponse>(
            skey.clone(),
            "/create",
            &wire::CreateScheduleRequest {
                namespace: "cch-go".into(),
                schedule_id: "saved-search-reconcile".into(),
                schedule: Some(make_schedule(wire::schedule_overlap_policy::SKIP)),
                ..Default::default()
            },
        )
        .unwrap_err();
    assert_eq!(dup.grpc_code, grpc_code::ALREADY_EXISTS);

    // Tick 1 at 02:00 UTC spawns first workflow.
    let t1 = (alakir_temporal::cron::utc_to_unix_secs(2026, 12, 1, 2, 0, 0) as u64) * 1000;
    sim.advance_and_fire_alarms(t1);
    let wft1 = sim.pop_workflow_task("cch-go", "cch-go", "w1").unwrap();
    let wf1_id = wft1
        .workflow_execution
        .as_ref()
        .unwrap()
        .workflow_id
        .clone();
    assert_eq!(wf1_id, "saved-search-2026-12-01T02:00:00Z");

    // wf1 starts a 10-minute timer so it remains cleanly RUNNING across the 02:05 tick.
    sim.call_proto::<_, wire::RespondWorkflowTaskCompletedResponse>(
        workflow_key("cch-go", &wf1_id),
        "/respond_workflow_task_completed",
        &wire::RespondWorkflowTaskCompletedRequest {
            task_token: wft1.task_token,
            identity: "w1".into(),
            commands: vec![wire::Command {
                command_type: wire::command_type::START_TIMER,
                attributes: Some(wire::command::Attributes::StartTimerCommandAttributes(
                    wire::StartTimerCommandAttributes {
                        timer_id: "long-work".into(),
                        start_to_fire_timeout: Some(wire::ms_to_duration(600_000)),
                    },
                )),
            }],
            ..Default::default()
        },
    )
    .unwrap();

    // Tick 2 at 02:05 UTC while wf1 is still running → SKIPPED!
    let t2 = (alakir_temporal::cron::utc_to_unix_secs(2026, 12, 1, 2, 5, 0) as u64) * 1000;
    sim.advance_and_fire_alarms(t2);
    assert!(sim.pop_workflow_task("cch-go", "cch-go", "w1").is_none());

    let desc: wire::DescribeScheduleResponse = sim
        .call_proto(
            skey.clone(),
            "/describe",
            &wire::DescribeScheduleRequest {
                namespace: "cch-go".into(),
                schedule_id: "saved-search-reconcile".into(),
            },
        )
        .unwrap();
    assert_eq!(desc.info.as_ref().unwrap().action_count, 1);
    assert_eq!(desc.info.as_ref().unwrap().overlap_skipped, 1);

    // Signal wf1 to wake it up and complete it → clears running_workflows on Schedule DO.
    sim.call_proto::<_, wire::SignalWorkflowExecutionResponse>(
        workflow_key("cch-go", &wf1_id),
        "/signal",
        &wire::SignalWorkflowExecutionRequest {
            namespace: "cch-go".into(),
            workflow_execution: Some(wire::WorkflowExecution {
                workflow_id: wf1_id.clone(),
                run_id: String::new(),
            }),
            signal_name: "finish".into(),
            ..Default::default()
        },
    )
    .unwrap();
    let wft1_done = sim.pop_workflow_task("cch-go", "cch-go", "w1").unwrap();
    sim.call_proto::<_, wire::RespondWorkflowTaskCompletedResponse>(
        workflow_key("cch-go", &wf1_id),
        "/respond_workflow_task_completed",
        &wire::RespondWorkflowTaskCompletedRequest {
            task_token: wft1_done.task_token,
            identity: "w1".into(),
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
    .unwrap();

    // Update schedule to ALLOW_ALL, then tick twice without completing → both spawn!
    sim.call_proto::<_, wire::UpdateScheduleResponse>(
        skey.clone(),
        "/update",
        &wire::UpdateScheduleRequest {
            namespace: "cch-go".into(),
            schedule_id: "saved-search-reconcile".into(),
            schedule: Some(make_schedule(wire::schedule_overlap_policy::ALLOW_ALL)),
            conflict_token: desc.conflict_token,
            ..Default::default()
        },
    )
    .unwrap();

    let t3 = (alakir_temporal::cron::utc_to_unix_secs(2026, 12, 1, 2, 10, 0) as u64) * 1000;
    sim.advance_and_fire_alarms(t3);
    let wft3 = sim.pop_workflow_task("cch-go", "cch-go", "w1").unwrap();
    assert_eq!(
        wft3.workflow_execution.as_ref().unwrap().workflow_id,
        "saved-search-2026-12-01T02:10:00Z"
    );

    let t4 = (alakir_temporal::cron::utc_to_unix_secs(2026, 12, 1, 2, 15, 0) as u64) * 1000;
    sim.advance_and_fire_alarms(t4);
    let mut popped_ids = Vec::new();
    while let Some(w) = sim.pop_workflow_task("cch-go", "cch-go", "w1") {
        popped_ids.push(w.workflow_execution.unwrap().workflow_id);
    }
    assert!(popped_ids.contains(&"saved-search-2026-12-01T02:15:00Z".to_string()));
}

#[test]
fn wft_timeout_activity_timeout_and_stale_token_fencing() {
    let mut sim = SimCluster::new(1_700_000_000_000);
    let wf_key = workflow_key("default", "timeout-wf");

    sim.call_proto::<_, wire::StartWorkflowExecutionResponse>(
        wf_key.clone(),
        "/start",
        &wire::StartWorkflowExecutionRequest {
            namespace: "default".into(),
            workflow_id: "timeout-wf".into(),
            workflow_type: Some(wire::WorkflowType {
                name: "TimeoutWf".into(),
            }),
            task_queue: Some(wire::TaskQueue {
                name: "q1".into(),
                kind: wire::task_queue_kind::NORMAL,
                normal_name: String::new(),
            }),
            workflow_task_timeout: Some(wire::ms_to_duration(5_000)),
            ..Default::default()
        },
    )
    .unwrap();

    // Pop WFT attempt 1 and let it time out after 5s!
    let wft1 = sim.pop_workflow_task("default", "q1", "slow-w1").unwrap();
    assert_eq!(wft1.attempt, 1);
    sim.advance_and_fire_alarms(1_700_000_005_000);

    // Stale WFT1 completion must be rejected!
    let stale_err = sim
        .call_proto::<_, wire::RespondWorkflowTaskCompletedResponse>(
            wf_key.clone(),
            "/respond_workflow_task_completed",
            &wire::RespondWorkflowTaskCompletedRequest {
                task_token: wft1.task_token,
                identity: "slow-w1".into(),
                ..Default::default()
            },
        )
        .unwrap_err();
    assert_eq!(stale_err.grpc_code, grpc_code::NOT_FOUND);

    // Attempt 2 is automatically dispatched after WFT timeout.
    let wft2 = sim.pop_workflow_task("default", "q1", "fast-w2").unwrap();
    assert_eq!(wft2.attempt, 2);
    sim.call_proto::<_, wire::RespondWorkflowTaskCompletedResponse>(
        wf_key.clone(),
        "/respond_workflow_task_completed",
        &wire::RespondWorkflowTaskCompletedRequest {
            task_token: wft2.task_token,
            identity: "fast-w2".into(),
            commands: vec![wire::Command {
                command_type: wire::command_type::SCHEDULE_ACTIVITY_TASK,
                attributes: Some(
                    wire::command::Attributes::ScheduleActivityTaskCommandAttributes(
                        wire::ScheduleActivityTaskCommandAttributes {
                            activity_id: "slow-act".into(),
                            activity_type: Some(wire::ActivityType {
                                name: "SlowAct".into(),
                            }),
                            start_to_close_timeout: Some(wire::ms_to_duration(2_000)),
                            retry_policy: Some(wire::RetryPolicy {
                                initial_interval: Some(wire::ms_to_duration(500)),
                                backoff_coefficient: 2.0,
                                maximum_attempts: 2,
                                ..Default::default()
                            }),
                            ..Default::default()
                        },
                    ),
                ),
            }],
            ..Default::default()
        },
    )
    .unwrap();

    // Activity attempt 1 times out after 2s → retries after 500ms backoff → attempt 2 succeeds!
    let act1 = sim.pop_activity_task("default", "q1", "w1").unwrap();
    assert_eq!(act1.attempt, 1);
    sim.advance_and_fire_alarms(1_700_000_007_000); // StartToCloseTimeout fires
    sim.advance_and_fire_alarms(1_700_000_007_500); // Retry backoff fires

    // Stale act1 completion is rejected!
    let stale_act = sim
        .call_proto::<_, wire::RespondActivityTaskCompletedResponse>(
            wf_key.clone(),
            "/respond_activity_task_completed",
            &wire::RespondActivityTaskCompletedRequest {
                task_token: act1.task_token,
                identity: "w1".into(),
                namespace: "default".into(),
                ..Default::default()
            },
        )
        .unwrap_err();
    assert_eq!(stale_act.grpc_code, grpc_code::NOT_FOUND);

    let act2 = sim.pop_activity_task("default", "q1", "w2").unwrap();
    assert_eq!(act2.attempt, 2);
    sim.call_proto::<_, wire::RespondActivityTaskCompletedResponse>(
        wf_key,
        "/respond_activity_task_completed",
        &wire::RespondActivityTaskCompletedRequest {
            task_token: act2.task_token,
            result: Some(json_payloads(r#""ok""#)),
            identity: "w2".into(),
            namespace: "default".into(),
        },
    )
    .unwrap();
    assert!(sim.pop_workflow_task("default", "q1", "w2").is_some());
}
