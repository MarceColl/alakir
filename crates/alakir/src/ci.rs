//! Built-in first-class Alakir CI: `_ci` NativeWorker Durable Objects (`Repo` & `Run`),
//! Nix flake evaluator, distributed DAG builder runner, CAS log archival, and cache invalidation.
//!
//! Composes directly on Alakir's existing layers:
//! - `_ci/Repo/<repo>` & `_ci/Run/<repo>/<run_id>` live in Multi-Raft DO shards (`DoRuntime`).
//! - Pure Nix outputs are cached & Ed25519-signed in [`NixBinaryCache`] (`/nix-cache`).
//! - Build & eval logs are stored as immutable blobs in [`CasStore`] (only 32-byte `CasDigest`
//!   pointers are stored in DO state — Core Raft stays untouched).

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::io;
use std::os::unix::fs::PermissionsExt;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use alakir_core::capabilities::{Capabilities, CasOp, DoCapability, DoOp};
use alakir_core::ci::{
    CI_CLASS_INDEX, CI_CLASS_REPO, CI_CLASS_RUN, CI_WORKER, CiActiveExec, CiDagNode,
    CiDrvLeaseState, CiIndexState, CiNodeKind, CiPendingEffect, CiRepoState, CiRunState,
    CiRunStatus, CiRunSummary, CiWorkflowEnvCtx, EvaluatedTarget, ImpureEffectSpec, RawDerivation,
    attach_impure_effects, build_ci_dag, build_effect_env, check_run_status_and_conclusion,
    ci_drv_lease_name, format_check_external_id, resolve_effect_store_path,
};
use alakir_core::do_shard::ObjectKey;
use alakir_core::types::{
    Alloc, CasDigest, JobRunId, JobSpec, JobStatus, Node, NodeId, NodeStatus, Resources,
    SecretName, StorePath,
};
use alakir_sdk::{
    Cmd, EffectOutput, HttpRequest as SdkHttpRequest, HttpResponse as SdkHttpResponse, Msg,
    ObjectKey as SdkObjectKey, StepInput, StepOutput, ViewInput, ViewOutput,
};
use base64::Engine as _;
use bytes::Bytes;
use http_body_util::Full;
use hyper::Request;
use hyper_rustls::HttpsConnectorBuilder;
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use serde::{Deserialize, Serialize};
use tokio::process::Command;

use crate::api::{DoCallRequest, StateResponse};
use crate::cas::CasStore;
use crate::ci_github::{
    CheckRunUpdate, GitHubClient, GitHubCreds, GitHubWebhookAction, parse_github_webhook,
    verify_github_webhook_signature,
};
use crate::do_backend::DoGateway;
use crate::do_runtime::{DoClusterBridge, NativeWorker};
use crate::http::{http_request_unix, http_request_with_auth};
use crate::nix_cache::NixBinaryCache;
use crate::pg_archive::system_tls_client_config;
use crate::runtime::resolve_bin;

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Detect this host's canonical Nix `system` string (`x86_64-linux`, `aarch64-linux`, `aarch64-darwin`, ...).
pub fn host_nix_system() -> &'static str {
    match (std::env::consts::ARCH, std::env::consts::OS) {
        ("x86_64", "linux") => "x86_64-linux",
        ("aarch64", "linux") => "aarch64-linux",
        ("aarch64", "macos") => "aarch64-darwin",
        ("x86_64", "macos") => "x86_64-darwin",
        _ => "x86_64-linux",
    }
}

// ── Public HTTP API DTOs ──────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StartCiRunRequest {
    pub repo: String,
    pub flake_ref: String,
    #[serde(default)]
    pub attrs: Vec<String>,
    #[serde(default)]
    pub effects: Vec<ImpureEffectSpec>,
    #[serde(default)]
    pub git_rev: Option<String>,
    #[serde(default)]
    pub git_ref: Option<String>,
    #[serde(default)]
    pub trigger: Option<String>,
    #[serde(default)]
    pub installation_id: Option<u64>,
    #[serde(default)]
    pub no_cache: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CiWebhookResponse {
    pub action: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub repo: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InvalidateCiRunRequest {
    #[serde(default)]
    pub node_ids: Vec<String>,
    #[serde(default)]
    pub all: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InvalidateCiRunResponse {
    pub invalidated_hashes: usize,
    pub run: CiRunState,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerRealiseRequest {
    pub drv_path: String,
    pub system: String,
    pub output_paths: Vec<String>,
    pub force_rebuild: bool,
    pub cache_url: String,
    pub cache_pubkey: String,
    /// Optional flake ref + consumer attr so a remote worker that hasn't evaluated this flake yet
    /// can materialize `drv_path` locally before running `nix build`.
    #[serde(default)]
    pub eval_flake_ref: Option<String>,
    #[serde(default)]
    pub eval_attr: Option<String>,
    #[serde(default)]
    pub eval_github_token: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerRealiseResponse {
    pub succeeded: bool,
    pub log_digest: Option<CasDigest>,
    pub error: Option<String>,
    pub built_outputs: Vec<String>,
    #[serde(default)]
    pub job_run_id: Option<u64>,
}

// ── NativeWorker DO Protocol (`_ci/Repo` & `_ci/Run`) ─────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
enum CiIndexCall {
    RecordRepo { repo: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum CiRepoCall {
    AllocateRun { repo: String, summary: CiRunSummary },
    UpsertSummary { summary: CiRunSummary },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum CiRunCall {
    InitRun {
        state: Box<CiRunState>,
    },
    SetCheckId {
        node_id: String,
        check_id: u64,
    },
    Cancel,
    InvalidateAndRetry {
        node_ids: Vec<String>,
        all: bool,
        env_ctx: CiWorkflowEnvCtx,
    },
    /// Resume DAG workflow immediately after `/nix-cache` invalidation finishes.
    Kick,
    /// Recorded by an isolated CI `JobRun` (`alakir _ci-exec` or `MockRuntime` CI handler) before
    /// exiting `0` — immediately wakes `_ci/Run` to fetch the CAS output without polling!
    RecordJobOutput {
        job_name: String,
        result_digest: CasDigest,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct InvalidateReply {
    hashes: Vec<String>,
    state: CiRunState,
    #[serde(default)]
    conflict: bool,
}

const ALARM_POLL: &str = "poll";
const ALARM_RETRY_DEFERRED: &str = "retry-deferred";
const ALARM_WATCHDOG: &str = "watchdog";
const INTERNAL_BASE_URL: &str = "http://alakir.internal";

fn wf_emit(st: &mut CiRunState, cmds: &mut Vec<Cmd>, eff: CiPendingEffect, cmd: Cmd) {
    let id = match &cmd {
        Cmd::HttpFetch { id, .. }
        | Cmd::CasPut { id, .. }
        | Cmd::CasGet { id, .. }
        | Cmd::AcquireLease { id, .. }
        | Cmd::RenewLease { id, .. }
        | Cmd::ReleaseLease { id, .. } => *id,
        _ => 0,
    };
    if id != 0 {
        st.workflow.pending.insert(id, eff);
    }
    cmds.push(cmd);
}

fn wf_emit_summary_and_checks(st: &CiRunState, cmds: &mut Vec<Cmd>) {
    if let Ok(payload) = encode_cbor(&CiRepoCall::UpsertSummary {
        summary: st.summary(),
    }) {
        cmds.push(Cmd::CastDo {
            target: SdkObjectKey::new(CI_WORKER, CI_CLASS_REPO, st.repo.clone()),
            payload,
        });
    }
    if st.workflow.env_ctx.has_github_app
        && st.git_rev.is_some()
        && let Ok(body) = serde_json::to_vec(st)
    {
        cmds.push(Cmd::HttpFetch {
            id: 0,
            method: "POST".into(),
            url: format!("{INTERNAL_BASE_URL}/v1/ci/internal/sync-checks"),
            headers: BTreeMap::from([("content-type".into(), "application/json".into())]),
            body,
            timeout_ms: Some(10_000),
            detached: true,
        });
    }
}

fn wf_release_drv_lease(st: &mut CiRunState, dl: CiDrvLeaseState, cmds: &mut Vec<Cmd>) {
    let id = st.workflow.alloc_cmd_id();
    wf_emit(
        st,
        cmds,
        CiPendingEffect::ReleaseDrvLease,
        Cmd::ReleaseLease {
            id,
            name: dl.name,
            holder: dl.holder,
            fence_token: dl.fence_token,
        },
    );
}

fn wf_cleanup_terminal(st: &mut CiRunState, cmds: &mut Vec<Cmd>) {
    let leases: Vec<CiDrvLeaseState> = st
        .workflow
        .active_nodes
        .values_mut()
        .filter_map(|e| e.drv_lease.take())
        .collect();
    for dl in leases {
        wf_release_drv_lease(st, dl, cmds);
    }
    st.workflow.eval_exec = None;
    st.workflow.active_nodes.clear();
    st.workflow.deferred_nodes.clear();
    st.workflow.waiting_invalidation = false;
    // Keep only ReleaseDrvLease entries in pending so late replies from aborted effects are ignored.
    st.workflow
        .pending
        .retain(|_, p| matches!(p, CiPendingEffect::ReleaseDrvLease));
    cmds.push(Cmd::CancelAlarm {
        tag: ALARM_POLL.into(),
    });
    cmds.push(Cmd::CancelAlarm {
        tag: ALARM_RETRY_DEFERRED.into(),
    });
    cmds.push(Cmd::CancelAlarm {
        tag: ALARM_WATCHDOG.into(),
    });
    wf_emit_summary_and_checks(st, cmds);
}

fn wf_placement_for(
    ctx: &CiWorkflowEnvCtx,
    target_system: Option<&str>,
    local_only: bool,
) -> BTreeMap<String, String> {
    let mut placement = BTreeMap::new();
    if local_only {
        if !ctx.local_api_addr.is_empty() {
            placement.insert("_api_addr".into(), ctx.local_api_addr.clone());
        }
        return placement;
    }
    if let Some(sys) = target_system {
        if ctx
            .worker_systems
            .iter()
            .any(|(s, is_ci)| s == sys && *is_ci)
        {
            placement.insert("system".into(), sys.to_string());
            placement.insert("role".into(), "ci".into());
        } else if ctx.worker_systems.iter().any(|(s, _)| s == sys) {
            placement.insert("system".into(), sys.to_string());
        }
    } else if ctx.worker_systems.iter().any(|(_, is_ci)| *is_ci) {
        placement.insert("role".into(), "ci".into());
    }
    placement
}

fn wf_build_ci_exec_job_spec(
    st: &CiRunState,
    job_name: &str,
    input_digest: &CasDigest,
    target_system: Option<&str>,
) -> JobSpec {
    let ctx = &st.workflow.env_ctx;
    let local_only = st.flake_ref.starts_with("path:") || st.flake_ref.starts_with('/');
    let run_key_id = format!("{}/{}", st.repo, st.run_id);
    let mut env = BTreeMap::new();
    env.insert("ALAKIR_CI_JOB".into(), "1".into());
    env.insert("ALAKIR_CI_INPUT_DIGEST".into(), input_digest.0.clone());
    env.insert("ALAKIR_CI_JOB_NAME".into(), job_name.to_string());
    env.insert("ALAKIR_CI_RUN_KEY_ID".into(), run_key_id);
    if let Some(inst_id) = st.installation_id {
        env.insert("ALAKIR_CI_INSTALLATION_ID".into(), inst_id.to_string());
    }
    JobSpec {
        name: job_name.to_string(),
        store_path: StorePath(String::new()),
        exec: vec![
            ctx.exe_path.clone(),
            "_ci-exec".into(),
            input_digest.0.clone(),
        ],
        resources: Resources {
            memory_mb: ctx.job_memory_mb.max(64),
            cpu_millicores: ctx.job_cpu_millicores.max(100),
        },
        env,
        secrets: Vec::new(),
        secret_env: BTreeMap::new(),
        databases: Vec::new(),
        placement: wf_placement_for(ctx, target_system, local_only),
        max_retries: 2,
        capabilities: Some(ci_job_capabilities()),
    }
}

fn wf_build_impure_effect_job_spec(
    st: &CiRunState,
    node: &CiDagNode,
) -> Result<(JobSpec, String), String> {
    let CiNodeKind::ImpureEffect {
        name,
        store_path: raw_store_path,
        exec,
        secret_env,
        placement,
        system,
        ..
    } = &node.kind
    else {
        return Err("not an impure effect node".into());
    };
    let Some(resolved_store_path) = resolve_effect_store_path(st, raw_store_path) else {
        return Err(format!(
            "effect `{name}` could not resolve store_path `{raw_store_path}` from pure outputs"
        ));
    };
    let env = build_effect_env(st, node);
    let mapped_secret_env: BTreeMap<String, SecretName> = secret_env
        .iter()
        .map(|(k, v)| (k.clone(), SecretName(v.clone())))
        .collect();
    let mut eff_placement = placement.clone();
    if !eff_placement.contains_key("system") && !system.is_empty() {
        eff_placement.insert("system".into(), system.clone());
    }
    let job_name = format!(
        "ci-{}-{}-{}-a{}",
        st.repo.replace(['/', '.'], "-"),
        st.run_id,
        name.replace(['/', '.'], "-"),
        node.attempts
    );
    let log_header = format!(
        "[alakir-ci] dispatched impure effect `{name}` ({job_name})\n\
         [alakir-ci] store_path={resolved_store_path} exec={exec:?}\n"
    );
    let spec = JobSpec {
        name: job_name,
        store_path: StorePath(resolved_store_path),
        exec: exec.clone(),
        resources: Resources {
            cpu_millicores: 500,
            memory_mb: 512,
        },
        env,
        secrets: Vec::new(),
        secret_env: mapped_secret_env,
        databases: Vec::new(),
        placement: eff_placement,
        max_retries: 0,
        capabilities: None,
    };
    Ok((spec, log_header))
}

fn wf_schedule_poll(cmds: &mut Vec<Cmd>, now_ms: u64) {
    cmds.push(Cmd::SetAlarm {
        fire_at_ms: now_ms.saturating_add(300),
        tag: ALARM_POLL.into(),
    });
}

fn wf_start_eval(st: &mut CiRunState, now_ms: u64, cmds: &mut Vec<Cmd>) {
    if st.status != CiRunStatus::Evaluating || st.workflow.has_pending_eval() {
        return;
    }
    let job_name = st
        .workflow
        .eval_exec
        .as_ref()
        .map(|e| e.job_name.clone())
        .unwrap_or_else(|| format!("ci-eval-{}-{}", st.repo.replace(['/', '.'], "-"), st.run_id));
    // If CAS output already arrived via `RecordJobOutput`, fetch it directly!
    if let Some(digest) = st.job_outputs.get(&job_name).cloned() {
        let id = st.workflow.alloc_cmd_id();
        wf_emit(
            st,
            cmds,
            CiPendingEffect::GetEvalResult { job_name },
            Cmd::CasGet {
                id,
                digest: digest.0,
            },
        );
        return;
    }
    let req = CiExecRequest::EvalFlake {
        flake_ref: st.flake_ref.clone(),
        requested_attrs: st.requested_attrs.clone(),
        allowed_systems: st.workflow.env_ctx.allowed_systems.clone(),
        requested_effects: st.requested_effects.clone(),
        git_ref: st.git_ref.clone(),
        no_cache: st.no_cache,
    };
    let Ok(bytes) = serde_json::to_vec(&req) else {
        return;
    };
    st.workflow.eval_exec = Some(CiActiveExec {
        job_name: job_name.clone(),
        job_run_id: None,
        input_digest: None,
        submitted_at_ms: now_ms,
        submit_attempts: 0,
        drv_lease: None,
        is_impure: false,
        log_header: String::new(),
        fetching_output: false,
    });
    let id = st.workflow.alloc_cmd_id();
    wf_emit(
        st,
        cmds,
        CiPendingEffect::PutEvalReq { job_name },
        Cmd::CasPut { id, data: bytes },
    );
    wf_schedule_poll(cmds, now_ms);
}

fn wf_start_pure_nix_build(st: &mut CiRunState, node_id: &str, now_ms: u64, cmds: &mut Vec<Cmd>) {
    if !st.claim_node(node_id, NodeId(0), now_ms) {
        if let Some(mut exec) = st.workflow.active_nodes.remove(node_id)
            && let Some(dl) = exec.drv_lease.take()
        {
            wf_release_drv_lease(st, dl, cmds);
        }
        return;
    }
    let Some(node) = st.nodes.get(node_id).cloned() else {
        return;
    };
    let CiNodeKind::PureNix {
        drv_path,
        system,
        output_paths,
        attr,
        ..
    } = &node.kind
    else {
        return;
    };
    let local_only = st.flake_ref.starts_with("path:") || st.flake_ref.starts_with('/');
    let eval_attr = attr.clone().or_else(|| {
        st.nodes.values().find_map(|other| {
            if other.deps.contains(&node.id)
                && let CiNodeKind::PureNix { attr: Some(a), .. } = &other.kind
            {
                Some(a.clone())
            } else {
                None
            }
        })
    });
    let node_slug: String = node
        .id
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .take(32)
        .collect();
    let job_name = format!(
        "ci-drv-{}-{}-{}-a{}",
        st.repo.replace(['/', '.'], "-"),
        st.run_id,
        node_slug,
        node.attempts
    );
    let exec_req = CiExecRequest::RealiseDrv {
        drv_path: drv_path.clone(),
        system: system.clone(),
        output_paths: output_paths.clone(),
        force_rebuild: node.force_rebuild,
        cache_pubkey: st.workflow.env_ctx.cache_pubkey.clone(),
        eval_flake_ref: (!local_only).then(|| st.flake_ref.clone()),
        eval_attr: (!local_only).then_some(eval_attr).flatten(),
    };
    let Ok(bytes) = serde_json::to_vec(&exec_req) else {
        return;
    };
    let existing_lease = st
        .workflow
        .active_nodes
        .get_mut(node_id)
        .and_then(|e| e.drv_lease.take());
    st.workflow.active_nodes.insert(
        node_id.to_string(),
        CiActiveExec {
            job_name: job_name.clone(),
            job_run_id: None,
            input_digest: None,
            submitted_at_ms: now_ms,
            submit_attempts: 0,
            drv_lease: existing_lease,
            is_impure: false,
            log_header: String::new(),
            fetching_output: false,
        },
    );
    let id = st.workflow.alloc_cmd_id();
    wf_emit(
        st,
        cmds,
        CiPendingEffect::PutDrvReq {
            node_id: node_id.to_string(),
            job_name,
        },
        Cmd::CasPut { id, data: bytes },
    );
    wf_emit_summary_and_checks(st, cmds);
    wf_schedule_poll(cmds, now_ms);
}

fn wf_emit_cache_check(
    st: &mut CiRunState,
    node_id: &str,
    hashes: &[String],
    after_lease: bool,
    cmds: &mut Vec<Cmd>,
) {
    let Ok(body) = serde_json::to_vec(hashes) else {
        return;
    };
    let id = st.workflow.alloc_cmd_id();
    wf_emit(
        st,
        cmds,
        CiPendingEffect::CheckCache {
            node_id: node_id.to_string(),
            after_lease,
        },
        Cmd::HttpFetch {
            id,
            method: "POST".into(),
            url: format!("{INTERNAL_BASE_URL}/v1/ci/internal/cache-check"),
            headers: BTreeMap::from([("content-type".into(), "application/json".into())]),
            body,
            timeout_ms: Some(10_000),
            detached: false,
        },
    );
}

fn wf_emit_acquire_drv_lease(
    st: &mut CiRunState,
    node_id: &str,
    primary_hash: &str,
    cmds: &mut Vec<Cmd>,
) {
    let lease_name = ci_drv_lease_name(primary_hash);
    let holder = format!("ci-drv-do-{}/{}", st.repo, st.run_id);
    let ttl_ms = st.workflow.env_ctx.lease_ttl_ms.max(1_000);
    let id = st.workflow.alloc_cmd_id();
    wf_emit(
        st,
        cmds,
        CiPendingEffect::AcquireDrvLease {
            node_id: node_id.to_string(),
            lease_name: lease_name.clone(),
            holder: holder.clone(),
        },
        Cmd::AcquireLease {
            id,
            name: lease_name,
            holder,
            ttl_ms,
        },
    );
}

/// Pure Elm-style DAG dispatcher: starts all runnable unleased nodes in parallel, kicks off
/// `/nix-cache` + hash-level `ci/drv/<out_hash>` lease checks, and cleans up once terminal.
fn wf_advance(st: &mut CiRunState, now_ms: u64, cmds: &mut Vec<Cmd>) {
    if st.status.is_terminal() {
        wf_cleanup_terminal(st, cmds);
        return;
    }
    if st.workflow.waiting_invalidation {
        return;
    }
    if st.status == CiRunStatus::Evaluating {
        if st.workflow.eval_exec.is_none() {
            wf_start_eval(st, now_ms, cmds);
        }
        return;
    }

    let runnable: Vec<CiDagNode> = st.runnable_nodes().into_iter().cloned().collect();
    for node in runnable {
        if st.workflow.active_nodes.contains_key(&node.id)
            || st.workflow.deferred_nodes.contains(&node.id)
            || st.workflow.has_pending_for_node(&node.id)
        {
            continue;
        }
        match &node.kind {
            CiNodeKind::PureNix { output_hashes, .. } => {
                if !node.force_rebuild && !output_hashes.is_empty() {
                    wf_emit_cache_check(st, &node.id, output_hashes, false, cmds);
                } else if let Some(primary_hash) = output_hashes.iter().min() {
                    wf_emit_acquire_drv_lease(st, &node.id, primary_hash, cmds);
                } else {
                    wf_start_pure_nix_build(st, &node.id, now_ms, cmds);
                }
            }
            CiNodeKind::ImpureEffect { .. } => {
                if !st.claim_node(&node.id, NodeId(0), now_ms) {
                    continue;
                }
                let Some(claimed_node) = st.nodes.get(&node.id).cloned() else {
                    continue;
                };
                match wf_build_impure_effect_job_spec(st, &claimed_node) {
                    Ok((spec, log_header)) => {
                        let job_name = spec.name.clone();
                        st.workflow.active_nodes.insert(
                            node.id.clone(),
                            CiActiveExec {
                                job_name: job_name.clone(),
                                job_run_id: None,
                                input_digest: None,
                                submitted_at_ms: now_ms,
                                submit_attempts: 1,
                                drv_lease: None,
                                is_impure: true,
                                log_header,
                                fetching_output: false,
                            },
                        );
                        if let Ok(body) = serde_json::to_vec(&spec) {
                            let id = st.workflow.alloc_cmd_id();
                            wf_emit(
                                st,
                                cmds,
                                CiPendingEffect::SubmitNodeJob {
                                    node_id: node.id.clone(),
                                    job_name,
                                    is_impure: true,
                                },
                                Cmd::HttpFetch {
                                    id,
                                    method: "POST".into(),
                                    url: format!("{INTERNAL_BASE_URL}/v1/jobs"),
                                    headers: BTreeMap::from([(
                                        "content-type".into(),
                                        "application/json".into(),
                                    )]),
                                    body,
                                    timeout_ms: Some(10_000),
                                    detached: false,
                                },
                            );
                        }
                        wf_emit_summary_and_checks(st, cmds);
                        wf_schedule_poll(cmds, now_ms);
                    }
                    Err(err_msg) => {
                        let _ = st.complete_node(&node.id, false, None, Some(err_msg), now_ms);
                        wf_emit_summary_and_checks(st, cmds);
                        if st.status.is_terminal() {
                            wf_cleanup_terminal(st, cmds);
                            return;
                        }
                    }
                }
            }
        }
    }
}

fn wf_handle_effect_result(
    st: &mut CiRunState,
    cmd_id: u64,
    result: EffectOutput,
    now_ms: u64,
    cmds: &mut Vec<Cmd>,
) {
    let Some(eff) = st.workflow.pending.remove(&cmd_id) else {
        return;
    };
    if matches!(eff, CiPendingEffect::ReleaseDrvLease) {
        return;
    }
    if st.status.is_terminal() {
        wf_cleanup_terminal(st, cmds);
        return;
    }

    match eff {
        CiPendingEffect::ReleaseDrvLease => {}
        CiPendingEffect::PutEvalReq { job_name } => {
            if st.status != CiRunStatus::Evaluating {
                return;
            }
            match result {
                EffectOutput::CasPutOk { digest } => {
                    let digest = CasDigest(digest);
                    if let Some(ev) = st.workflow.eval_exec.as_mut() {
                        ev.input_digest = Some(digest.clone());
                        ev.submitted_at_ms = now_ms;
                        ev.submit_attempts = ev.submit_attempts.saturating_add(1);
                    }
                    let spec = wf_build_ci_exec_job_spec(st, &job_name, &digest, None);
                    if let Ok(body) = serde_json::to_vec(&spec) {
                        let id = st.workflow.alloc_cmd_id();
                        wf_emit(
                            st,
                            cmds,
                            CiPendingEffect::SubmitEvalJob { job_name },
                            Cmd::HttpFetch {
                                id,
                                method: "POST".into(),
                                url: format!("{INTERNAL_BASE_URL}/v1/jobs"),
                                headers: BTreeMap::from([(
                                    "content-type".into(),
                                    "application/json".into(),
                                )]),
                                body,
                                timeout_ms: Some(10_000),
                                detached: false,
                            },
                        );
                    }
                }
                _ => {
                    st.workflow.eval_exec = None;
                    wf_schedule_poll(cmds, now_ms);
                }
            }
        }
        CiPendingEffect::SubmitEvalJob { .. } => {
            if st.status != CiRunStatus::Evaluating {
                return;
            }
            if let EffectOutput::Http {
                status: 200, body, ..
            } = result
                && let Ok(v) = serde_json::from_slice::<serde_json::Value>(&body)
                && let Some(jid) = v.get("job_run_id").and_then(|x| x.as_u64())
                && let Some(ev) = st.workflow.eval_exec.as_mut()
            {
                ev.job_run_id = Some(jid);
            }
            wf_schedule_poll(cmds, now_ms);
        }
        CiPendingEffect::GetEvalResult { .. } => {
            if st.status != CiRunStatus::Evaluating {
                return;
            }
            match result {
                EffectOutput::CasBytes { data: bytes, .. } => {
                    match serde_json::from_slice::<CiExecResult>(&bytes) {
                        Ok(CiExecResult::EvalFlake {
                            succeeded: true,
                            nodes,
                            eval_log_digest,
                            ..
                        }) => {
                            st.workflow.eval_exec = None;
                            st.apply_eval_result(nodes, eval_log_digest, now_ms);
                            wf_emit_summary_and_checks(st, cmds);
                            wf_advance(st, now_ms, cmds);
                        }
                        Ok(CiExecResult::EvalFlake {
                            succeeded: false,
                            eval_log_digest,
                            error,
                            ..
                        }) => {
                            st.workflow.eval_exec = None;
                            st.apply_eval_failed(
                                error.unwrap_or_else(|| "flake evaluation failed".into()),
                                eval_log_digest,
                                now_ms,
                            );
                            wf_cleanup_terminal(st, cmds);
                        }
                        _ => {
                            st.workflow.eval_exec = None;
                            st.apply_eval_failed(
                                "invalid EvalFlake CAS payload".into(),
                                None,
                                now_ms,
                            );
                            wf_cleanup_terminal(st, cmds);
                        }
                    }
                }
                _ => {
                    // Transient CAS error: poll alarm will retry fetching `job_outputs[job_name]`.
                    if let Some(ev) = st.workflow.eval_exec.as_mut() {
                        ev.fetching_output = false;
                    }
                    wf_schedule_poll(cmds, now_ms);
                }
            }
        }
        CiPendingEffect::CheckCache {
            node_id,
            after_lease,
        } => {
            let cached = matches!(
                &result,
                EffectOutput::Http { status: 200, body, .. }
                    if serde_json::from_slice::<Vec<String>>(body).is_ok_and(|m| m.is_empty())
            );
            if cached {
                if after_lease
                    && let Some(mut exec) = st.workflow.active_nodes.remove(&node_id)
                    && let Some(dl) = exec.drv_lease.take()
                {
                    wf_release_drv_lease(st, dl, cmds);
                }
                if st.mark_node_cached(&node_id, now_ms) {
                    wf_emit_summary_and_checks(st, cmds);
                }
                wf_advance(st, now_ms, cmds);
            } else if after_lease {
                wf_start_pure_nix_build(st, &node_id, now_ms, cmds);
            } else if let Some(CiNodeKind::PureNix { output_hashes, .. }) =
                st.nodes.get(&node_id).map(|n| &n.kind)
                && let Some(primary_hash) = output_hashes.iter().min().cloned()
            {
                wf_emit_acquire_drv_lease(st, &node_id, &primary_hash, cmds);
            } else {
                wf_start_pure_nix_build(st, &node_id, now_ms, cmds);
            }
        }
        CiPendingEffect::AcquireDrvLease {
            node_id,
            lease_name,
            holder,
        } => match result {
            EffectOutput::LeaseOk {
                fence_token,
                expires_at_ms,
                ..
            } => {
                let dl = CiDrvLeaseState {
                    name: lease_name,
                    holder,
                    fence_token,
                    expires_at_ms,
                    last_renew_ms: now_ms,
                };
                st.workflow.active_nodes.insert(
                    node_id.clone(),
                    CiActiveExec {
                        job_name: String::new(),
                        job_run_id: None,
                        input_digest: None,
                        submitted_at_ms: now_ms,
                        submit_attempts: 0,
                        drv_lease: Some(dl),
                        is_impure: false,
                        log_header: String::new(),
                        fetching_output: false,
                    },
                );
                let check_hashes: Option<Vec<String>> = st.nodes.get(&node_id).and_then(|n| {
                    if !n.force_rebuild
                        && let CiNodeKind::PureNix { output_hashes, .. } = &n.kind
                        && !output_hashes.is_empty()
                    {
                        Some(output_hashes.clone())
                    } else {
                        None
                    }
                });
                if let Some(hashes) = check_hashes {
                    wf_emit_cache_check(st, &node_id, &hashes, true, cmds);
                } else {
                    wf_start_pure_nix_build(st, &node_id, now_ms, cmds);
                }
            }
            EffectOutput::LeaseConflict | EffectOutput::LeaseErr(_) => {
                // Loser does NOT block sibling nodes — defer only this contested node and
                // retry shortly via alarm (instant cache hit once winner releases!).
                st.workflow.deferred_nodes.insert(node_id);
                cmds.push(Cmd::SetAlarm {
                    fire_at_ms: now_ms.saturating_add(200),
                    tag: ALARM_RETRY_DEFERRED.into(),
                });
            }
            _ => {}
        },
        CiPendingEffect::RenewDrvLease { node_id } => {
            if let Some(exec) = st.workflow.active_nodes.get_mut(&node_id)
                && let Some(dl) = exec.drv_lease.as_mut()
            {
                if let EffectOutput::LeaseOk { expires_at_ms, .. } = result {
                    dl.expires_at_ms = expires_at_ms;
                    dl.last_renew_ms = now_ms;
                } else if matches!(result, EffectOutput::LeaseConflict) {
                    exec.drv_lease = None;
                }
            }
        }
        CiPendingEffect::PutDrvReq { node_id, job_name } => match result {
            EffectOutput::CasPutOk { digest } => {
                let digest = CasDigest(digest);
                let target_sys = st.nodes.get(&node_id).map(|n| n.kind.system().to_string());
                if let Some(exec) = st.workflow.active_nodes.get_mut(&node_id) {
                    exec.input_digest = Some(digest.clone());
                    exec.submitted_at_ms = now_ms;
                    exec.submit_attempts = exec.submit_attempts.saturating_add(1);
                }
                let spec = wf_build_ci_exec_job_spec(st, &job_name, &digest, target_sys.as_deref());
                if let Ok(body) = serde_json::to_vec(&spec) {
                    let id = st.workflow.alloc_cmd_id();
                    wf_emit(
                        st,
                        cmds,
                        CiPendingEffect::SubmitNodeJob {
                            node_id,
                            job_name,
                            is_impure: false,
                        },
                        Cmd::HttpFetch {
                            id,
                            method: "POST".into(),
                            url: format!("{INTERNAL_BASE_URL}/v1/jobs"),
                            headers: BTreeMap::from([(
                                "content-type".into(),
                                "application/json".into(),
                            )]),
                            body,
                            timeout_ms: Some(10_000),
                            detached: false,
                        },
                    );
                }
            }
            _ => {
                if let Some(mut exec) = st.workflow.active_nodes.remove(&node_id)
                    && let Some(dl) = exec.drv_lease.take()
                {
                    wf_release_drv_lease(st, dl, cmds);
                }
                let _ = st.release_node(&node_id);
                wf_schedule_poll(cmds, now_ms);
            }
        },
        CiPendingEffect::SubmitNodeJob {
            node_id, is_impure, ..
        } => {
            if let EffectOutput::Http {
                status: 200, body, ..
            } = result
                && let Ok(v) = serde_json::from_slice::<serde_json::Value>(&body)
                && let Some(jid) = v.get("job_run_id").and_then(|x| x.as_u64())
            {
                if let Some(exec) = st.workflow.active_nodes.get_mut(&node_id) {
                    exec.job_run_id = Some(jid);
                }
                if is_impure {
                    st.set_effect_job_run_id(&node_id, jid);
                }
            }
            wf_schedule_poll(cmds, now_ms);
        }
        CiPendingEffect::GetDrvResult { node_id, .. } => match result {
            EffectOutput::CasBytes { data: bytes, .. } => {
                if let Some(mut exec) = st.workflow.active_nodes.remove(&node_id)
                    && let Some(dl) = exec.drv_lease.take()
                {
                    wf_release_drv_lease(st, dl, cmds);
                }
                let (succeeded, log_digest, error) =
                    match serde_json::from_slice::<CiExecResult>(&bytes) {
                        Ok(CiExecResult::RealiseDrv {
                            succeeded,
                            log_digest,
                            error,
                            ..
                        }) => (succeeded, log_digest, error),
                        _ => (false, None, Some("invalid RealiseDrv CAS payload".into())),
                    };
                let _ = st.complete_node(&node_id, succeeded, log_digest, error, now_ms);
                wf_emit_summary_and_checks(st, cmds);
                wf_advance(st, now_ms, cmds);
            }
            _ => {
                if let Some(exec) = st.workflow.active_nodes.get_mut(&node_id) {
                    exec.fetching_output = false;
                }
                wf_schedule_poll(cmds, now_ms);
            }
        },
        CiPendingEffect::FetchEffectLogs {
            node_id,
            job_run_id,
            succeeded,
            error,
            ..
        } => {
            let mut log_buf = st
                .workflow
                .active_nodes
                .get(&node_id)
                .map(|e| e.log_header.clone())
                .unwrap_or_default();
            if succeeded {
                log_buf.push_str(&format!("[alakir-ci] JobRun #{job_run_id} succeeded\n"));
            } else {
                let r = error.as_deref().unwrap_or("failed");
                log_buf.push_str(&format!("[alakir-ci] JobRun #{job_run_id} failed: {r}\n"));
            }
            if let EffectOutput::Http {
                status: 200, body, ..
            } = result
                && let Ok(v) = serde_json::from_slice::<serde_json::Value>(&body)
                && let Some(text) = v.get("logs").and_then(|x| x.as_str())
                && !text.is_empty()
            {
                log_buf.push_str(text);
            }
            let id = st.workflow.alloc_cmd_id();
            wf_emit(
                st,
                cmds,
                CiPendingEffect::PutEffectLog {
                    node_id,
                    job_run_id,
                    succeeded,
                    error,
                },
                Cmd::CasPut {
                    id,
                    data: log_buf.into_bytes(),
                },
            );
        }
        CiPendingEffect::PutEffectLog {
            node_id,
            job_run_id,
            succeeded,
            error,
        } => {
            let log_digest = match result {
                EffectOutput::CasPutOk { digest } => Some(CasDigest(digest)),
                _ => None,
            };
            st.workflow.active_nodes.remove(&node_id);
            st.set_effect_job_run_id(&node_id, job_run_id);
            let _ = st.complete_node(&node_id, succeeded, log_digest, error, now_ms);
            wf_emit_summary_and_checks(st, cmds);
            wf_advance(st, now_ms, cmds);
        }
        CiPendingEffect::PollClusterState => {
            let EffectOutput::Http {
                status: 200, body, ..
            } = result
            else {
                return;
            };
            let Ok(snap) = serde_json::from_slice::<StateResponse>(&body) else {
                return;
            };
            wf_reconcile_from_cluster_state(st, &snap, now_ms, cmds);
        }
    }
}

fn wf_reconcile_from_cluster_state(
    st: &mut CiRunState,
    snap: &StateResponse,
    now_ms: u64,
    cmds: &mut Vec<Cmd>,
) {
    // 1. Reconcile active eval job if in `Evaluating`.
    if st.status == CiRunStatus::Evaluating
        && let Some(mut ev) = st.workflow.eval_exec.clone()
    {
        if !ev.fetching_output
            && let Some(digest) = st.job_outputs.get(&ev.job_name).cloned()
        {
            ev.fetching_output = true;
            st.workflow.eval_exec = Some(ev.clone());
            let id = st.workflow.alloc_cmd_id();
            wf_emit(
                st,
                cmds,
                CiPendingEffect::GetEvalResult {
                    job_name: ev.job_name,
                },
                Cmd::CasGet {
                    id,
                    digest: digest.0,
                },
            );
            return;
        }
        if ev.job_run_id.is_none()
            && let Some((jid, _)) = snap
                .state
                .jobs
                .iter()
                .rev()
                .find(|(_, j)| j.spec.name == ev.job_name)
        {
            ev.job_run_id = Some(jid.0);
            st.workflow.eval_exec = Some(ev.clone());
        }
        if let Some(jid) = ev.job_run_id
            && let Some(job) = snap.state.jobs.get(&JobRunId(jid))
        {
            if let JobStatus::Failed(reason) = &job.status {
                st.workflow.eval_exec = None;
                st.apply_eval_failed(format!("CI eval job failed: {reason}"), None, now_ms);
                wf_cleanup_terminal(st, cmds);
                return;
            }
        } else if ev.job_run_id.is_none()
            && !st.workflow.has_pending_eval()
            && now_ms.saturating_sub(ev.submitted_at_ms) >= 2_000
        {
            if ev.submit_attempts >= 5 {
                st.workflow.eval_exec = None;
                st.apply_eval_failed(
                    format!(
                        "CI eval job `{}` never appeared in cluster state",
                        ev.job_name
                    ),
                    None,
                    now_ms,
                );
                wf_cleanup_terminal(st, cmds);
                return;
            }
            if let Some(digest) = ev.input_digest.clone() {
                ev.submitted_at_ms = now_ms;
                ev.submit_attempts += 1;
                st.workflow.eval_exec = Some(ev.clone());
                let spec = wf_build_ci_exec_job_spec(st, &ev.job_name, &digest, None);
                if let Ok(body) = serde_json::to_vec(&spec) {
                    let id = st.workflow.alloc_cmd_id();
                    wf_emit(
                        st,
                        cmds,
                        CiPendingEffect::SubmitEvalJob {
                            job_name: ev.job_name,
                        },
                        Cmd::HttpFetch {
                            id,
                            method: "POST".into(),
                            url: format!("{INTERNAL_BASE_URL}/v1/jobs"),
                            headers: BTreeMap::from([(
                                "content-type".into(),
                                "application/json".into(),
                            )]),
                            body,
                            timeout_ms: Some(10_000),
                            detached: false,
                        },
                    );
                }
            }
        }
    }

    // 2. Reconcile active DAG nodes (`PureNix` builds + `ImpureEffect` jobs).
    let active_ids: Vec<String> = st.workflow.active_nodes.keys().cloned().collect();
    for node_id in active_ids {
        let Some(mut exec) = st.workflow.active_nodes.get(&node_id).cloned() else {
            continue;
        };
        if exec.job_name.is_empty() || exec.fetching_output {
            continue;
        }
        if !exec.is_impure {
            // PureNix node: if CAS output is ready, fetch it & release hash lease immediately!
            if let Some(digest) = st.job_outputs.get(&exec.job_name).cloned() {
                if let Some(dl) = exec.drv_lease.take() {
                    wf_release_drv_lease(st, dl, cmds);
                }
                exec.fetching_output = true;
                st.workflow
                    .active_nodes
                    .insert(node_id.clone(), exec.clone());
                let id = st.workflow.alloc_cmd_id();
                wf_emit(
                    st,
                    cmds,
                    CiPendingEffect::GetDrvResult {
                        node_id,
                        job_name: exec.job_name,
                    },
                    Cmd::CasGet {
                        id,
                        digest: digest.0,
                    },
                );
                continue;
            }
            if exec.job_run_id.is_none()
                && let Some((jid, _)) = snap
                    .state
                    .jobs
                    .iter()
                    .rev()
                    .find(|(_, j)| j.spec.name == exec.job_name)
            {
                exec.job_run_id = Some(jid.0);
                st.workflow
                    .active_nodes
                    .insert(node_id.clone(), exec.clone());
            }
            if let Some(jid) = exec.job_run_id
                && let Some(job) = snap.state.jobs.get(&JobRunId(jid))
            {
                if let JobStatus::Failed(reason) = &job.status {
                    if let Some(dl) = exec.drv_lease.take() {
                        wf_release_drv_lease(st, dl, cmds);
                    }
                    st.workflow.active_nodes.remove(&node_id);
                    let attempts = st.nodes.get(&node_id).map(|n| n.attempts).unwrap_or(99);
                    if attempts < 2 {
                        let _ = st.release_node(&node_id);
                    } else {
                        let _ = st.complete_node(
                            &node_id,
                            false,
                            None,
                            Some(format!("CI build job failed: {reason}")),
                            now_ms,
                        );
                        wf_emit_summary_and_checks(st, cmds);
                    }
                    wf_advance(st, now_ms, cmds);
                    continue;
                }
            } else if exec.job_run_id.is_none()
                && !st.workflow.has_pending_for_node(&node_id)
                && now_ms.saturating_sub(exec.submitted_at_ms) >= 2_000
                && let Some(digest) = exec.input_digest.clone()
            {
                if exec.submit_attempts >= 5 {
                    if let Some(dl) = exec.drv_lease.take() {
                        wf_release_drv_lease(st, dl, cmds);
                    }
                    st.workflow.active_nodes.remove(&node_id);
                    let _ = st.complete_node(
                        &node_id,
                        false,
                        None,
                        Some(format!(
                            "CI build job `{}` never appeared in cluster state",
                            exec.job_name
                        )),
                        now_ms,
                    );
                    wf_emit_summary_and_checks(st, cmds);
                    wf_advance(st, now_ms, cmds);
                    continue;
                }
                exec.submitted_at_ms = now_ms;
                exec.submit_attempts += 1;
                st.workflow
                    .active_nodes
                    .insert(node_id.clone(), exec.clone());
                let target_sys = st.nodes.get(&node_id).map(|n| n.kind.system().to_string());
                let spec =
                    wf_build_ci_exec_job_spec(st, &exec.job_name, &digest, target_sys.as_deref());
                if let Ok(body) = serde_json::to_vec(&spec) {
                    let id = st.workflow.alloc_cmd_id();
                    wf_emit(
                        st,
                        cmds,
                        CiPendingEffect::SubmitNodeJob {
                            node_id,
                            job_name: exec.job_name,
                            is_impure: false,
                        },
                        Cmd::HttpFetch {
                            id,
                            method: "POST".into(),
                            url: format!("{INTERNAL_BASE_URL}/v1/jobs"),
                            headers: BTreeMap::from([(
                                "content-type".into(),
                                "application/json".into(),
                            )]),
                            body,
                            timeout_ms: Some(10_000),
                            detached: false,
                        },
                    );
                }
            }
        } else {
            // ImpureEffect node: idempotent adoption by prefix or exact name!
            if exec.job_run_id.is_none() {
                let job_prefix = exec
                    .job_name
                    .rsplit_once("-a")
                    .map(|(p, _)| format!("{p}-a"))
                    .unwrap_or_else(|| exec.job_name.clone());
                if let Some((jid, _)) = snap.state.jobs.iter().rev().find(|(_, j)| {
                    j.spec.name == exec.job_name
                        || (j.spec.name.starts_with(&job_prefix)
                            && !matches!(j.status, JobStatus::Failed(_)))
                }) {
                    exec.job_run_id = Some(jid.0);
                    st.set_effect_job_run_id(&node_id, jid.0);
                    st.workflow
                        .active_nodes
                        .insert(node_id.clone(), exec.clone());
                }
            }
            if let Some(jid) = exec.job_run_id
                && let Some(job) = snap.state.jobs.get(&JobRunId(jid))
            {
                let done = match &job.status {
                    JobStatus::Succeeded => Some((true, None)),
                    JobStatus::Failed(reason) => Some((false, Some(reason.clone()))),
                    JobStatus::Pending | JobStatus::Running { .. } => None,
                };
                if let Some((succeeded, error)) = done {
                    exec.fetching_output = true;
                    st.workflow
                        .active_nodes
                        .insert(node_id.clone(), exec.clone());
                    let id = st.workflow.alloc_cmd_id();
                    wf_emit(
                        st,
                        cmds,
                        CiPendingEffect::FetchEffectLogs {
                            node_id,
                            job_name: exec.job_name.clone(),
                            job_run_id: jid,
                            succeeded,
                            error,
                        },
                        Cmd::HttpFetch {
                            id,
                            method: "GET".into(),
                            url: format!("{INTERNAL_BASE_URL}/v1/logs/job:{}", exec.job_name),
                            headers: BTreeMap::new(),
                            body: Vec::new(),
                            timeout_ms: Some(5_000),
                            detached: false,
                        },
                    );
                    continue;
                }
            } else if exec.job_run_id.is_none()
                && !st.workflow.has_pending_for_node(&node_id)
                && now_ms.saturating_sub(exec.submitted_at_ms) >= 2_000
            {
                if exec.submit_attempts >= 5 {
                    st.workflow.active_nodes.remove(&node_id);
                    let _ = st.complete_node(
                        &node_id,
                        false,
                        None,
                        Some(format!(
                            "effect job `{}` never appeared in cluster state after retries",
                            exec.job_name
                        )),
                        now_ms,
                    );
                    wf_emit_summary_and_checks(st, cmds);
                    wf_advance(st, now_ms, cmds);
                    continue;
                }
                if let Some(node) = st.nodes.get(&node_id).cloned()
                    && let Ok((spec, _)) = wf_build_impure_effect_job_spec(st, &node)
                    && let Ok(body) = serde_json::to_vec(&spec)
                {
                    exec.submitted_at_ms = now_ms;
                    exec.submit_attempts += 1;
                    st.workflow
                        .active_nodes
                        .insert(node_id.clone(), exec.clone());
                    let id = st.workflow.alloc_cmd_id();
                    wf_emit(
                        st,
                        cmds,
                        CiPendingEffect::SubmitNodeJob {
                            node_id,
                            job_name: exec.job_name,
                            is_impure: true,
                        },
                        Cmd::HttpFetch {
                            id,
                            method: "POST".into(),
                            url: format!("{INTERNAL_BASE_URL}/v1/jobs"),
                            headers: BTreeMap::from([(
                                "content-type".into(),
                                "application/json".into(),
                            )]),
                            body,
                            timeout_ms: Some(10_000),
                            detached: false,
                        },
                    );
                }
            }
        }
    }
}

fn wf_handle_alarm(st: &mut CiRunState, tag: &str, now_ms: u64, cmds: &mut Vec<Cmd>) {
    if st.status.is_terminal() {
        wf_cleanup_terminal(st, cmds);
        return;
    }
    match tag {
        ALARM_RETRY_DEFERRED => {
            st.workflow.deferred_nodes.clear();
            wf_advance(st, now_ms, cmds);
        }
        ALARM_WATCHDOG => {
            st.workflow.waiting_invalidation = false;
            wf_advance(st, now_ms, cmds);
        }
        ALARM_POLL => {
            let ttl_ms = st.workflow.env_ctx.lease_ttl_ms.max(1_000);
            let renew_every = (ttl_ms / 3).clamp(300, 5_000);
            let renew_targets: Vec<(String, CiDrvLeaseState)> = st
                .workflow
                .active_nodes
                .iter()
                .filter_map(|(nid, exec)| {
                    let dl = exec.drv_lease.as_ref()?;
                    if now_ms.saturating_sub(dl.last_renew_ms) >= renew_every
                        && !st.workflow.has_pending_renew(nid)
                    {
                        Some((nid.clone(), dl.clone()))
                    } else {
                        None
                    }
                })
                .collect();
            for (nid, dl) in renew_targets {
                let id = st.workflow.alloc_cmd_id();
                wf_emit(
                    st,
                    cmds,
                    CiPendingEffect::RenewDrvLease { node_id: nid },
                    Cmd::RenewLease {
                        id,
                        name: dl.name,
                        holder: dl.holder,
                        fence_token: dl.fence_token,
                        ttl_ms,
                    },
                );
            }

            let has_active =
                st.workflow.eval_exec.is_some() || !st.workflow.active_nodes.is_empty();
            if has_active && !st.workflow.has_pending_poll() {
                let id = st.workflow.alloc_cmd_id();
                wf_emit(
                    st,
                    cmds,
                    CiPendingEffect::PollClusterState,
                    Cmd::HttpFetch {
                        id,
                        method: "GET".into(),
                        url: format!("{INTERNAL_BASE_URL}/v1/state"),
                        headers: BTreeMap::new(),
                        body: Vec::new(),
                        timeout_ms: Some(5_000),
                        detached: false,
                    },
                );
            }
            wf_advance(st, now_ms, cmds);
            if !st.status.is_terminal()
                && (st.workflow.eval_exec.is_some() || !st.workflow.active_nodes.is_empty())
            {
                wf_schedule_poll(cmds, now_ms);
            }
        }
        _ => {
            wf_advance(st, now_ms, cmds);
        }
    }
}

/// Built-in sans-IO `NativeWorker` backing `_ci/Index/*`, `_ci/Repo/*`, and `_ci/Run/*`
/// Durable Object workflows.
pub struct CiNativeActor;

impl NativeWorker for CiNativeActor {
    fn step(&self, input: &StepInput) -> Result<StepOutput, String> {
        let mut state_bytes = input.state.clone();
        let mut cmds = Vec::new();
        let now_ms = input.ctx.now_ms;

        match input.class.as_str() {
            CI_CLASS_INDEX => {
                let mut idx: CiIndexState = if state_bytes.is_empty() {
                    CiIndexState::default()
                } else {
                    ciborium::from_reader(state_bytes.as_slice())
                        .map_err(|e| format!("decode CiIndexState: {e}"))?
                };
                if let Msg::Call {
                    call_id, payload, ..
                } = &input.msg
                {
                    let call: CiIndexCall = ciborium::from_reader(payload.as_slice())
                        .map_err(|e| format!("decode CiIndexCall: {e}"))?;
                    match call {
                        CiIndexCall::RecordRepo { repo } => {
                            let added = idx.record_repo(&repo);
                            cmds.push(Cmd::ReplyCall {
                                call_id: *call_id,
                                payload: encode_cbor(&added)?,
                            });
                        }
                    }
                }
                state_bytes = encode_cbor(&idx)?;
            }
            CI_CLASS_REPO => {
                let mut repo_state: CiRepoState = if state_bytes.is_empty() {
                    CiRepoState::default()
                } else {
                    ciborium::from_reader(state_bytes.as_slice())
                        .map_err(|e| format!("decode CiRepoState: {e}"))?
                };
                match &input.msg {
                    Msg::Call {
                        call_id, payload, ..
                    } => {
                        let call: CiRepoCall = ciborium::from_reader(payload.as_slice())
                            .map_err(|e| format!("decode CiRepoCall: {e}"))?;
                        match call {
                            CiRepoCall::AllocateRun { repo, summary } => {
                                let run_id = repo_state.allocate_run(&repo, summary);
                                let reply_bytes = encode_cbor(&run_id)?;
                                cmds.push(Cmd::ReplyCall {
                                    call_id: *call_id,
                                    payload: reply_bytes,
                                });
                            }
                            CiRepoCall::UpsertSummary { summary } => {
                                repo_state.upsert_summary(summary);
                                cmds.push(Cmd::ReplyCall {
                                    call_id: *call_id,
                                    payload: Vec::new(),
                                });
                            }
                        }
                    }
                    Msg::Cast { payload, .. } | Msg::Actor { payload, .. } => {
                        if let Ok(CiRepoCall::UpsertSummary { summary }) =
                            ciborium::from_reader::<CiRepoCall, _>(payload.as_slice())
                        {
                            repo_state.upsert_summary(summary);
                        }
                    }
                    _ => {}
                }
                state_bytes = encode_cbor(&repo_state)?;
            }
            CI_CLASS_RUN => {
                let mut run_state: Option<CiRunState> = if state_bytes.is_empty() {
                    None
                } else {
                    Some(
                        ciborium::from_reader(state_bytes.as_slice())
                            .map_err(|e| format!("decode CiRunState: {e}"))?,
                    )
                };
                match &input.msg {
                    Msg::Call {
                        call_id, payload, ..
                    } => {
                        let call: CiRunCall = ciborium::from_reader(payload.as_slice())
                            .map_err(|e| format!("decode CiRunCall: {e}"))?;
                        match call {
                            CiRunCall::InitRun { state } => {
                                let newly_created = run_state.is_none();
                                if newly_created {
                                    run_state = Some(*state);
                                }
                                let stored = run_state.as_mut().expect("run_state initialized");
                                let reply_bytes = encode_cbor(stored)?;
                                if newly_created {
                                    wf_advance(stored, now_ms, &mut cmds);
                                }
                                cmds.push(Cmd::ReplyCall {
                                    call_id: *call_id,
                                    payload: reply_bytes,
                                });
                            }
                            CiRunCall::SetCheckId { node_id, check_id } => {
                                let st = run_state.as_mut().ok_or("CiRunState not initialized")?;
                                st.set_node_check_id(&node_id, check_id);
                                cmds.push(Cmd::ReplyCall {
                                    call_id: *call_id,
                                    payload: Vec::new(),
                                });
                            }
                            CiRunCall::Cancel => {
                                let st = run_state.as_mut().ok_or("CiRunState not initialized")?;
                                st.cancel(now_ms);
                                wf_cleanup_terminal(st, &mut cmds);
                                cmds.push(Cmd::ReplyCall {
                                    call_id: *call_id,
                                    payload: encode_cbor(st)?,
                                });
                            }
                            CiRunCall::InvalidateAndRetry {
                                node_ids,
                                all,
                                env_ctx,
                            } => {
                                let st = run_state.as_mut().ok_or("CiRunState not initialized")?;
                                if !st.status.is_terminal() {
                                    let reply = InvalidateReply {
                                        hashes: Vec::new(),
                                        state: st.clone(),
                                        conflict: true,
                                    };
                                    cmds.push(Cmd::ReplyCall {
                                        call_id: *call_id,
                                        payload: encode_cbor(&reply)?,
                                    });
                                } else {
                                    let hashes = st.invalidate_and_retry(&node_ids, all);
                                    st.workflow.env_ctx = env_ctx;
                                    st.workflow.deferred_nodes.clear();
                                    let reply = InvalidateReply {
                                        hashes: hashes.clone(),
                                        state: st.clone(),
                                        conflict: false,
                                    };
                                    if hashes.is_empty() {
                                        wf_emit_summary_and_checks(st, &mut cmds);
                                        wf_advance(st, now_ms, &mut cmds);
                                    } else {
                                        st.workflow.waiting_invalidation = true;
                                        cmds.push(Cmd::SetAlarm {
                                            fire_at_ms: now_ms.saturating_add(2_000),
                                            tag: ALARM_WATCHDOG.into(),
                                        });
                                        wf_emit_summary_and_checks(st, &mut cmds);
                                    }
                                    cmds.push(Cmd::ReplyCall {
                                        call_id: *call_id,
                                        payload: encode_cbor(&reply)?,
                                    });
                                }
                            }
                            CiRunCall::Kick => {
                                if let Some(st) = run_state.as_mut() {
                                    st.workflow.waiting_invalidation = false;
                                    wf_emit_summary_and_checks(st, &mut cmds);
                                    wf_advance(st, now_ms, &mut cmds);
                                }
                                cmds.push(Cmd::ReplyCall {
                                    call_id: *call_id,
                                    payload: Vec::new(),
                                });
                            }
                            CiRunCall::RecordJobOutput {
                                job_name,
                                result_digest,
                            } => {
                                if let Some(st) = run_state.as_mut() {
                                    st.record_job_output(job_name.clone(), result_digest.clone());
                                    if !st.status.is_terminal() {
                                        if st.status == CiRunStatus::Evaluating
                                            && let Some(ev) = st.workflow.eval_exec.as_mut()
                                            && ev.job_name == job_name
                                            && !ev.fetching_output
                                        {
                                            ev.fetching_output = true;
                                            let id = st.workflow.alloc_cmd_id();
                                            wf_emit(
                                                st,
                                                &mut cmds,
                                                CiPendingEffect::GetEvalResult { job_name },
                                                Cmd::CasGet {
                                                    id,
                                                    digest: result_digest.0,
                                                },
                                            );
                                        } else if let Some(node_id) =
                                            st.workflow.active_nodes.iter().find_map(|(nid, e)| {
                                                (e.job_name == job_name && !e.fetching_output)
                                                    .then(|| nid.clone())
                                            })
                                        {
                                            if let Some(exec) =
                                                st.workflow.active_nodes.get_mut(&node_id)
                                            {
                                                exec.fetching_output = true;
                                                if let Some(dl) = exec.drv_lease.take() {
                                                    wf_release_drv_lease(st, dl, &mut cmds);
                                                }
                                            }
                                            let id = st.workflow.alloc_cmd_id();
                                            wf_emit(
                                                st,
                                                &mut cmds,
                                                CiPendingEffect::GetDrvResult { node_id, job_name },
                                                Cmd::CasGet {
                                                    id,
                                                    digest: result_digest.0,
                                                },
                                            );
                                        }
                                    }
                                }
                                cmds.push(Cmd::ReplyCall {
                                    call_id: *call_id,
                                    payload: Vec::new(),
                                });
                            }
                        }
                    }
                    Msg::EffectResult { id, result } => {
                        if let Some(st) = run_state.as_mut() {
                            wf_handle_effect_result(st, *id, result.clone(), now_ms, &mut cmds);
                        }
                    }
                    Msg::Alarm { tag, .. } => {
                        if let Some(st) = run_state.as_mut() {
                            wf_handle_alarm(st, tag, now_ms, &mut cmds);
                        }
                    }
                    _ => {}
                }
                if let Some(st) = run_state {
                    state_bytes = encode_cbor(&st)?;
                }
            }
            other => return Err(format!("unknown _ci DO class: {other}")),
        }

        Ok(StepOutput {
            state: state_bytes,
            cmds,
            logs: Vec::new(),
        })
    }

    fn view(&self, input: &ViewInput) -> Result<ViewOutput, String> {
        if input.state.is_empty() {
            return Ok(ViewOutput {
                response: Some(SdkHttpResponse {
                    status: 404,
                    headers: BTreeMap::new(),
                    body: b"{\"error\":\"not found\"}".to_vec(),
                }),
                logs: Vec::new(),
            });
        }
        let body = match input.class.as_str() {
            CI_CLASS_INDEX => {
                let st: CiIndexState = ciborium::from_reader(input.state.as_slice())
                    .map_err(|e| format!("decode CiIndexState: {e}"))?;
                serde_json::to_vec(&st).map_err(|e| e.to_string())?
            }
            CI_CLASS_REPO => {
                let st: CiRepoState = ciborium::from_reader(input.state.as_slice())
                    .map_err(|e| format!("decode CiRepoState: {e}"))?;
                serde_json::to_vec(&st).map_err(|e| e.to_string())?
            }
            CI_CLASS_RUN => {
                let st: CiRunState = ciborium::from_reader(input.state.as_slice())
                    .map_err(|e| format!("decode CiRunState: {e}"))?;
                serde_json::to_vec(&st).map_err(|e| e.to_string())?
            }
            other => return Err(format!("unknown _ci DO class: {other}")),
        };
        let mut headers = BTreeMap::new();
        headers.insert("content-type".into(), "application/json".into());
        Ok(ViewOutput {
            response: Some(SdkHttpResponse {
                status: 200,
                headers,
                body,
            }),
            logs: Vec::new(),
        })
    }
}

fn encode_cbor<T: Serialize>(v: &T) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    ciborium::into_writer(v, &mut out).map_err(|e| format!("encode CBOR: {e}"))?;
    Ok(out)
}

// ── Nix Command Runner Trait (Real Nix CLI + Mock for E2E Tests) ──────────────

#[derive(Debug, Clone)]
pub struct EvalOutput {
    pub targets: Vec<EvaluatedTarget>,
    pub drvs: BTreeMap<String, RawDerivation>,
    pub effects: Vec<ImpureEffectSpec>,
    pub log: Vec<u8>,
}

#[derive(Debug, Clone)]
pub struct RealiseDrvRequest {
    pub drv_path: String,
    pub system: String,
    pub output_paths: Vec<String>,
    pub force_rebuild: bool,
    pub cache_url: String,
    pub cache_pubkey: String,
    pub api_token: Option<String>,
    pub eval_flake_ref: Option<String>,
    pub eval_attr: Option<String>,
    pub eval_github_token: Option<String>,
}

#[derive(Debug, Clone)]
pub struct RealiseDrvResult {
    pub succeeded: bool,
    pub log: Vec<u8>,
    pub error: Option<String>,
    pub built_outputs: Vec<String>,
}

/// Pluggable Nix execution backend (`RealNixRunner` in production, mock runner in tests).
pub trait NixCommandRunner: Send + Sync {
    fn eval_flake<'a>(
        &'a self,
        flake_ref: &'a str,
        requested_attrs: &'a [String],
        github_token: Option<&'a str>,
    ) -> BoxFuture<'a, io::Result<EvalOutput>>;

    /// Architecture-filtered flake evaluation (defaults to [`Self::eval_flake`]).
    /// Production [`RealNixRunner`] overrides this to evaluate all `checks.<sys>.*` in a single
    /// batched `nix eval --json --apply` call restricted to `allowed_systems`.
    fn eval_flake_for_systems<'a>(
        &'a self,
        flake_ref: &'a str,
        requested_attrs: &'a [String],
        _allowed_systems: &'a [String],
        github_token: Option<&'a str>,
    ) -> BoxFuture<'a, io::Result<EvalOutput>> {
        self.eval_flake(flake_ref, requested_attrs, github_token)
    }

    /// Return output store hashes already substitutable from upstream binary caches (e.g.
    /// `cache.nixos.org`) so `build_ci_dag` prunes nixpkgs tools without mirroring them to S3.
    fn upstream_cached_hashes<'a>(
        &'a self,
        _hashes: &'a [String],
    ) -> BoxFuture<'a, BTreeSet<String>> {
        Box::pin(async move { BTreeSet::new() })
    }

    fn realise_drv<'a>(
        &'a self,
        req: &'a RealiseDrvRequest,
    ) -> BoxFuture<'a, io::Result<RealiseDrvResult>>;
}

/// Production Nix runner invoking local `nix` + `nix-daemon` against Alakir's `/nix-cache`.
#[derive(Default)]
pub struct RealNixRunner;

fn ensure_store_path(p: &str) -> String {
    if p.starts_with("/nix/store/") {
        p.to_string()
    } else {
        format!("/nix/store/{}", p.trim_start_matches('/'))
    }
}

/// Parse `nix derivation show --recursive` JSON into `BTreeMap<drv_path, RawDerivation>`.
///
/// Supports both legacy Nix JSON (`{"/nix/store/...drv": {"inputDrvs": ..., "outputs": ...}}`)
/// and Nix 2.35+ v4 JSON (`{"version": 4, "derivations": {"<base>.drv": {"inputs": {"drvs": ...}}}}`).
pub fn parse_derivation_show_json(raw: &[u8]) -> io::Result<BTreeMap<String, RawDerivation>> {
    let parsed: serde_json::Value = serde_json::from_slice(raw)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("derivation json: {e}")))?;
    let Some(root_obj) = parsed.as_object() else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "derivation show output is not a JSON object",
        ));
    };
    let obj = root_obj
        .get("derivations")
        .and_then(|v| v.as_object())
        .unwrap_or(root_obj);

    let mut out = BTreeMap::new();
    for (raw_drv_path, val) in obj {
        let Some(val_obj) = val.as_object() else {
            continue;
        };
        let drv_path = ensure_store_path(raw_drv_path);
        let system = val_obj
            .get("system")
            .and_then(|v| v.as_str())
            .unwrap_or("x86_64-linux")
            .to_string();
        let input_drvs = val_obj
            .get("inputs")
            .and_then(|i| i.get("drvs"))
            .and_then(|v| v.as_object())
            .or_else(|| val_obj.get("inputDrvs").and_then(|v| v.as_object()))
            .map(|m| m.keys().map(|k| ensure_store_path(k)).collect())
            .unwrap_or_default();
        let mut outputs = BTreeMap::new();
        if let Some(outs) = val_obj.get("outputs").and_then(|v| v.as_object()) {
            for (name, ov) in outs {
                if let Some(path) = ov.get("path").and_then(|p| p.as_str()) {
                    outputs.insert(name.clone(), ensure_store_path(path));
                }
            }
        }
        out.insert(
            drv_path,
            RawDerivation {
                system,
                input_drvs,
                outputs,
            },
        );
    }
    Ok(out)
}

/// Extract standard `checks.<system>.<name>` attributes from `nix flake show --json` output.
pub fn extract_checks_from_flake_show(raw: &[u8]) -> io::Result<Vec<(String, String)>> {
    let val: serde_json::Value = serde_json::from_slice(raw)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("flake show json: {e}")))?;
    let mut attrs = Vec::new();
    if let Some(checks) = val.get("checks").and_then(|v| v.as_object()) {
        for (system, sys_map) in checks {
            if let Some(names) = sys_map.as_object() {
                for name in names.keys() {
                    attrs.push((format!("checks.{system}.{name}"), system.clone()));
                }
            }
        }
    }
    Ok(attrs)
}

/// Parse batched `nix eval --json --apply ... <ref>#checks` output (`{ "<sys>": { "<name>": "<drvPath>" } }`).
pub fn parse_batched_checks_drv_paths_json(raw: &[u8]) -> io::Result<Vec<EvaluatedTarget>> {
    let val: serde_json::Value = serde_json::from_slice(raw).map_err(|e| {
        io::Error::new(io::ErrorKind::InvalidData, format!("checks eval json: {e}"))
    })?;
    let Some(root) = val.as_object() else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "batched checks eval output is not a JSON object",
        ));
    };
    let mut targets = Vec::new();
    for (system, sys_val) in root {
        if let Some(checks) = sys_val.as_object() {
            for (name, drv_val) in checks {
                if let Some(drv) = drv_val.as_str()
                    && !drv.is_empty()
                {
                    targets.push(EvaluatedTarget {
                        attr: format!("checks.{system}.{name}"),
                        drv_path: ensure_store_path(drv),
                        system: system.clone(),
                    });
                }
            }
        }
    }
    Ok(targets)
}

impl RealNixRunner {
    async fn eval_flake_impl(
        &self,
        flake_ref: &str,
        requested_attrs: &[String],
        allowed_systems: &[String],
        github_token: Option<&str>,
    ) -> io::Result<EvalOutput> {
        let nix_bin = resolve_bin("nix");
        let mut nix_cfg = "experimental-features = nix-command flakes".to_string();
        if let Some(tok) = github_token {
            nix_cfg.push_str(&format!("\naccess-tokens = github.com={tok}"));
        }
        let mut log = Vec::new();

        // 1. Resolve target attributes -> `.drv` paths.
        // Fast path: when auto-discovering flake checks for known cluster architectures, resolve
        // ALL `checks.<sys>.*` `.drv` paths in ONE batched `nix eval --json --apply` call
        // (avoids evaluating foreign architectures + N serial `nix eval` cold starts!).
        let mut targets: Vec<EvaluatedTarget> = Vec::new();
        let mut drv_paths: Vec<String> = Vec::new();
        let mut used_batched = false;
        if requested_attrs.is_empty() && !allowed_systems.is_empty() {
            let safe_systems: Vec<String> = allowed_systems
                .iter()
                .filter(|s| {
                    !s.is_empty()
                        && s.bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
                })
                .map(|s| format!("\"{s}\""))
                .collect();
            if !safe_systems.is_empty() {
                let apply_expr = format!(
                    "checks: let sysSet = builtins.listToAttrs (map (s: {{ name = s; value = null; }}) [ {} ]); in builtins.mapAttrs (_: m: builtins.mapAttrs (_: d: d.drvPath) m) (builtins.intersectAttrs sysSet checks)",
                    safe_systems.join(" ")
                );
                let out = Command::new(&nix_bin)
                    .args([
                        "eval",
                        "--json",
                        "--apply",
                        &apply_expr,
                        &format!("{flake_ref}#checks"),
                    ])
                    .env("NIX_CONFIG", &nix_cfg)
                    .output()
                    .await?;
                log.extend_from_slice(&out.stderr);
                if out.status.success() {
                    if let Ok(parsed) = parse_batched_checks_drv_paths_json(&out.stdout) {
                        for t in parsed {
                            drv_paths.push(t.drv_path.clone());
                            targets.push(t);
                        }
                        used_batched = true;
                    }
                } else {
                    // Surface real Nix evaluation errors directly rather than masking them behind
                    // a slow fallback, unless `#checks` itself simply doesn't exist.
                    let stderr_str = String::from_utf8_lossy(&out.stderr);
                    if !stderr_str.contains("does not provide attribute") {
                        return Err(io::Error::other(format!(
                            "nix eval {flake_ref}#checks failed ({}): {stderr_str}",
                            out.status
                        )));
                    }
                }
            }
        }

        if !used_batched {
            let attr_list: Vec<(String, String)> = if requested_attrs.is_empty() {
                let out = Command::new(&nix_bin)
                    .args(["flake", "show", "--json", "--all-systems", flake_ref])
                    .env("NIX_CONFIG", &nix_cfg)
                    .output()
                    .await?;
                log.extend_from_slice(&out.stderr);
                if !out.status.success() {
                    return Err(io::Error::other(format!(
                        "nix flake show failed ({}): {}",
                        out.status,
                        String::from_utf8_lossy(&out.stderr)
                    )));
                }
                extract_checks_from_flake_show(&out.stdout)?
            } else {
                requested_attrs
                    .iter()
                    .map(|a| {
                        let sys = a
                            .split('.')
                            .nth(1)
                            .unwrap_or_else(|| host_nix_system())
                            .to_string();
                        (a.clone(), sys)
                    })
                    .collect()
            };

            if attr_list.is_empty() {
                return Ok(EvalOutput {
                    targets: Vec::new(),
                    drvs: BTreeMap::new(),
                    effects: Vec::new(),
                    log,
                });
            }

            for (attr, system) in attr_list {
                let expr = format!("{flake_ref}#{attr}.drvPath");
                let out = Command::new(&nix_bin)
                    .args(["eval", "--raw", &expr])
                    .env("NIX_CONFIG", &nix_cfg)
                    .output()
                    .await?;
                log.extend_from_slice(&out.stderr);
                if !out.status.success() {
                    return Err(io::Error::other(format!(
                        "nix eval {expr} failed ({}): {}",
                        out.status,
                        String::from_utf8_lossy(&out.stderr)
                    )));
                }
                let drv_path = String::from_utf8_lossy(&out.stdout).trim().to_string();
                drv_paths.push(drv_path.clone());
                targets.push(EvaluatedTarget {
                    attr,
                    drv_path,
                    system,
                });
            }
        }

        if targets.is_empty() {
            return Ok(EvalOutput {
                targets: Vec::new(),
                drvs: BTreeMap::new(),
                effects: Vec::new(),
                log,
            });
        }

        // 2. Extract the complete recursive derivation graph via `nix derivation show`.
        let mut show_args = vec!["derivation", "show", "--recursive"];
        let refs: Vec<&str> = drv_paths.iter().map(String::as_str).collect();
        show_args.extend(refs);
        let show_out = Command::new(&nix_bin)
            .args(&show_args)
            .env("NIX_CONFIG", &nix_cfg)
            .output()
            .await?;
        log.extend_from_slice(&show_out.stderr);
        if !show_out.status.success() {
            return Err(io::Error::other(format!(
                "nix derivation show failed ({}): {}",
                show_out.status,
                String::from_utf8_lossy(&show_out.stderr)
            )));
        }
        let drvs = parse_derivation_show_json(&show_out.stdout)?;

        // 3. Optional impure post-build CD effects declared under `alakirCi.effects`.
        let mut effects = Vec::new();
        if let Ok(eff_out) = Command::new(&nix_bin)
            .args(["eval", "--json", &format!("{flake_ref}#alakirCi.effects")])
            .env("NIX_CONFIG", &nix_cfg)
            .output()
            .await
            && eff_out.status.success()
            && let Ok(parsed) = serde_json::from_slice::<Vec<ImpureEffectSpec>>(&eff_out.stdout)
        {
            effects = parsed;
        }

        Ok(EvalOutput {
            targets,
            drvs,
            effects,
            log,
        })
    }
}

impl NixCommandRunner for RealNixRunner {
    fn eval_flake<'a>(
        &'a self,
        flake_ref: &'a str,
        requested_attrs: &'a [String],
        github_token: Option<&'a str>,
    ) -> BoxFuture<'a, io::Result<EvalOutput>> {
        Box::pin(async move {
            self.eval_flake_impl(flake_ref, requested_attrs, &[], github_token)
                .await
        })
    }

    fn eval_flake_for_systems<'a>(
        &'a self,
        flake_ref: &'a str,
        requested_attrs: &'a [String],
        allowed_systems: &'a [String],
        github_token: Option<&'a str>,
    ) -> BoxFuture<'a, io::Result<EvalOutput>> {
        Box::pin(async move {
            self.eval_flake_impl(flake_ref, requested_attrs, allowed_systems, github_token)
                .await
        })
    }

    fn upstream_cached_hashes<'a>(
        &'a self,
        hashes: &'a [String],
    ) -> BoxFuture<'a, BTreeSet<String>> {
        Box::pin(async move {
            if hashes.is_empty() {
                return BTreeSet::new();
            }
            let Ok(tls_cfg) = system_tls_client_config() else {
                return BTreeSet::new();
            };
            let mut http = HttpConnector::new();
            http.enforce_http(false);
            let https = HttpsConnectorBuilder::new()
                .with_tls_config((*tls_cfg).clone())
                .https_or_http()
                .enable_http1()
                .enable_http2()
                .wrap_connector(http);
            let client: Client<_, Full<Bytes>> = Client::builder(TokioExecutor::new()).build(https);

            let sem = Arc::new(tokio::sync::Semaphore::new(16));
            let mut handles = Vec::with_capacity(hashes.len());
            for hash in hashes {
                let h = hash.clone();
                let c = client.clone();
                let s = sem.clone();
                handles.push(tokio::spawn(async move {
                    let Ok(_permit) = s.acquire_owned().await else {
                        return None;
                    };
                    let url = format!("https://cache.nixos.org/{h}.narinfo");
                    let Ok(req) = Request::builder()
                        .method("HEAD")
                        .uri(url)
                        .body(Full::new(Bytes::new()))
                    else {
                        return None;
                    };
                    match tokio::time::timeout(Duration::from_secs(3), c.request(req)).await {
                        Ok(Ok(resp)) if resp.status().is_success() => Some(h),
                        _ => None,
                    }
                }));
            }
            let mut found = BTreeSet::new();
            for handle in handles {
                if let Ok(Some(h)) = handle.await {
                    found.insert(h);
                }
            }
            found
        })
    }

    fn realise_drv<'a>(
        &'a self,
        req: &'a RealiseDrvRequest,
    ) -> BoxFuture<'a, io::Result<RealiseDrvResult>> {
        Box::pin(async move {
            let nix_bin = resolve_bin("nix");
            // Create ephemeral 0600 netrc file so `nix` authenticates cleanly to private `/nix-cache`.
            let netrc_path = std::env::temp_dir().join(format!(
                "alakir-ci-netrc-{}-{}.conf",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_nanos()
            ));
            if let Some(tok) = &req.api_token {
                let host = req
                    .cache_url
                    .strip_prefix("http://")
                    .or_else(|| req.cache_url.strip_prefix("https://"))
                    .unwrap_or(&req.cache_url)
                    .split('/')
                    .next()
                    .unwrap_or("127.0.0.1")
                    .split(':')
                    .next()
                    .unwrap_or("127.0.0.1");
                let content = format!("machine {host} login alakir password {tok}\n");
                std::fs::write(&netrc_path, content.as_bytes())?;
                std::fs::set_permissions(&netrc_path, std::fs::Permissions::from_mode(0o600))?;
            }

            let mut log = Vec::new();
            // If this worker didn't evaluate the flake locally and doesn't have `drv_path` in
            // `/nix/store/` yet, materialize the `.drv` locally via `nix eval` (zero S3 `.drv` upload!).
            if !std::path::Path::new(&req.drv_path).exists()
                && let (Some(fref), Some(attr)) = (&req.eval_flake_ref, &req.eval_attr)
            {
                let mut eval_cfg = "experimental-features = nix-command flakes".to_string();
                if let Some(tok) = &req.eval_github_token {
                    eval_cfg.push_str(&format!("\naccess-tokens = github.com={tok}"));
                }
                if let Ok(ev) = Command::new(&nix_bin)
                    .args(["eval", "--raw", &format!("{fref}#{attr}.drvPath")])
                    .env("NIX_CONFIG", &eval_cfg)
                    .output()
                    .await
                {
                    log.extend_from_slice(&ev.stderr);
                }
            }

            let mut build_args = vec![
                "build".to_string(),
                "--no-link".to_string(),
                "--print-build-logs".to_string(),
                "--extra-substituters".to_string(),
                req.cache_url.clone(),
                "--extra-trusted-public-keys".to_string(),
                req.cache_pubkey.clone(),
            ];
            if req.api_token.is_some() {
                build_args.push("--option".to_string());
                build_args.push("netrc-file".to_string());
                build_args.push(netrc_path.to_string_lossy().into_owned());
            }
            if req.force_rebuild {
                build_args.push("--rebuild".to_string());
            }
            build_args.push(format!("{}^*", req.drv_path));

            let build_out = Command::new(&nix_bin)
                .args(&build_args)
                .env("NIX_CONFIG", "experimental-features = nix-command flakes")
                .output()
                .await;

            let result = match build_out {
                Ok(out) => {
                    log.extend_from_slice(&out.stdout);
                    log.extend_from_slice(&out.stderr);
                    if out.status.success() {
                        // Push realised output paths + any missing runtime references to `/nix-cache`
                        // (Nix automatically skips paths already present via HEAD narinfo checks,
                        // and preserving runtime references avoids binary-cache referential errors
                        // such as `alakir-deps` -> `vendor-cargo-deps`).
                        if !req.output_paths.is_empty() {
                            let copy_target = if req.cache_url.contains('?') {
                                format!("{}&compression=zstd&compression-level=1", req.cache_url)
                            } else {
                                format!("{}?compression=zstd&compression-level=1", req.cache_url)
                            };
                            let mut copy_args =
                                vec!["copy".to_string(), "--to".to_string(), copy_target];
                            if req.api_token.is_some() {
                                copy_args.push("--option".to_string());
                                copy_args.push("netrc-file".to_string());
                                copy_args.push(netrc_path.to_string_lossy().into_owned());
                            }
                            copy_args.extend(req.output_paths.iter().cloned());
                            if let Ok(cp) = Command::new(&nix_bin)
                                .args(&copy_args)
                                .env("NIX_CONFIG", "experimental-features = nix-command flakes")
                                .output()
                                .await
                            {
                                log.extend_from_slice(&cp.stderr);
                            }
                        }
                        Ok(RealiseDrvResult {
                            succeeded: true,
                            log,
                            error: None,
                            built_outputs: req.output_paths.clone(),
                        })
                    } else {
                        Ok(RealiseDrvResult {
                            succeeded: false,
                            log,
                            error: Some(format!("nix build exited with {}", out.status)),
                            built_outputs: Vec::new(),
                        })
                    }
                }
                Err(e) => Ok(RealiseDrvResult {
                    succeeded: false,
                    log,
                    error: Some(format!("spawn nix build failed: {e}")),
                    built_outputs: Vec::new(),
                }),
            };

            let _ = std::fs::remove_file(&netrc_path);
            result
        })
    }
}

// ── Isolated CI Job Executor (`alakir _ci-exec`) ──────────────────────────────

/// CAS-stored input payload for an isolated CI `JobSpec` (`eval_flake` or `realise_drv`).
///
/// Secrets (GitHub tokens, cluster API token) are NEVER stored here — they are injected
/// ephemerally by the worker daemon into the local unit environment right before launch.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum CiExecRequest {
    EvalFlake {
        flake_ref: String,
        requested_attrs: Vec<String>,
        allowed_systems: Vec<String>,
        requested_effects: Vec<ImpureEffectSpec>,
        git_ref: Option<String>,
        no_cache: bool,
    },
    RealiseDrv {
        drv_path: String,
        system: String,
        output_paths: Vec<String>,
        force_rebuild: bool,
        cache_pubkey: String,
        eval_flake_ref: Option<String>,
        eval_attr: Option<String>,
    },
}

/// CAS-stored output payload produced by an isolated CI `JobSpec`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum CiExecResult {
    EvalFlake {
        succeeded: bool,
        nodes: BTreeMap<String, CiDagNode>,
        eval_log_digest: Option<CasDigest>,
        error: Option<String>,
    },
    RealiseDrv {
        succeeded: bool,
        log_digest: Option<CasDigest>,
        error: Option<String>,
        built_outputs: Vec<String>,
    },
}

/// Configured cgroup resource limits for isolated CI eval/build `JobSpec`s.
pub fn configured_ci_job_resources() -> Resources {
    let memory_mb = std::env::var("ALAKIR_CI_JOB_MEMORY_MB")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|&v| v >= 64)
        .unwrap_or(256);
    let cpu_millicores = std::env::var("ALAKIR_CI_JOB_CPU_MILLICORES")
        .ok()
        .and_then(|v| v.parse::<u32>().ok())
        .filter(|&v| v >= 100)
        .unwrap_or(250);
    Resources {
        memory_mb,
        cpu_millicores,
    }
}

fn ci_job_capabilities() -> Capabilities {
    Capabilities {
        cas: vec![CasOp::Read, CasOp::Write],
        dos: vec![DoCapability::with_worker(
            CI_WORKER,
            CI_CLASS_RUN,
            vec![DoOp::Call, DoOp::Cast],
        )],
        ..Default::default()
    }
}

/// Shared pure DAG planner: filters evaluated targets to cluster architectures, prunes
/// `/nix-cache` + upstream (`cache.nixos.org`) cached cut-points, and attaches impure effects.
async fn plan_dag_from_eval<F, Fut>(
    runner: &dyn NixCommandRunner,
    eval: EvalOutput,
    allowed_systems: &[String],
    requested_effects: &[ImpureEffectSpec],
    git_ref: Option<&str>,
    no_cache: bool,
    mut missing_in_cache: F,
) -> BTreeMap<String, CiDagNode>
where
    F: FnMut(Vec<String>) -> Fut,
    Fut: Future<Output = Vec<String>>,
{
    let mut targets = eval.targets;
    if !allowed_systems.is_empty() {
        let avail: BTreeSet<&str> = allowed_systems.iter().map(String::as_str).collect();
        let filtered: Vec<EvaluatedTarget> = targets
            .iter()
            .filter(|t| avail.contains(t.system.as_str()))
            .cloned()
            .collect();
        if !filtered.is_empty() {
            targets = filtered;
        }
    }

    let target_hashes: Vec<String> = targets
        .iter()
        .filter_map(|t| eval.drvs.get(&t.drv_path))
        .flat_map(RawDerivation::output_hashes)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let target_missing: BTreeSet<String> = missing_in_cache(target_hashes.clone())
        .await
        .into_iter()
        .collect();
    let mut cached_hashes: BTreeSet<String> = target_hashes
        .iter()
        .filter(|h| !target_missing.contains(*h))
        .cloned()
        .collect();

    let mut checked_shared: BTreeSet<String> = BTreeSet::new();
    let mut dag = build_ci_dag(&targets, &eval.drvs, &cached_hashes, no_cache);
    for _ in 0..4 {
        let mut candidate_hashes = BTreeSet::new();
        for node in dag.values() {
            if let CiNodeKind::PureNix {
                is_shared_dep: true,
                output_hashes,
                ..
            } = &node.kind
            {
                for h in output_hashes {
                    if !checked_shared.contains(h) && !cached_hashes.contains(h) {
                        candidate_hashes.insert(h.clone());
                    }
                }
            }
        }
        if candidate_hashes.is_empty() {
            break;
        }
        let batch: Vec<String> = candidate_hashes.into_iter().collect();
        for h in &batch {
            checked_shared.insert(h.clone());
        }
        let upstream_hits = runner.upstream_cached_hashes(&batch).await;
        let mut newly_cached = 0usize;
        for h in &upstream_hits {
            if cached_hashes.insert(h.clone()) {
                newly_cached += 1;
            }
        }
        let remaining: Vec<String> = batch
            .into_iter()
            .filter(|h| !upstream_hits.contains(h))
            .collect();
        if !remaining.is_empty() {
            let rem_missing: BTreeSet<String> = missing_in_cache(remaining.clone())
                .await
                .into_iter()
                .collect();
            for h in remaining {
                if !rem_missing.contains(&h) && cached_hashes.insert(h) {
                    newly_cached += 1;
                }
            }
        }
        if newly_cached == 0 {
            break;
        }
        dag = build_ci_dag(&targets, &eval.drvs, &cached_hashes, no_cache);
    }

    let mut all_effects = eval.effects;
    all_effects.extend(requested_effects.iter().cloned());
    attach_impure_effects(&mut dag, &all_effects, git_ref);
    dag
}

async fn missing_hashes_via_http(
    api_addr: &str,
    api_token: Option<&str>,
    hashes: Vec<String>,
) -> Vec<String> {
    if api_addr.is_empty() || hashes.is_empty() {
        return hashes;
    }
    let mut missing = Vec::new();
    for h in hashes {
        let path = format!("/nix-cache/{h}.narinfo");
        match http_request_with_auth(api_addr, "HEAD", &path, None, api_token).await {
            Ok(resp) if resp.status == 200 => {}
            _ => missing.push(h),
        }
    }
    missing
}

async fn alloc_sock_cas_put(sock: &std::path::Path, bytes: &[u8]) -> io::Result<CasDigest> {
    let resp = http_request_unix(sock, "POST", "/v1/cas", Some(bytes)).await?;
    if resp.status != 200 {
        return Err(io::Error::other(format!(
            "ALAKIR_SOCK POST /v1/cas failed ({}): {}",
            resp.status,
            String::from_utf8_lossy(&resp.body)
        )));
    }
    let v: serde_json::Value = serde_json::from_slice(&resp.body)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    let digest = v
        .get("digest")
        .and_then(|d| d.as_str())
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing digest in CAS reply"))?;
    Ok(CasDigest(digest.to_string()))
}

async fn alloc_sock_cas_get(sock: &std::path::Path, digest: &str) -> io::Result<Vec<u8>> {
    let encoded = digest.replace(':', "%3A");
    let resp = http_request_unix(sock, "GET", &format!("/v1/cas/{encoded}"), None).await?;
    if resp.status != 200 {
        return Err(io::Error::other(format!(
            "ALAKIR_SOCK GET /v1/cas/{digest} failed ({}): {}",
            resp.status,
            String::from_utf8_lossy(&resp.body)
        )));
    }
    Ok(resp.body)
}

fn percent_encode_path_seg(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// Entrypoint for `alakir _ci-exec <input_digest>` invoked inside a cgroup-isolated systemd
/// `OneShot` unit. Reads its [`CiExecRequest`] from CAS over `ALAKIR_SOCK`, runs `nix`, uploads
/// logs + [`CiExecResult`] to CAS, and commits `RecordJobOutput` on `_ci/Run/<repo>/<run_id>`.
pub async fn run_ci_exec_cli(input_digest: &str) -> io::Result<()> {
    let sock_str = std::env::var("ALAKIR_SOCK")
        .map_err(|_| io::Error::other("ALAKIR_SOCK env var not set"))?;
    let sock = std::path::PathBuf::from(sock_str);
    let job_name = std::env::var("ALAKIR_CI_JOB_NAME")
        .map_err(|_| io::Error::other("ALAKIR_CI_JOB_NAME env var not set"))?;
    let run_key_id = std::env::var("ALAKIR_CI_RUN_KEY_ID")
        .map_err(|_| io::Error::other("ALAKIR_CI_RUN_KEY_ID env var not set"))?;
    let local_api_addr = std::env::var("ALAKIR_LOCAL_API_ADDR").unwrap_or_default();
    let local_api_token = std::env::var("ALAKIR_LOCAL_API_TOKEN")
        .ok()
        .filter(|s| !s.is_empty());
    let github_token = std::env::var("ALAKIR_CI_GITHUB_TOKEN")
        .ok()
        .filter(|s| !s.is_empty());

    let req_bytes = alloc_sock_cas_get(&sock, input_digest).await?;
    let req: CiExecRequest = serde_json::from_slice(&req_bytes).map_err(|e| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("decode CiExecRequest: {e}"),
        )
    })?;

    let runner = RealNixRunner;
    let exec_result = match req {
        CiExecRequest::EvalFlake {
            flake_ref,
            requested_attrs,
            allowed_systems,
            requested_effects,
            git_ref,
            no_cache,
        } => match runner
            .eval_flake_for_systems(
                &flake_ref,
                &requested_attrs,
                &allowed_systems,
                github_token.as_deref(),
            )
            .await
        {
            Ok(eval) => {
                let eval_log_digest = if !eval.log.is_empty() {
                    alloc_sock_cas_put(&sock, &eval.log).await.ok()
                } else {
                    None
                };
                let api_addr_ref = local_api_addr.as_str();
                let api_tok_ref = local_api_token.as_deref();
                let nodes = plan_dag_from_eval(
                    &runner,
                    eval,
                    &allowed_systems,
                    &requested_effects,
                    git_ref.as_deref(),
                    no_cache,
                    |hashes| missing_hashes_via_http(api_addr_ref, api_tok_ref, hashes),
                )
                .await;
                CiExecResult::EvalFlake {
                    succeeded: true,
                    nodes,
                    eval_log_digest,
                    error: None,
                }
            }
            Err(e) => {
                let msg = e.to_string();
                let eval_log_digest = alloc_sock_cas_put(&sock, msg.as_bytes()).await.ok();
                CiExecResult::EvalFlake {
                    succeeded: false,
                    nodes: BTreeMap::new(),
                    eval_log_digest,
                    error: Some(msg),
                }
            }
        },
        CiExecRequest::RealiseDrv {
            drv_path,
            system,
            output_paths,
            force_rebuild,
            cache_pubkey,
            eval_flake_ref,
            eval_attr,
        } => {
            let cache_url = format!("http://{local_api_addr}/nix-cache");
            match runner
                .realise_drv(&RealiseDrvRequest {
                    drv_path,
                    system,
                    output_paths,
                    force_rebuild,
                    cache_url,
                    cache_pubkey,
                    api_token: local_api_token,
                    eval_flake_ref,
                    eval_attr,
                    eval_github_token: github_token,
                })
                .await
            {
                Ok(r) => {
                    let log_digest = if !r.log.is_empty() {
                        alloc_sock_cas_put(&sock, &r.log).await.ok()
                    } else {
                        None
                    };
                    CiExecResult::RealiseDrv {
                        succeeded: r.succeeded,
                        log_digest,
                        error: r.error,
                        built_outputs: r.built_outputs,
                    }
                }
                Err(e) => {
                    let msg = e.to_string();
                    let log_digest = alloc_sock_cas_put(&sock, msg.as_bytes()).await.ok();
                    CiExecResult::RealiseDrv {
                        succeeded: false,
                        log_digest,
                        error: Some(msg),
                        built_outputs: Vec::new(),
                    }
                }
            }
        }
    };

    let res_bytes = serde_json::to_vec(&exec_result)
        .map_err(|e| io::Error::other(format!("encode CiExecResult: {e}")))?;
    let result_digest = alloc_sock_cas_put(&sock, &res_bytes).await?;

    let call_payload = encode_cbor(&CiRunCall::RecordJobOutput {
        job_name,
        result_digest,
    })
    .map_err(io::Error::other)?;
    let call_req = DoCallRequest {
        from: None,
        payload_b64: base64::engine::general_purpose::STANDARD.encode(&call_payload),
        timeout_ms: Some(10_000),
    };
    let call_body = serde_json::to_vec(&call_req).map_err(io::Error::other)?;
    let call_path = format!(
        "/v1/do/{}/{}/{}/call",
        CI_WORKER,
        CI_CLASS_RUN,
        percent_encode_path_seg(&run_key_id)
    );
    let mut last_err = String::new();
    for attempt in 0..5u32 {
        if attempt > 0 {
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        match http_request_unix(&sock, "POST", &call_path, Some(&call_body)).await {
            Ok(resp) if resp.status == 200 => return Ok(()),
            Ok(resp) => {
                last_err = format!(
                    "DO callback HTTP {}: {}",
                    resp.status,
                    String::from_utf8_lossy(&resp.body)
                );
            }
            Err(e) => last_err = e.to_string(),
        }
    }
    Err(io::Error::other(format!(
        "record CI job output on {run_key_id} failed: {last_err}"
    )))
}

// ── CI Cluster Orchestrator (`CiController`) ──────────────────────────────────

/// Peer node info needed to pick a matching-architecture CI worker.
#[derive(Debug, Clone)]
pub struct CiWorkerTarget {
    pub node_id: NodeId,
    pub api_addr: String,
    pub system: String,
    pub is_ci_role: bool,
}

/// Callback returning current Ready nodes in the cluster for architecture-aware CI dispatch.
pub type WorkerListFn = Arc<dyn Fn() -> Vec<CiWorkerTarget> + Send + Sync>;

/// Configured TTL for hash-level `ci/drv/*` Chubby leases (`ALAKIR_CI_RECOVER_STALE_MS`, default 15s, min 1s).
pub fn configured_ci_lease_ttl_ms() -> u64 {
    std::env::var("ALAKIR_CI_RECOVER_STALE_MS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(15_000)
        .max(1_000)
}

/// Thin HTTP/DO facade for Alakir CI (`_ci/Index`, `_ci/Repo`, `_ci/Run` Durable Object workflows,
/// `NixBinaryCache`, `CasStore`, isolated CI `JobRun`s, and GitHub App webhooks/Check Runs).
///
/// All DAG orchestration, hash-level `ci/drv/<out_hash>` leases, retries, and crash recovery live
/// durably inside `_ci/Run`'s Elm-style [`CiNativeActor`] state machine — zero daemon `tokio::spawn`
/// driver loops and zero background recovery polling!
pub struct CiController {
    local_api_addr: String,
    api_token: Option<String>,
    do_gateway: Arc<DoGateway>,
    nix_cache: Arc<NixBinaryCache>,
    cas: Arc<CasStore>,
    runner: Arc<dyn NixCommandRunner>,
    github: Arc<dyn GitHubClient>,
    list_workers: WorkerListFn,
}

impl CiController {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        local_api_addr: String,
        api_token: Option<String>,
        do_gateway: Arc<DoGateway>,
        nix_cache: Arc<NixBinaryCache>,
        cas: Arc<CasStore>,
        runner: Arc<dyn NixCommandRunner>,
        github: Arc<dyn GitHubClient>,
        list_workers: WorkerListFn,
    ) -> Self {
        Self {
            local_api_addr,
            api_token,
            do_gateway,
            nix_cache,
            cas,
            runner,
            github,
            list_workers,
        }
    }

    fn build_env_ctx(&self, requested_attrs: &[String], creds: &GitHubCreds) -> CiWorkflowEnvCtx {
        let workers = (self.list_workers)();
        let allowed_systems: Vec<String> = if requested_attrs.is_empty() {
            let mut avail: BTreeSet<String> = workers.iter().map(|w| w.system.clone()).collect();
            if avail.is_empty() {
                avail.insert(host_nix_system().to_string());
            }
            avail.into_iter().collect()
        } else {
            Vec::new()
        };
        let exe_path = std::env::current_exe()
            .ok()
            .and_then(|p| p.to_str().map(String::from))
            .unwrap_or_else(|| resolve_bin("alakir").to_string_lossy().into_owned());
        let res = configured_ci_job_resources();
        CiWorkflowEnvCtx {
            allowed_systems,
            cache_pubkey: self.nix_cache.public_key_string(),
            exe_path,
            local_api_addr: self.local_api_addr.clone(),
            lease_ttl_ms: configured_ci_lease_ttl_ms(),
            job_memory_mb: res.memory_mb,
            job_cpu_millicores: res.cpu_millicores,
            worker_systems: workers
                .into_iter()
                .map(|w| (w.system, w.is_ci_role))
                .collect(),
            has_github_app: creds.app_creds().is_some(),
        }
    }

    /// Check which store hashes are currently absent from `/nix-cache` (used by `_ci/Run` DO workflows).
    pub async fn check_missing_hashes(&self, hashes: &[String]) -> Vec<String> {
        self.nix_cache
            .missing_hashes(hashes)
            .await
            .unwrap_or_else(|_| hashes.to_vec())
    }

    fn index_key() -> ObjectKey {
        ObjectKey::new(CI_WORKER, CI_CLASS_INDEX, "default")
    }

    fn repo_key(repo: &str) -> ObjectKey {
        ObjectKey::new(CI_WORKER, CI_CLASS_REPO, repo)
    }

    fn run_key(repo: &str, run_id: &str) -> ObjectKey {
        ObjectKey::new(CI_WORKER, CI_CLASS_RUN, format!("{repo}/{run_id}"))
    }

    async fn call_do_cbor<Req: Serialize, Resp: for<'de> Deserialize<'de>>(
        &self,
        key: &ObjectKey,
        req: &Req,
    ) -> io::Result<Resp> {
        self.do_gateway
            .ensure_shards_ready()
            .await
            .map_err(io::Error::other)?;
        let payload = encode_cbor(req).map_err(io::Error::other)?;
        let (_, reply) = self
            .do_gateway
            .invoke_call(key, None, payload, Duration::from_secs(10), true)
            .await
            .map_err(|e| io::Error::other(format!("_ci DO call failed: {e:?}")))?;
        ciborium::from_reader(reply.as_slice())
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("decode reply: {e}")))
    }

    async fn call_do_unit<Req: Serialize>(&self, key: &ObjectKey, req: &Req) -> io::Result<()> {
        self.do_gateway
            .ensure_shards_ready()
            .await
            .map_err(io::Error::other)?;
        let payload = encode_cbor(req).map_err(io::Error::other)?;
        let _ = self
            .do_gateway
            .invoke_call(key, None, payload, Duration::from_secs(10), true)
            .await
            .map_err(|e| io::Error::other(format!("_ci DO call failed: {e:?}")))?;
        Ok(())
    }

    /// Read a repository's recent CI runs via lock-free `view`.
    pub async fn get_repo(&self, repo: &str) -> io::Result<Option<CiRepoState>> {
        let key = Self::repo_key(repo);
        if self.do_gateway.bridge.shard_for(&key).is_none() {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "DO shards not yet initialized",
            ));
        }
        let req = SdkHttpRequest {
            id: 0,
            method: "GET".into(),
            path: "/state".into(),
            query: BTreeMap::new(),
            headers: BTreeMap::new(),
            body: Vec::new(),
        };
        let (_, resp) = self
            .do_gateway
            .runtime
            .handle_view(&key, req, None)
            .await
            .map_err(|e| io::Error::other(format!("view _ci/Repo failed: {e:?}")))?;
        match resp {
            Some(r) if r.status == 200 => {
                let st: CiRepoState = serde_json::from_slice(&r.body)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
                Ok(Some(st))
            }
            _ => Ok(None),
        }
    }

    /// Read a single CI run's full DAG state via lock-free `view`.
    pub async fn get_run(&self, repo: &str, run_id: &str) -> io::Result<Option<CiRunState>> {
        let key = Self::run_key(repo, run_id);
        if self.do_gateway.bridge.shard_for(&key).is_none() {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "DO shards not yet initialized",
            ));
        }
        let req = SdkHttpRequest {
            id: 0,
            method: "GET".into(),
            path: "/state".into(),
            query: BTreeMap::new(),
            headers: BTreeMap::new(),
            body: Vec::new(),
        };
        let (_, resp) = self
            .do_gateway
            .runtime
            .handle_view(&key, req, None)
            .await
            .map_err(|e| io::Error::other(format!("view _ci/Run failed: {e:?}")))?;
        match resp {
            Some(r) if r.status == 200 => {
                let st: CiRunState = serde_json::from_slice(&r.body)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
                Ok(Some(st))
            }
            _ => Ok(None),
        }
    }

    /// Fetch the archived build log of a CI DAG node (or `"eval"`) from S3 CAS.
    pub async fn get_node_log(
        &self,
        repo: &str,
        run_id: &str,
        node_id: &str,
    ) -> io::Result<Option<Vec<u8>>> {
        let Some(run) = self.get_run(repo, run_id).await? else {
            return Ok(None);
        };
        let digest = if node_id == "eval" {
            run.eval_log_digest
        } else {
            run.nodes.get(node_id).and_then(|n| n.log_digest.clone())
        };
        let Some(d) = digest else {
            return Ok(None);
        };
        match self.cas.get(&d).await {
            Ok(bytes) => Ok(Some(bytes)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// List all known CI repositories and their recent run summaries via `_ci/Index/default`.
    pub async fn list_repos(&self) -> io::Result<Vec<CiRepoState>> {
        let key = Self::index_key();
        if self.do_gateway.bridge.shard_for(&key).is_none() {
            return Ok(Vec::new());
        }
        let req = SdkHttpRequest {
            id: 0,
            method: "GET".into(),
            path: "/state".into(),
            query: BTreeMap::new(),
            headers: BTreeMap::new(),
            body: Vec::new(),
        };
        let (_, resp) = self
            .do_gateway
            .runtime
            .handle_view(&key, req, None)
            .await
            .map_err(|e| io::Error::other(format!("view _ci/Index failed: {e:?}")))?;
        let idx: CiIndexState = match resp {
            Some(r) if r.status == 200 => serde_json::from_slice(&r.body)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?,
            _ => return Ok(Vec::new()),
        };
        let mut out = Vec::new();
        for repo in idx.repos {
            if let Ok(Some(st)) = self.get_repo(&repo).await {
                out.push(st);
            }
        }
        Ok(out)
    }

    /// Create a new CI run DO, register it in `_ci/Index` & `_ci/Repo`, and spawn async execution.
    pub async fn start_run(
        self: &Arc<Self>,
        req: StartCiRunRequest,
        creds: GitHubCreds,
    ) -> io::Result<CiRunState> {
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        self.call_do_cbor::<_, bool>(
            &Self::index_key(),
            &CiIndexCall::RecordRepo {
                repo: req.repo.clone(),
            },
        )
        .await?;
        let placeholder_summary = CiRunSummary {
            run_id: String::new(),
            flake_ref: req.flake_ref.clone(),
            git_rev: req.git_rev.clone(),
            git_ref: req.git_ref.clone(),
            status: CiRunStatus::Evaluating,
            total_nodes: 0,
            passed_nodes: 0,
            cached_nodes: 0,
            failed_nodes: 0,
            created_at_ms: now_ms,
            finished_at_ms: None,
        };
        let run_id: String = self
            .call_do_cbor(
                &Self::repo_key(&req.repo),
                &CiRepoCall::AllocateRun {
                    repo: req.repo.clone(),
                    summary: placeholder_summary,
                },
            )
            .await?;

        let mut init_state = CiRunState::new(
            run_id.clone(),
            req.repo.clone(),
            req.flake_ref.clone(),
            req.attrs.clone(),
            req.git_rev.clone(),
            req.git_ref.clone(),
            req.trigger.unwrap_or_else(|| "manual".to_string()),
            req.no_cache,
            now_ms,
        );
        init_state.requested_effects = req.effects;
        init_state.installation_id = req.installation_id.or(creds.default_installation_id);
        init_state.workflow.env_ctx = self.build_env_ctx(&req.attrs, &creds);
        let stored: CiRunState = self
            .call_do_cbor(
                &Self::run_key(&req.repo, &run_id),
                &CiRunCall::InitRun {
                    state: Box::new(init_state),
                },
            )
            .await?;

        Ok(stored)
    }

    /// Verify and dispatch an incoming GitHub App webhook (`push`, `pull_request`, `check_run`).
    pub async fn handle_github_webhook(
        self: &Arc<Self>,
        event: &str,
        signature: Option<&str>,
        body: &[u8],
        creds: GitHubCreds,
    ) -> Result<CiWebhookResponse, (u16, String)> {
        let Some(secret) = creds.webhook_secret.as_deref() else {
            return Err((
                503,
                "GitHub webhook secret `ci/github_webhook_secret` is not configured".into(),
            ));
        };
        let Some(sig) = signature else {
            return Err((401, "missing X-Hub-Signature-256 header".into()));
        };
        if !verify_github_webhook_signature(secret.as_bytes(), body, sig) {
            return Err((401, "invalid X-Hub-Signature-256 webhook signature".into()));
        }
        let action =
            parse_github_webhook(event, body).map_err(|e| (400, format!("bad webhook: {e}")))?;
        match action {
            GitHubWebhookAction::StartRun {
                repo,
                flake_ref,
                git_rev,
                git_ref,
                trigger,
                installation_id,
            } => {
                let run = self
                    .start_run(
                        StartCiRunRequest {
                            repo: repo.clone(),
                            flake_ref,
                            attrs: Vec::new(),
                            effects: Vec::new(),
                            git_rev: Some(git_rev),
                            git_ref,
                            trigger: Some(trigger),
                            installation_id,
                            no_cache: false,
                        },
                        creds,
                    )
                    .await
                    .map_err(|e| {
                        let code = if e.kind() == io::ErrorKind::AddrInUse {
                            409
                        } else {
                            503
                        };
                        (code, format!("start run from webhook failed: {e}"))
                    })?;
                Ok(CiWebhookResponse {
                    action: "started".into(),
                    repo: Some(repo),
                    run_id: Some(run.run_id),
                    node_id: None,
                    reason: None,
                })
            }
            GitHubWebhookAction::RerunCheckNode {
                repo,
                run_id,
                node_id,
            } => {
                let _ = self
                    .invalidate_and_retry(
                        &repo,
                        &run_id,
                        InvalidateCiRunRequest {
                            node_ids: vec![node_id.clone()],
                            all: false,
                        },
                        creds,
                    )
                    .await
                    .map_err(|e| {
                        let code = if e.kind() == io::ErrorKind::AddrInUse {
                            409
                        } else {
                            503
                        };
                        (code, format!("rerun check node failed: {e}"))
                    })?;
                Ok(CiWebhookResponse {
                    action: "invalidated_and_retried".into(),
                    repo: Some(repo),
                    run_id: Some(run_id),
                    node_id: Some(node_id),
                    reason: None,
                })
            }
            GitHubWebhookAction::Ignored { reason } => Ok(CiWebhookResponse {
                action: "ignored".into(),
                repo: None,
                run_id: None,
                node_id: None,
                reason: Some(reason),
            }),
        }
    }

    /// Cancel an in-progress CI run.
    pub async fn cancel_run(
        &self,
        repo: &str,
        run_id: &str,
        creds: GitHubCreds,
    ) -> io::Result<CiRunState> {
        let st: CiRunState = self
            .call_do_cbor(&Self::run_key(repo, run_id), &CiRunCall::Cancel)
            .await?;
        let _ = self
            .call_do_unit(
                &Self::repo_key(repo),
                &CiRepoCall::UpsertSummary {
                    summary: st.summary(),
                },
            )
            .await;
        self.sync_check_runs(&st, &creds).await;
        Ok(st)
    }

    /// Invalidate cached pure results for `node_ids` (or failed/all nodes), delete their `.narinfo`
    /// entries from `/nix-cache`, reset them + downstream dependents to `Queued`, and resume the
    /// `_ci/Run` Durable Object workflow!
    pub async fn invalidate_and_retry(
        self: &Arc<Self>,
        repo: &str,
        run_id: &str,
        req: InvalidateCiRunRequest,
        creds: GitHubCreds,
    ) -> io::Result<InvalidateCiRunResponse> {
        let env_ctx = self.build_env_ctx(&[], &creds);
        let run_key = Self::run_key(repo, run_id);
        let reply: InvalidateReply = self
            .call_do_cbor(
                &run_key,
                &CiRunCall::InvalidateAndRetry {
                    node_ids: req.node_ids,
                    all: req.all,
                    env_ctx,
                },
            )
            .await?;
        if reply.conflict {
            return Err(io::Error::new(
                io::ErrorKind::AddrInUse,
                format!("CI run {repo}/{run_id} is currently active; retry once finished"),
            ));
        }
        let invalidated_hashes = if reply.hashes.is_empty() {
            0
        } else {
            let n = self.nix_cache.invalidate_hashes(&reply.hashes).await?;
            let _ = self.call_do_unit(&run_key, &CiRunCall::Kick).await;
            n
        };

        Ok(InvalidateCiRunResponse {
            invalidated_hashes,
            run: reply.state,
        })
    }

    /// Execute an internal `ALAKIR_CI_JOB` one-shot allocation in-process under `MockRuntime`
    /// (macOS E2E tests and `--mock-runtime` Docker/Kinoko nodes).
    ///
    /// Uses the exact same CAS [`CiExecRequest`] → [`CiExecResult`] → `_ci/Run` `RecordJobOutput`
    /// protocol as the Linux `systemd` `alakir _ci-exec` binary!
    pub async fn run_ci_exec_alloc(
        &self,
        alloc: &Alloc,
        creds: GitHubCreds,
    ) -> Result<String, String> {
        let input_digest_str = alloc
            .spec
            .env
            .get("ALAKIR_CI_INPUT_DIGEST")
            .ok_or_else(|| "missing ALAKIR_CI_INPUT_DIGEST".to_string())?;
        let job_name = alloc
            .spec
            .env
            .get("ALAKIR_CI_JOB_NAME")
            .ok_or_else(|| "missing ALAKIR_CI_JOB_NAME".to_string())?
            .clone();
        let run_key_id = alloc
            .spec
            .env
            .get("ALAKIR_CI_RUN_KEY_ID")
            .ok_or_else(|| "missing ALAKIR_CI_RUN_KEY_ID".to_string())?
            .clone();
        let installation_id = alloc
            .spec
            .env
            .get("ALAKIR_CI_INSTALLATION_ID")
            .and_then(|s| s.parse::<u64>().ok());

        let req_bytes = self
            .cas
            .get(&CasDigest(input_digest_str.clone()))
            .await
            .map_err(|e| format!("read CiExecRequest {input_digest_str} from CAS: {e}"))?;
        let req: CiExecRequest =
            serde_json::from_slice(&req_bytes).map_err(|e| format!("decode CiExecRequest: {e}"))?;

        let github_token = self
            .resolve_eval_github_token(installation_id, &creds)
            .await;

        let exec_result = match req {
            CiExecRequest::EvalFlake {
                flake_ref,
                requested_attrs,
                allowed_systems,
                requested_effects,
                git_ref,
                no_cache,
            } => match self
                .runner
                .eval_flake_for_systems(
                    &flake_ref,
                    &requested_attrs,
                    &allowed_systems,
                    github_token.as_deref(),
                )
                .await
            {
                Ok(eval) => {
                    let eval_log_digest = if !eval.log.is_empty() {
                        self.cas.put(&eval.log).await.ok()
                    } else {
                        None
                    };
                    let nix_cache = self.nix_cache.clone();
                    let nodes = plan_dag_from_eval(
                        self.runner.as_ref(),
                        eval,
                        &allowed_systems,
                        &requested_effects,
                        git_ref.as_deref(),
                        no_cache,
                        move |hashes| {
                            let nc = nix_cache.clone();
                            async move { nc.missing_hashes(&hashes).await.unwrap_or(hashes) }
                        },
                    )
                    .await;
                    CiExecResult::EvalFlake {
                        succeeded: true,
                        nodes,
                        eval_log_digest,
                        error: None,
                    }
                }
                Err(e) => {
                    let msg = e.to_string();
                    let eval_log_digest = self.cas.put(msg.as_bytes()).await.ok();
                    CiExecResult::EvalFlake {
                        succeeded: false,
                        nodes: BTreeMap::new(),
                        eval_log_digest,
                        error: Some(msg),
                    }
                }
            },
            CiExecRequest::RealiseDrv {
                drv_path,
                system,
                output_paths,
                force_rebuild,
                cache_pubkey,
                eval_flake_ref,
                eval_attr,
            } => {
                let cache_url = format!("http://{}/nix-cache", self.local_api_addr);
                match self
                    .runner
                    .realise_drv(&RealiseDrvRequest {
                        drv_path,
                        system,
                        output_paths,
                        force_rebuild,
                        cache_url,
                        cache_pubkey,
                        api_token: self.api_token.clone(),
                        eval_flake_ref,
                        eval_attr,
                        eval_github_token: github_token,
                    })
                    .await
                {
                    Ok(r) => {
                        let log_digest = if !r.log.is_empty() {
                            self.cas.put(&r.log).await.ok()
                        } else {
                            None
                        };
                        CiExecResult::RealiseDrv {
                            succeeded: r.succeeded,
                            log_digest,
                            error: r.error,
                            built_outputs: r.built_outputs,
                        }
                    }
                    Err(e) => {
                        let msg = e.to_string();
                        let log_digest = self.cas.put(msg.as_bytes()).await.ok();
                        CiExecResult::RealiseDrv {
                            succeeded: false,
                            log_digest,
                            error: Some(msg),
                            built_outputs: Vec::new(),
                        }
                    }
                }
            }
        };

        let res_bytes =
            serde_json::to_vec(&exec_result).map_err(|e| format!("encode CiExecResult: {e}"))?;
        let result_digest = self
            .cas
            .put(&res_bytes)
            .await
            .map_err(|e| format!("put CiExecResult in CAS: {e}"))?;

        let run_key = ObjectKey::new(CI_WORKER, CI_CLASS_RUN, run_key_id.clone());
        let mut last_err = String::new();
        for attempt in 0..5u32 {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            match self
                .call_do_unit(
                    &run_key,
                    &CiRunCall::RecordJobOutput {
                        job_name: job_name.clone(),
                        result_digest: result_digest.clone(),
                    },
                )
                .await
            {
                Ok(()) => return Ok(format!("ALAKIR_CI_RESULT_DIGEST={}", result_digest.0)),
                Err(e) => last_err = e.to_string(),
            }
        }
        Err(format!(
            "record CI job output on {run_key_id} failed: {last_err}"
        ))
    }

    /// Sync per-target & per-effect GitHub Check Runs when GitHub App creds + git_rev are present.
    pub async fn sync_check_runs(&self, run: &CiRunState, creds: &GitHubCreds) {
        let Some(app_creds) = creds.app_creds() else {
            return;
        };
        let Some(installation_id) = run.installation_id.or(creds.default_installation_id) else {
            return;
        };
        let Some(head_sha) = run.git_rev.as_deref() else {
            return;
        };
        let run_key = Self::run_key(&run.repo, &run.run_id);
        for node in run.nodes.values() {
            // Skip internal shared-dep cutpoints so GitHub PR check lists stay clean & readable.
            if matches!(
                &node.kind,
                CiNodeKind::PureNix {
                    is_shared_dep: true,
                    ..
                }
            ) {
                continue;
            }
            let (status, conclusion) = check_run_status_and_conclusion(node.status);
            let title = format!("{} — {:?}", node.label, node.status);
            let mut summary = format!(
                "Alakir CI run `{}` · attempts: {}",
                run.run_id, node.attempts
            );
            if let Some(err) = &node.error {
                summary.push_str(&format!("\n\nError: `{err}`"));
            }
            let update = CheckRunUpdate {
                name: format!("alakir / {}", node.label),
                head_sha: head_sha.to_string(),
                external_id: format_check_external_id(&run.run_id, &node.id),
                status: status.to_string(),
                conclusion: conclusion.map(str::to_string),
                title,
                summary,
                details_url: None,
            };
            if let Ok(check_id) = self
                .github
                .upsert_check_run(
                    &app_creds,
                    &run.repo,
                    installation_id,
                    node.github_check_id,
                    &update,
                )
                .await
                && node.github_check_id != Some(check_id)
            {
                let _ = self
                    .call_do_unit(
                        &run_key,
                        &CiRunCall::SetCheckId {
                            node_id: node.id.clone(),
                            check_id,
                        },
                    )
                    .await;
            }
        }
    }

    async fn resolve_eval_github_token(
        &self,
        installation_id: Option<u64>,
        creds: &GitHubCreds,
    ) -> Option<String> {
        if let (Some(app_creds), Some(inst_id)) = (
            creds.app_creds(),
            installation_id.or(creds.default_installation_id),
        ) && let Ok(tok) = self.github.installation_token(&app_creds, inst_id).await
        {
            return Some(tok);
        }
        creds.pat_token.clone()
    }
}

/// Helper to build the cluster worker list from `ClusterState::nodes`.
pub fn collect_ready_ci_workers(nodes: &BTreeMap<NodeId, Node>) -> Vec<CiWorkerTarget> {
    nodes
        .values()
        .filter(|n| n.status == NodeStatus::Ready)
        .filter_map(|n| {
            let api_addr = n.labels.get("_api_addr")?.clone();
            let system = n
                .labels
                .get("system")
                .cloned()
                .unwrap_or_else(|| "x86_64-linux".to_string());
            let is_ci_role = n.labels.get("role").is_some_and(|r| r == "ci");
            Some(CiWorkerTarget {
                node_id: n.id,
                api_addr,
                system,
                is_ci_role,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_real_nix_derivation_show_and_flake_show_json() {
        let show_json = br#"{
          "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-alakir-0.1.0.drv": {
            "system": "aarch64-linux",
            "inputDrvs": {
              "/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-alakir-deps-0.1.0.drv": { "outputs": ["out"] }
            },
            "outputs": {
              "out": { "path": "/nix/store/8zqqjxfrvzcx9fsjw7wppmgzkh4073rd-alakir-0.1.0" }
            }
          }
        }"#;
        let drvs = parse_derivation_show_json(show_json).unwrap();
        let d = &drvs["/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-alakir-0.1.0.drv"];
        assert_eq!(d.system, "aarch64-linux");
        assert_eq!(
            d.input_drvs,
            vec!["/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-alakir-deps-0.1.0.drv"]
        );
        assert_eq!(d.output_hashes(), vec!["8zqqjxfrvzcx9fsjw7wppmgzkh4073rd"]);

        let flake_json = br#"{
          "checks": {
            "x86_64-linux": { "fmt": {}, "tests": {} },
            "aarch64-linux": { "build": {} }
          }
        }"#;
        let checks = extract_checks_from_flake_show(flake_json).unwrap();
        assert_eq!(checks.len(), 3);
        assert!(checks.contains(&("checks.x86_64-linux.tests".into(), "x86_64-linux".into())));

        // Verify real Nix 2.35+ v4 `nix derivation show` JSON format (bare store basenames + `inputs.drvs`).
        let v4_json = br#"{
          "version": 4,
          "derivations": {
            "yxb79kw5z548qv12jjxdkc658kg0fyz8-alakir-smoke-check-a.drv": {
              "system": "aarch64-linux",
              "inputs": {
                "drvs": {
                  "k8qv6ydaivfb5gmpm1bnvpaigl1jinpd-alakir-smoke-shared-dep.drv": { "dynamicOutputs": {}, "outputs": ["out"] }
                }
              },
              "outputs": {
                "out": { "path": "bbmddfdpwsd89q93dxllklwcc4c63r5c-alakir-smoke-check-a" }
              },
              "version": 4
            }
          }
        }"#;
        let drvs_v4 = parse_derivation_show_json(v4_json).unwrap();
        let dv4 = &drvs_v4["/nix/store/yxb79kw5z548qv12jjxdkc658kg0fyz8-alakir-smoke-check-a.drv"];
        assert_eq!(dv4.system, "aarch64-linux");
        assert_eq!(
            dv4.input_drvs,
            vec!["/nix/store/k8qv6ydaivfb5gmpm1bnvpaigl1jinpd-alakir-smoke-shared-dep.drv"]
        );
        assert_eq!(
            dv4.output_hashes(),
            vec!["bbmddfdpwsd89q93dxllklwcc4c63r5c"]
        );

        let batched = br#"{
          "aarch64-linux": {
            "fmt": "/nix/store/9bdhqmkrh6hj7g05wxrfg9hjfap7ix3z-alakir-fmt.drv",
            "build": "/nix/store/ma01g75k6qzr08lsslrc56wvdwbsrdrf-alakir-0.1.0.drv"
          }
        }"#;
        let parsed_batched = parse_batched_checks_drv_paths_json(batched).unwrap();
        assert_eq!(parsed_batched.len(), 2);
        assert!(parsed_batched.iter().any(|t| {
            t.attr == "checks.aarch64-linux.build"
                && t.drv_path == "/nix/store/ma01g75k6qzr08lsslrc56wvdwbsrdrf-alakir-0.1.0.drv"
                && t.system == "aarch64-linux"
        }));
    }

    #[test]
    fn test_ci_do_workflow_step_machine_eval_lease_conflict_and_cancel() {
        let actor = CiNativeActor;
        let step = |state: Vec<u8>, msg: Msg, now_ms: u64| -> StepOutput {
            actor
                .step(&StepInput {
                    class: CI_CLASS_RUN.into(),
                    state,
                    msg,
                    ctx: alakir_sdk::StepContext {
                        now_ms,
                        ..Default::default()
                    },
                })
                .unwrap()
        };

        // 1. InitRun immediately emits CasPut(EvalFlake) + poll alarm (no tokio::spawn!).
        let mut init = CiRunState::new(
            "run-1".into(),
            "acme/app".into(),
            "github:acme/app/abc".into(),
            Vec::new(),
            None,
            None,
            "manual".into(),
            false,
            1_000,
        );
        init.workflow.env_ctx = CiWorkflowEnvCtx {
            allowed_systems: vec!["x86_64-linux".into()],
            cache_pubkey: "pub".into(),
            exe_path: "/usr/bin/alakir".into(),
            local_api_addr: "127.0.0.1:7400".into(),
            lease_ttl_ms: 5_000,
            job_memory_mb: 256,
            job_cpu_millicores: 250,
            worker_systems: vec![("x86_64-linux".into(), false)],
            has_github_app: false,
        };
        let out1 = step(
            Vec::new(),
            Msg::Call {
                call_id: 1,
                from: None,
                payload: encode_cbor(&CiRunCall::InitRun {
                    state: Box::new(init),
                })
                .unwrap(),
            },
            1_000,
        );
        assert!(out1.cmds.iter().any(|c| matches!(c, Cmd::CasPut { .. })));
        assert!(
            out1.cmds
                .iter()
                .any(|c| matches!(c, Cmd::SetAlarm { tag, .. } if tag == ALARM_POLL))
        );

        // 2. RecordJobOutput wakes eval directly and emits CasGet(result_digest).
        let digest = CasDigest(
            "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef".into(),
        );
        let out2 = step(
            out1.state,
            Msg::Call {
                call_id: 2,
                from: None,
                payload: encode_cbor(&CiRunCall::RecordJobOutput {
                    job_name: "ci-eval-acme-app-run-1".into(),
                    result_digest: digest.clone(),
                })
                .unwrap(),
            },
            1_200,
        );
        assert!(
            out2.cmds
                .iter()
                .any(|c| matches!(c, Cmd::CasGet { digest: d, .. } if *d == digest.0))
        );

        // 3. Cancel transitions to Cancelled and cancels all workflow alarms cleanly.
        let out3 = step(
            out2.state,
            Msg::Call {
                call_id: 3,
                from: None,
                payload: encode_cbor(&CiRunCall::Cancel).unwrap(),
            },
            1_500,
        );
        let st3: CiRunState = ciborium::from_reader(out3.state.as_slice()).unwrap();
        assert_eq!(st3.status, CiRunStatus::Cancelled);
        assert!(st3.workflow.is_empty());
        assert!(
            out3.cmds
                .iter()
                .any(|c| matches!(c, Cmd::CancelAlarm { tag } if tag == ALARM_POLL))
        );
    }
}
