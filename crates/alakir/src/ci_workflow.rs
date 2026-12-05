//! Pure sans-IO Elm-style Durable Object workflow state machine for Alakir CI
//! (`_ci/Index/*`, `_ci/Repo/*`, `_ci/Run/*`).
//!
//! Zero async runtime, zero network/disk I/O — every transition is a deterministic
//! `(StepInput) -> StepOutput` function backed by comprehensive property-based tests.

use std::collections::BTreeMap;

use alakir_core::capabilities::{Capabilities, CasOp, DoCapability, DoOp};
use alakir_core::ci::{
    CI_CLASS_INDEX, CI_CLASS_REPO, CI_CLASS_RUN, CI_WORKER, CiActiveExec, CiDagNode,
    CiDrvLeaseState, CiIndexState, CiNodeKind, CiPendingEffect, CiRepoState, CiRunState,
    CiRunStatus, CiRunSummary, CiWorkflowEnvCtx, ImpureEffectSpec, build_effect_env,
    ci_drv_lease_name, resolve_effect_store_path,
};
use alakir_core::types::{
    AllocKind, CasDigest, JobSpec, JobStatus, NodeId, Resources, SecretName, StorePath,
};
use alakir_sdk::{
    Cmd, EffectOutput, HttpResponse as SdkHttpResponse, Msg, ObjectKey as SdkObjectKey, StepInput,
    StepOutput, ViewInput, ViewOutput,
};
use serde::{Deserialize, Serialize};

use crate::api::{JobStatusBatchRequest, JobStatusBatchResponse, JobStatusEntry, StateResponse};
use crate::do_runtime::NativeWorker;

/// CAS-stored input payload for an isolated CI `JobSpec` (`eval_flake` or `realise_drv`).
///
/// Secrets (GitHub tokens, cluster API token) are NEVER stored here — they are injected
/// ephemerally by the worker daemon into a 0400 tmpfs `EnvironmentFile` right before launch.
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

pub fn ci_job_capabilities() -> Capabilities {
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

// ── NativeWorker DO Protocol (`_ci/Index`, `_ci/Repo`, `_ci/Run`) ─────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) enum CiIndexCall {
    RecordRepo { repo: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) enum CiRepoCall {
    AllocateRun { repo: String, summary: CiRunSummary },
    UpsertSummary { summary: CiRunSummary },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) enum CiRunCall {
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
        #[serde(default)]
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
pub(crate) struct InvalidateReply {
    pub hashes: Vec<String>,
    pub state: CiRunState,
    #[serde(default)]
    pub conflict: bool,
}

const ALARM_POLL: &str = "poll";
const ALARM_RETRY_DEFERRED: &str = "retry-deferred";
const ALARM_WATCHDOG: &str = "watchdog";
const INTERNAL_BASE_URL: &str = "http://alakir.internal";

/// Poll cadence for checking active `JobRun` liveness and renewing `ci/drv/*` leases.
/// Normal `_ci-exec` completions wake immediately via `RecordJobOutput` (~5ms); polling only
/// observes crashed/OOM'd jobs, impure effect completion, and drives lease renewal.
const POLL_INTERVAL_MS: u64 = 1_500;

/// Watchdog timeout while waiting for `/nix-cache` S3 `.narinfo` invalidation before `Kick`.
const INVALIDATION_WATCHDOG_MS: u64 = 15_000;

/// Consecutive polls seeing `JobStatus::Succeeded` without `RecordJobOutput` before treating as failed.
const MISSING_OUTPUT_GRACE_POLLS: u32 = 2;

/// Maximum consecutive CAS Put errors for a single eval or build request before failing cleanly.
const MAX_CAS_PUT_ATTEMPTS: u32 = 5;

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

fn wf_emit_cancel_job(jid: u64, cmds: &mut Vec<Cmd>) {
    cmds.push(Cmd::HttpFetch {
        id: 0,
        method: "POST".into(),
        url: format!("{INTERNAL_BASE_URL}/v1/jobs/{jid}/cancel"),
        headers: BTreeMap::new(),
        body: Vec::new(),
        timeout_ms: Some(5_000),
        detached: true,
    });
}

fn wf_cleanup_terminal(st: &mut CiRunState, cancel_running_jobs: bool, cmds: &mut Vec<Cmd>) {
    if cancel_running_jobs {
        if let Some(ev) = &st.workflow.eval_exec
            && let Some(jid) = ev.job_run_id
        {
            wf_emit_cancel_job(jid, cmds);
        }
        for exec in st.workflow.active_nodes.values() {
            if let Some(jid) = exec.job_run_id {
                wf_emit_cancel_job(jid, cmds);
            }
        }
    }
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
    st.workflow.eval_cas_put_failures = 0;
    st.workflow.node_cas_put_failures.clear();
    st.job_outputs.clear();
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
        internal_ci: true,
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
        return Err("not an ImpureEffect node".into());
    };
    let resolved_store_path = resolve_effect_store_path(st, raw_store_path).ok_or_else(|| {
        format!("cannot resolve effect store_path `{raw_store_path}` from evaluated pure targets")
    })?;
    let env = build_effect_env(st, node);
    let mapped_secret_env: BTreeMap<String, SecretName> = secret_env
        .iter()
        .map(|(k, v)| (k.clone(), SecretName(v.clone())))
        .collect();
    let mut eff_placement = placement.clone();
    if !system.is_empty() {
        eff_placement
            .entry("system".into())
            .or_insert_with(|| system.clone());
    }
    let job_name = format!(
        "ci-{}-{}-{}-a{}",
        st.repo.replace(['/', '.'], "-"),
        st.run_id,
        name,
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
        internal_ci: false,
    };
    Ok((spec, log_header))
}

fn wf_schedule_poll(cmds: &mut Vec<Cmd>, now_ms: u64) {
    cmds.push(Cmd::SetAlarm {
        fire_at_ms: now_ms.saturating_add(POLL_INTERVAL_MS),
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
        missing_output_polls: 0,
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
            missing_output_polls: 0,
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
        wf_cleanup_terminal(st, false, cmds);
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
                                missing_output_polls: 0,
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
                            wf_cleanup_terminal(st, false, cmds);
                            return;
                        }
                    }
                }
            }
        }
    }
}

fn wf_handle_pure_job_failure(
    st: &mut CiRunState,
    node_id: &str,
    mut exec: CiActiveExec,
    reason: String,
    now_ms: u64,
    cmds: &mut Vec<Cmd>,
) {
    if let Some(dl) = exec.drv_lease.take() {
        wf_release_drv_lease(st, dl, cmds);
    }
    st.workflow.active_nodes.remove(node_id);
    let attempts = st.nodes.get(node_id).map(|n| n.attempts).unwrap_or(99);
    if attempts < 2 {
        let _ = st.release_node(node_id);
    } else {
        let _ = st.complete_node(node_id, false, None, Some(reason), now_ms);
        wf_emit_summary_and_checks(st, cmds);
    }
    wf_advance(st, now_ms, cmds);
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
        wf_cleanup_terminal(st, false, cmds);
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
                    st.workflow.eval_cas_put_failures = 0;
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
                    st.workflow.eval_cas_put_failures =
                        st.workflow.eval_cas_put_failures.saturating_add(1);
                    if st.workflow.eval_cas_put_failures >= MAX_CAS_PUT_ATTEMPTS {
                        st.apply_eval_failed(
                            "CI eval CAS request upload failed after max retries".into(),
                            None,
                            now_ms,
                        );
                        wf_cleanup_terminal(st, false, cmds);
                    } else {
                        wf_schedule_poll(cmds, now_ms);
                    }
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
                            wf_cleanup_terminal(st, false, cmds);
                        }
                        _ => {
                            st.workflow.eval_exec = None;
                            st.apply_eval_failed(
                                "invalid EvalFlake CAS payload".into(),
                                None,
                                now_ms,
                            );
                            wf_cleanup_terminal(st, false, cmds);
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
                        missing_output_polls: 0,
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
                st.workflow.node_cas_put_failures.remove(&node_id);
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
                let fails = st
                    .workflow
                    .node_cas_put_failures
                    .entry(node_id.clone())
                    .or_insert(0);
                *fails = fails.saturating_add(1);
                if *fails >= MAX_CAS_PUT_ATTEMPTS {
                    let _ = st.complete_node(
                        &node_id,
                        false,
                        None,
                        Some("CI build CAS request upload failed after max retries".into()),
                        now_ms,
                    );
                    wf_emit_summary_and_checks(st, cmds);
                    wf_advance(st, now_ms, cmds);
                } else {
                    let _ = st.release_node(&node_id);
                    wf_schedule_poll(cmds, now_ms);
                }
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
            // Fast path: lightweight `POST /v1/jobs/status` batch response (~350 bytes, zero CAS spill!).
            // Fallback: legacy `GET /v1/state` (used only when adopting an unknown `job_run_id`
            // after a crash or processing an in-flight poll created by an `N-1` leader).
            if let Ok(batch) = serde_json::from_slice::<JobStatusBatchResponse>(&body)
                && (batch.next_job_id > 0 || !batch.jobs.is_empty())
            {
                wf_reconcile_from_job_batch(st, &batch, None, now_ms, cmds);
            } else if let Ok(snap) = serde_json::from_slice::<StateResponse>(&body) {
                let batch = batch_from_state_response(&snap);
                wf_reconcile_from_job_batch(st, &batch, Some(&snap), now_ms, cmds);
            }
        }
    }
}

fn batch_from_state_response(snap: &StateResponse) -> JobStatusBatchResponse {
    let mut jobs = BTreeMap::new();
    for (jid, job) in &snap.state.jobs {
        let node_id = if let JobStatus::Running { alloc_id } = job.status {
            snap.state.allocs.get(&alloc_id).map(|a| a.node_id)
        } else {
            None
        }
        .or_else(|| {
            snap.state
                .allocs
                .values()
                .filter(
                    |a| matches!(a.kind, AllocKind::OneShot { job_run_id } if job_run_id == *jid),
                )
                .max_by_key(|a| a.id)
                .map(|a| a.node_id)
        });
        jobs.insert(
            jid.0,
            JobStatusEntry {
                id: jid.0,
                status: job.status.clone(),
                node_id,
                attempts: job.attempts,
                finished_at_ms: job.finished_at_ms,
            },
        );
    }
    JobStatusBatchResponse {
        next_job_id: snap.state.next_job_id,
        jobs,
    }
}

fn wf_reconcile_from_job_batch(
    st: &mut CiRunState,
    batch: &JobStatusBatchResponse,
    full_snap: Option<&StateResponse>,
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
            && let Some(snap) = full_snap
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
        if let Some(jid) = ev.job_run_id {
            if let Some(job) = batch.jobs.get(&jid) {
                match &job.status {
                    JobStatus::Failed(reason) => {
                        st.workflow.eval_exec = None;
                        st.apply_eval_failed(format!("CI eval job failed: {reason}"), None, now_ms);
                        wf_cleanup_terminal(st, false, cmds);
                        return;
                    }
                    JobStatus::Succeeded => {
                        // Job exited 0 without delivering `RecordJobOutput` yet — allow brief grace,
                        // then fail cleanly instead of hanging forever.
                        ev.missing_output_polls = ev.missing_output_polls.saturating_add(1);
                        if ev.missing_output_polls >= MISSING_OUTPUT_GRACE_POLLS {
                            st.workflow.eval_exec = None;
                            st.apply_eval_failed(
                                format!(
                                    "CI eval job `{}` exited 0 without recording CAS output",
                                    ev.job_name
                                ),
                                None,
                                now_ms,
                            );
                            wf_cleanup_terminal(st, false, cmds);
                            return;
                        }
                        st.workflow.eval_exec = Some(ev);
                    }
                    JobStatus::Pending | JobStatus::Running { .. } => {}
                }
            } else if batch.next_job_id > jid {
                // Pruned from `ClusterState.jobs` (MAX_TERMINAL_JOBS) before poll observed it.
                st.workflow.eval_exec = None;
                st.apply_eval_failed(
                    format!(
                        "CI eval job #{} was pruned before recording CAS output",
                        jid
                    ),
                    None,
                    now_ms,
                );
                wf_cleanup_terminal(st, false, cmds);
                return;
            }
        } else if !st.workflow.has_pending_eval()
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
                wf_cleanup_terminal(st, false, cmds);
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
                && let Some(snap) = full_snap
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
            if let Some(jid) = exec.job_run_id {
                if let Some(job) = batch.jobs.get(&jid) {
                    if let Some(nid) = job.node_id {
                        st.set_node_worker(&node_id, nid);
                    }
                    match &job.status {
                        JobStatus::Failed(reason) => {
                            wf_handle_pure_job_failure(
                                st,
                                &node_id,
                                exec,
                                format!("CI build job failed: {reason}"),
                                now_ms,
                                cmds,
                            );
                            continue;
                        }
                        JobStatus::Succeeded => {
                            exec.missing_output_polls = exec.missing_output_polls.saturating_add(1);
                            if exec.missing_output_polls >= MISSING_OUTPUT_GRACE_POLLS {
                                let msg = format!(
                                    "CI build job `{}` exited 0 without recording CAS output",
                                    exec.job_name
                                );
                                wf_handle_pure_job_failure(st, &node_id, exec, msg, now_ms, cmds);
                                continue;
                            }
                            st.workflow.active_nodes.insert(node_id.clone(), exec);
                        }
                        JobStatus::Pending | JobStatus::Running { .. } => {}
                    }
                } else if batch.next_job_id > jid {
                    let msg = format!(
                        "CI build job #{jid} was pruned from cluster state before recording CAS output"
                    );
                    wf_handle_pure_job_failure(st, &node_id, exec, msg, now_ms, cmds);
                    continue;
                }
            } else if !st.workflow.has_pending_for_node(&node_id)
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
            if exec.job_run_id.is_none()
                && let Some(snap) = full_snap
            {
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
            if let Some(jid) = exec.job_run_id {
                if let Some(job) = batch.jobs.get(&jid) {
                    if let Some(nid) = job.node_id {
                        st.set_node_worker(&node_id, nid);
                    }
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
                } else if batch.next_job_id > jid {
                    // Pruned before poll observed completion — fail cleanly instead of hanging forever.
                    st.workflow.active_nodes.remove(&node_id);
                    let _ = st.complete_node(
                        &node_id,
                        false,
                        None,
                        Some(format!(
                            "effect job #{jid} was pruned from cluster state before completion could be observed"
                        )),
                        now_ms,
                    );
                    wf_emit_summary_and_checks(st, cmds);
                    wf_advance(st, now_ms, cmds);
                    continue;
                }
            } else if !st.workflow.has_pending_for_node(&node_id)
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
        wf_cleanup_terminal(st, false, cmds);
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
            let renew_interval = (ttl_ms / 3).max(500);
            let to_renew: Vec<(String, CiDrvLeaseState)> = st
                .workflow
                .active_nodes
                .iter()
                .filter_map(|(nid, exec)| {
                    let dl = exec.drv_lease.as_ref()?;
                    if !st.workflow.has_pending_renew(nid)
                        && now_ms.saturating_sub(dl.last_renew_ms) >= renew_interval
                    {
                        Some((nid.clone(), dl.clone()))
                    } else {
                        None
                    }
                })
                .collect();
            for (nid, dl) in to_renew {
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
                // Collect active job_run_ids. If every active job (whose submit has finished)
                // already has a `job_run_id`, poll the tiny `POST /v1/jobs/status` batch endpoint
                // (~350 bytes, zero S3 CAS spill!) instead of `GET /v1/state` (~100 KB).
                let mut known_ids: Vec<u64> = Vec::new();
                let mut needs_name_adoption = false;

                if let Some(ev) = &st.workflow.eval_exec
                    && !ev.fetching_output
                {
                    if let Some(jid) = ev.job_run_id {
                        known_ids.push(jid);
                    } else if !st.workflow.has_pending_eval() {
                        needs_name_adoption = true;
                    }
                }
                for (nid, exec) in &st.workflow.active_nodes {
                    if exec.job_name.is_empty() || exec.fetching_output {
                        continue;
                    }
                    if let Some(jid) = exec.job_run_id {
                        known_ids.push(jid);
                    } else if !st.workflow.has_pending_for_node(nid) {
                        needs_name_adoption = true;
                    }
                }

                if needs_name_adoption {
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
                } else if !known_ids.is_empty()
                    && let Ok(body) = serde_json::to_vec(&JobStatusBatchRequest { ids: known_ids })
                {
                    let id = st.workflow.alloc_cmd_id();
                    wf_emit(
                        st,
                        cmds,
                        CiPendingEffect::PollClusterState,
                        Cmd::HttpFetch {
                            id,
                            method: "POST".into(),
                            url: format!("{INTERNAL_BASE_URL}/v1/jobs/status"),
                            headers: BTreeMap::from([(
                                "content-type".into(),
                                "application/json".into(),
                            )]),
                            body,
                            timeout_ms: Some(5_000),
                            detached: false,
                        },
                    );
                }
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
                                wf_cleanup_terminal(st, true, &mut cmds);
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
                                    if !env_ctx.exe_path.is_empty()
                                        || !env_ctx.allowed_systems.is_empty()
                                    {
                                        st.workflow.env_ctx = env_ctx;
                                    }
                                    st.workflow.deferred_nodes.clear();
                                    st.workflow.eval_cas_put_failures = 0;
                                    st.workflow.node_cas_put_failures.clear();
                                    st.job_outputs.clear();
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
                                            fire_at_ms: now_ms
                                                .saturating_add(INVALIDATION_WATCHDOG_MS),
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

pub(crate) fn encode_cbor<T: Serialize>(v: &T) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    ciborium::into_writer(v, &mut out).map_err(|e| format!("encode CBOR: {e}"))?;
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use alakir_core::ci::{CiNodeStatus, CiWorkflowEnvCtx};
    use alakir_core::types::AllocId;
    use alakir_sdk::StepContext;

    fn test_ctx(now_ms: u64) -> StepContext {
        StepContext {
            now_ms,
            ..Default::default()
        }
    }

    fn make_run_state() -> CiRunState {
        let mut st = CiRunState::new(
            "run-1".into(),
            "org/repo".into(),
            "github:org/repo/deadbeef".into(),
            Vec::new(),
            Some("deadbeef".into()),
            Some("refs/heads/main".into()),
            "manual".into(),
            false,
            1_000,
        );
        st.workflow.env_ctx = CiWorkflowEnvCtx {
            allowed_systems: vec!["x86_64-linux".into()],
            cache_pubkey: "k:abc".into(),
            exe_path: "/bin/alakir".into(),
            local_api_addr: "127.0.0.1:7400".into(),
            lease_ttl_ms: 15_000,
            job_memory_mb: 1024,
            job_cpu_millicores: 1000,
            worker_systems: vec![("x86_64-linux".into(), false)],
            has_github_app: false,
        };
        st
    }

    fn sample_pure_node(id: &str, hash: &str) -> CiDagNode {
        CiDagNode {
            id: id.into(),
            label: format!("checks.x86_64-linux.{id}"),
            kind: CiNodeKind::PureNix {
                drv_path: format!("/nix/store/{hash}-{id}.drv"),
                system: "x86_64-linux".into(),
                output_paths: vec![format!("/nix/store/{hash}-{id}")],
                output_hashes: vec![hash.into()],
                attr: Some(format!("checks.x86_64-linux.{id}")),
                is_shared_dep: false,
            },
            deps: Vec::new(),
            status: CiNodeStatus::Queued,
            worker_node: None,
            attempts: 0,
            force_rebuild: false,
            started_at_ms: None,
            finished_at_ms: None,
            log_digest: None,
            error: None,
            github_check_id: None,
        }
    }

    fn step_run(state: &[u8], msg: Msg, now_ms: u64) -> (Vec<u8>, CiRunState, Vec<Cmd>) {
        let out = CiNativeActor
            .step(&StepInput {
                class: CI_CLASS_RUN.into(),
                state: state.to_vec(),
                ctx: test_ctx(now_ms),
                msg,
            })
            .expect("step must succeed");
        let decoded: CiRunState =
            ciborium::from_reader(out.state.as_slice()).expect("decode CiRunState");
        (out.state, decoded, out.cmds)
    }

    fn init_run(st: CiRunState, now_ms: u64) -> (Vec<u8>, CiRunState, Vec<Cmd>) {
        let payload = encode_cbor(&CiRunCall::InitRun {
            state: Box::new(st),
        })
        .unwrap();
        step_run(
            &[],
            Msg::Call {
                call_id: 1,
                from: None,
                payload,
            },
            now_ms,
        )
    }

    #[test]
    fn poll_uses_lightweight_jobs_status_and_populates_real_worker_node() {
        let mut st = make_run_state();
        let mut nodes = BTreeMap::new();
        nodes.insert("drv:a".into(), sample_pure_node("drv:a", "aaaa"));
        st.apply_eval_result(nodes, None, 1_000);
        let (state_b, _, cmds) = init_run(st, 1_000);

        // Cache miss -> AcquireDrvLease -> LeaseOk -> after_lease cache miss -> PutDrvReq -> SubmitNodeJob
        let check_id = cmds
            .iter()
            .find_map(|c| match c {
                Cmd::HttpFetch { id, url, .. } if url.ends_with("/cache-check") => Some(*id),
                _ => None,
            })
            .expect("CheckCache");
        let (state_b, _, cmds) = step_run(
            &state_b,
            Msg::EffectResult {
                id: check_id,
                result: EffectOutput::Http {
                    status: 200,
                    headers: BTreeMap::new(),
                    body: b"[\"aaaa\"]".to_vec(),
                },
            },
            1_100,
        );
        let lease_id = cmds
            .iter()
            .find_map(|c| match c {
                Cmd::AcquireLease { id, .. } => Some(*id),
                _ => None,
            })
            .expect("AcquireDrvLease");
        let (state_b, _, cmds) = step_run(
            &state_b,
            Msg::EffectResult {
                id: lease_id,
                result: EffectOutput::LeaseOk {
                    name: "ci/drv/aaaa".into(),
                    holder: "h".into(),
                    fence_token: 1,
                    expires_at_ms: 16_000,
                },
            },
            1_200,
        );
        let check2_id = cmds
            .iter()
            .find_map(|c| match c {
                Cmd::HttpFetch { id, url, .. } if url.ends_with("/cache-check") => Some(*id),
                _ => None,
            })
            .expect("post-lease CheckCache");
        let (state_b, _, cmds) = step_run(
            &state_b,
            Msg::EffectResult {
                id: check2_id,
                result: EffectOutput::Http {
                    status: 200,
                    headers: BTreeMap::new(),
                    body: b"[\"aaaa\"]".to_vec(),
                },
            },
            1_300,
        );
        let put_id = cmds
            .iter()
            .find_map(|c| match c {
                Cmd::CasPut { id, .. } => Some(*id),
                _ => None,
            })
            .expect("PutDrvReq");
        let (state_b, _, cmds) = step_run(
            &state_b,
            Msg::EffectResult {
                id: put_id,
                result: EffectOutput::CasPutOk {
                    digest: "sha256:req1".into(),
                },
            },
            1_400,
        );
        let sub_id = cmds
            .iter()
            .find_map(|c| match c {
                Cmd::HttpFetch { id, url, body, .. } if url.ends_with("/v1/jobs") => {
                    let spec: JobSpec = serde_json::from_slice(body).unwrap();
                    assert!(spec.internal_ci, "CI exec jobs must set internal_ci=true");
                    Some(*id)
                }
                _ => None,
            })
            .expect("SubmitNodeJob");
        let (state_b, _, _) = step_run(
            &state_b,
            Msg::EffectResult {
                id: sub_id,
                result: EffectOutput::Http {
                    status: 200,
                    headers: BTreeMap::new(),
                    body: br#"{"job_run_id":42}"#.to_vec(),
                },
            },
            1_500,
        );

        // Poll alarm MUST use compact `POST /v1/jobs/status` (NEVER `/v1/state`!)
        let (state_b, _, cmds) = step_run(
            &state_b,
            Msg::Alarm {
                tag: ALARM_POLL.into(),
                fired_at_ms: 3_000,
            },
            3_000,
        );
        let poll_id = cmds
            .iter()
            .find_map(|c| match c {
                Cmd::HttpFetch {
                    id, method, url, ..
                } if method == "POST" && url.ends_with("/v1/jobs/status") => Some(*id),
                Cmd::HttpFetch { url, .. } if url.ends_with("/v1/state") => {
                    panic!("must not poll /v1/state when job_run_id is known!")
                }
                _ => None,
            })
            .expect("compact /v1/jobs/status poll");

        let batch_resp = JobStatusBatchResponse {
            next_job_id: 43,
            jobs: BTreeMap::from([(
                42,
                JobStatusEntry {
                    id: 42,
                    status: JobStatus::Running {
                        alloc_id: AllocId(9),
                    },
                    node_id: Some(NodeId(3)),
                    attempts: 1,
                    finished_at_ms: None,
                },
            )]),
        };
        let (state_b, decoded, _) = step_run(
            &state_b,
            Msg::EffectResult {
                id: poll_id,
                result: EffectOutput::Http {
                    status: 200,
                    headers: BTreeMap::new(),
                    body: serde_json::to_vec(&batch_resp).unwrap(),
                },
            },
            3_100,
        );
        assert_eq!(
            decoded.nodes["drv:a"].worker_node,
            Some(NodeId(3)),
            "worker_node must reflect actual worker NodeId from JobStatusEntry"
        );

        // Cancelling the run MUST emit `/v1/jobs/42/cancel`, release lease, and clear job_outputs!
        let (_, cancelled, cmds) = step_run(
            &state_b,
            Msg::Call {
                call_id: 99,
                from: None,
                payload: encode_cbor(&CiRunCall::Cancel).unwrap(),
            },
            3_200,
        );
        assert_eq!(cancelled.status, CiRunStatus::Cancelled);
        assert!(cmds.iter().any(|c| matches!(
            c,
            Cmd::HttpFetch { method, url, detached: true, .. }
                if method == "POST" && url.ends_with("/v1/jobs/42/cancel")
        )));
        assert!(cmds.iter().any(|c| matches!(c, Cmd::ReleaseLease { .. })));
    }

    #[test]
    fn eval_succeeds_without_output_or_pruned_never_hangs() {
        // Case A: JobStatus::Succeeded without RecordJobOutput fails cleanly after grace polls.
        let (state_b, _, cmds) = init_run(make_run_state(), 1_000);
        let put_id = cmds
            .iter()
            .find_map(|c| match c {
                Cmd::CasPut { id, .. } => Some(*id),
                _ => None,
            })
            .unwrap();
        let (state_b, _, cmds) = step_run(
            &state_b,
            Msg::EffectResult {
                id: put_id,
                result: EffectOutput::CasPutOk {
                    digest: "sha256:evalreq".into(),
                },
            },
            1_100,
        );
        let sub_id = cmds
            .iter()
            .find_map(|c| match c {
                Cmd::HttpFetch { id, .. } => Some(*id),
                _ => None,
            })
            .unwrap();
        let (mut state_b, _, _) = step_run(
            &state_b,
            Msg::EffectResult {
                id: sub_id,
                result: EffectOutput::Http {
                    status: 200,
                    headers: BTreeMap::new(),
                    body: br#"{"job_run_id":7}"#.to_vec(),
                },
            },
            1_200,
        );
        let mut final_st = make_run_state();
        for i in 0..MISSING_OUTPUT_GRACE_POLLS {
            let t = 3_000 + u64::from(i) * 2_000;
            let (nb, _, cmds) = step_run(
                &state_b,
                Msg::Alarm {
                    tag: ALARM_POLL.into(),
                    fired_at_ms: t,
                },
                t,
            );
            let poll_id = cmds
                .iter()
                .find_map(|c| match c {
                    Cmd::HttpFetch { id, url, .. } if url.ends_with("/v1/jobs/status") => Some(*id),
                    _ => None,
                })
                .unwrap();
            let batch = JobStatusBatchResponse {
                next_job_id: 8,
                jobs: BTreeMap::from([(
                    7,
                    JobStatusEntry {
                        id: 7,
                        status: JobStatus::Succeeded,
                        node_id: Some(NodeId(1)),
                        attempts: 1,
                        finished_at_ms: Some(t),
                    },
                )]),
            };
            let (nb2, dec, _) = step_run(
                &nb,
                Msg::EffectResult {
                    id: poll_id,
                    result: EffectOutput::Http {
                        status: 200,
                        headers: BTreeMap::new(),
                        body: serde_json::to_vec(&batch).unwrap(),
                    },
                },
                t + 100,
            );
            state_b = nb2;
            final_st = dec;
        }
        assert_eq!(final_st.status, CiRunStatus::Failed);

        // Case B: Pruned job (`next_job_id > jid` and job missing) fails immediately!
        let (state_b, _, cmds) = init_run(make_run_state(), 1_000);
        let put_id = cmds
            .iter()
            .find_map(|c| match c {
                Cmd::CasPut { id, .. } => Some(*id),
                _ => None,
            })
            .unwrap();
        let (state_b, _, cmds) = step_run(
            &state_b,
            Msg::EffectResult {
                id: put_id,
                result: EffectOutput::CasPutOk {
                    digest: "sha256:evalreq2".into(),
                },
            },
            1_100,
        );
        let sub_id = cmds
            .iter()
            .find_map(|c| match c {
                Cmd::HttpFetch { id, .. } => Some(*id),
                _ => None,
            })
            .unwrap();
        let (state_b, _, _) = step_run(
            &state_b,
            Msg::EffectResult {
                id: sub_id,
                result: EffectOutput::Http {
                    status: 200,
                    headers: BTreeMap::new(),
                    body: br#"{"job_run_id":7}"#.to_vec(),
                },
            },
            1_200,
        );
        let (state_b, _, cmds) = step_run(
            &state_b,
            Msg::Alarm {
                tag: ALARM_POLL.into(),
                fired_at_ms: 3_000,
            },
            3_000,
        );
        let poll_id = cmds
            .iter()
            .find_map(|c| match c {
                Cmd::HttpFetch { id, url, .. } if url.ends_with("/v1/jobs/status") => Some(*id),
                _ => None,
            })
            .unwrap();
        let pruned_batch = JobStatusBatchResponse {
            next_job_id: 100,
            jobs: BTreeMap::new(),
        };
        let (_, dec, _) = step_run(
            &state_b,
            Msg::EffectResult {
                id: poll_id,
                result: EffectOutput::Http {
                    status: 200,
                    headers: BTreeMap::new(),
                    body: serde_json::to_vec(&pruned_batch).unwrap(),
                },
            },
            3_100,
        );
        assert_eq!(dec.status, CiRunStatus::Failed);
    }

    #[test]
    fn cas_put_failures_terminate_within_bounded_retries() {
        let (mut state_b, mut dec, mut cmds) = init_run(make_run_state(), 1_000);
        for attempt in 0..MAX_CAS_PUT_ATTEMPTS {
            let t = 1_100 + u64::from(attempt) * 2_000;
            let put_id = cmds
                .iter()
                .find_map(|c| match c {
                    Cmd::CasPut { id, .. } => Some(*id),
                    _ => None,
                })
                .expect("expected CasPut");
            let (nb, d, _) = step_run(
                &state_b,
                Msg::EffectResult {
                    id: put_id,
                    result: EffectOutput::CasErr("disk full".into()),
                },
                t,
            );
            state_b = nb;
            dec = d;
            if dec.status.is_terminal() {
                break;
            }
            let (nb2, d2, nc) = step_run(
                &state_b,
                Msg::Alarm {
                    tag: ALARM_POLL.into(),
                    fired_at_ms: t + 1_500,
                },
                t + 1_500,
            );
            state_b = nb2;
            dec = d2;
            cmds = nc;
        }
        assert_eq!(dec.status, CiRunStatus::Failed);
        assert!(dec.workflow.eval_exec.is_none());
    }

    #[test]
    fn lease_contention_defers_only_contested_node_and_work_steals_cache_hit() {
        let mut st = make_run_state();
        let mut nodes = BTreeMap::new();
        nodes.insert("drv:a".into(), sample_pure_node("drv:a", "aaaa"));
        nodes.insert("drv:b".into(), sample_pure_node("drv:b", "bbbb"));
        st.apply_eval_result(nodes, None, 1_000);
        let (mut state_b, _, cmds) = init_run(st, 1_000);

        // Both nodes miss cache -> both request leases concurrently.
        let mut lease_cmds = Vec::new();
        for c in cmds {
            if let Cmd::HttpFetch { id, url, .. } = c
                && url.ends_with("/cache-check")
            {
                let (nb, _, nc) = step_run(
                    &state_b,
                    Msg::EffectResult {
                        id,
                        result: EffectOutput::Http {
                            status: 200,
                            headers: BTreeMap::new(),
                            body: b"[\"miss\"]".to_vec(),
                        },
                    },
                    1_100,
                );
                state_b = nb;
                lease_cmds.extend(nc);
            }
        }
        let lease_a = lease_cmds
            .iter()
            .find_map(|c| match c {
                Cmd::AcquireLease { id, name, .. } if name == "ci/drv/aaaa" => Some(*id),
                _ => None,
            })
            .unwrap();
        let lease_b = lease_cmds
            .iter()
            .find_map(|c| match c {
                Cmd::AcquireLease { id, name, .. } if name == "ci/drv/bbbb" => Some(*id),
                _ => None,
            })
            .unwrap();

        // Node A hits LeaseConflict (deferred), Node B wins LeaseOk (proceeds without blocking!).
        let (state_b, dec, _) = step_run(
            &state_b,
            Msg::EffectResult {
                id: lease_a,
                result: EffectOutput::LeaseConflict,
            },
            1_200,
        );
        assert!(dec.workflow.deferred_nodes.contains("drv:a"));
        let (state_b, dec, cmds_b) = step_run(
            &state_b,
            Msg::EffectResult {
                id: lease_b,
                result: EffectOutput::LeaseOk {
                    name: "ci/drv/bbbb".into(),
                    holder: "h".into(),
                    fence_token: 1,
                    expires_at_ms: 16_000,
                },
            },
            1_250,
        );
        assert!(dec.workflow.active_nodes.contains_key("drv:b"));
        assert!(
            cmds_b
                .iter()
                .any(|c| matches!(c, Cmd::HttpFetch { url, .. } if url.ends_with("/cache-check")))
        );

        // Retry deferred alarm fires -> Node A re-checks cache -> hits cache!
        let (state_b, _, cmds_retry) = step_run(
            &state_b,
            Msg::Alarm {
                tag: ALARM_RETRY_DEFERRED.into(),
                fired_at_ms: 1_500,
            },
            1_500,
        );
        let check_a = cmds_retry
            .iter()
            .find_map(|c| match c {
                Cmd::HttpFetch { id, url, .. } if url.ends_with("/cache-check") => Some(*id),
                _ => None,
            })
            .unwrap();
        let (_, dec, _) = step_run(
            &state_b,
            Msg::EffectResult {
                id: check_a,
                result: EffectOutput::Http {
                    status: 200,
                    headers: BTreeMap::new(),
                    body: b"[]".to_vec(),
                },
            },
            1_600,
        );
        assert_eq!(dec.nodes["drv:a"].status, CiNodeStatus::Cached);
    }

    #[test]
    fn pbt_randomized_workflow_always_terminates_and_cleans_up() {
        // Deterministic pseudo-random state-machine PBT across 32 seeds: exercises random
        // cache hits, lease conflicts, CAS errors, job failures, pruned jobs, and cancellations.
        for seed in 1u64..=32 {
            let mut rng = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15);
            let mut next_u64 = || {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                rng
            };

            let mut st = make_run_state();
            let mut nodes = BTreeMap::new();
            nodes.insert("drv:n1".into(), sample_pure_node("drv:n1", "1111"));
            let mut n2 = sample_pure_node("drv:n2", "2222");
            n2.deps = vec!["drv:n1".into()];
            nodes.insert("drv:n2".into(), n2);
            st.apply_eval_result(nodes, None, 1_000);

            let (mut state_b, mut dec, mut outbox) = init_run(st, 1_000);
            let mut now = 1_000u64;
            let mut next_jid = 10u64;
            let mut active_jobs: BTreeMap<u64, String> = BTreeMap::new();

            for _step in 0..80 {
                if dec.status.is_terminal() {
                    break;
                }
                now += 1_500;
                // Drain emitted commands deterministically with randomized faults.
                let batch_cmds = std::mem::take(&mut outbox);
                for cmd in batch_cmds {
                    if dec.status.is_terminal() {
                        break;
                    }
                    let roll = next_u64() % 10;
                    match cmd {
                        Cmd::HttpFetch {
                            id,
                            url,
                            detached: false,
                            ..
                        } if id != 0 => {
                            let resp = if url.ends_with("/cache-check") {
                                let body = if roll < 2 {
                                    b"[]".to_vec()
                                } else {
                                    b"[\"miss\"]".to_vec()
                                };
                                EffectOutput::Http {
                                    status: 200,
                                    headers: BTreeMap::new(),
                                    body,
                                }
                            } else if url.ends_with("/v1/jobs") {
                                next_jid += 1;
                                active_jobs.insert(next_jid, format!("job-{next_jid}"));
                                EffectOutput::Http {
                                    status: 200,
                                    headers: BTreeMap::new(),
                                    body: format!("{{\"job_run_id\":{next_jid}}}").into_bytes(),
                                }
                            } else if url.ends_with("/v1/jobs/status") {
                                let mut jobs = BTreeMap::new();
                                for &jid in active_jobs.keys() {
                                    let status = if roll < 4 {
                                        JobStatus::Failed("simulated crash".into())
                                    } else if roll < 6 {
                                        JobStatus::Succeeded
                                    } else {
                                        JobStatus::Running {
                                            alloc_id: AllocId(jid),
                                        }
                                    };
                                    jobs.insert(
                                        jid,
                                        JobStatusEntry {
                                            id: jid,
                                            status,
                                            node_id: Some(NodeId((jid % 3) + 1)),
                                            attempts: 1,
                                            finished_at_ms: None,
                                        },
                                    );
                                }
                                let resp = JobStatusBatchResponse {
                                    next_job_id: next_jid + 1,
                                    jobs,
                                };
                                EffectOutput::Http {
                                    status: 200,
                                    headers: BTreeMap::new(),
                                    body: serde_json::to_vec(&resp).unwrap(),
                                }
                            } else {
                                EffectOutput::Http {
                                    status: 200,
                                    headers: BTreeMap::new(),
                                    body: b"{}".to_vec(),
                                }
                            };
                            let (nb, d, nc) =
                                step_run(&state_b, Msg::EffectResult { id, result: resp }, now);
                            state_b = nb;
                            dec = d;
                            outbox.extend(nc);
                        }
                        Cmd::AcquireLease {
                            id, name, holder, ..
                        } => {
                            let res = if roll < 3 {
                                EffectOutput::LeaseConflict
                            } else {
                                EffectOutput::LeaseOk {
                                    name,
                                    holder,
                                    fence_token: now,
                                    expires_at_ms: now + 15_000,
                                }
                            };
                            let (nb, d, nc) =
                                step_run(&state_b, Msg::EffectResult { id, result: res }, now);
                            state_b = nb;
                            dec = d;
                            outbox.extend(nc);
                        }
                        Cmd::CasPut { id, .. } => {
                            let res = if roll < 2 {
                                EffectOutput::CasErr("transient cas err".into())
                            } else {
                                EffectOutput::CasPutOk {
                                    digest: format!("sha256:d-{id}"),
                                }
                            };
                            let (nb, d, nc) =
                                step_run(&state_b, Msg::EffectResult { id, result: res }, now);
                            state_b = nb;
                            dec = d;
                            outbox.extend(nc);
                        }
                        Cmd::ReleaseLease { id, .. } => {
                            let (nb, d, nc) = step_run(
                                &state_b,
                                Msg::EffectResult {
                                    id,
                                    result: EffectOutput::LeaseReleased,
                                },
                                now,
                            );
                            state_b = nb;
                            dec = d;
                            outbox.extend(nc);
                        }
                        _ => {}
                    }
                }
                if !dec.status.is_terminal() {
                    for tag in [ALARM_RETRY_DEFERRED, ALARM_POLL] {
                        let (nb, d, nc) = step_run(
                            &state_b,
                            Msg::Alarm {
                                tag: tag.into(),
                                fired_at_ms: now,
                            },
                            now,
                        );
                        state_b = nb;
                        dec = d;
                        outbox.extend(nc);
                    }
                }
            }

            assert!(
                dec.status.is_terminal(),
                "seed {seed}: workflow failed to terminate within bounded steps (status={:?})",
                dec.status
            );
            assert!(dec.workflow.eval_exec.is_none());
            assert!(dec.workflow.active_nodes.is_empty());
            assert!(dec.job_outputs.is_empty());
        }
    }
}
