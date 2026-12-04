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
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use alakir_core::capabilities::{Capabilities, CasOp, DoCapability, DoOp};
use alakir_core::ci::{
    CI_CLASS_INDEX, CI_CLASS_REPO, CI_CLASS_RUN, CI_WORKER, CiDagNode, CiIndexState, CiNodeKind,
    CiRepoState, CiRunState, CiRunStatus, CiRunSummary, EvaluatedTarget, ImpureEffectSpec,
    RawDerivation, attach_impure_effects, build_ci_dag, build_effect_env,
    check_run_status_and_conclusion, ci_drv_lease_name, format_check_external_id,
    resolve_effect_store_path,
};
use alakir_core::do_shard::ObjectKey;
use alakir_core::types::{
    Alloc, CasDigest, JobRunId, JobSpec, JobStatus, Lease, Node, NodeId, NodeStatus, Resources,
    SecretName, StorePath,
};
use alakir_sdk::{
    Cmd, EffectOutput, HttpRequest as SdkHttpRequest, HttpResponse as SdkHttpResponse, Msg,
    StepInput, StepOutput, ViewInput, ViewOutput,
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

use crate::api::{
    ApiClient, DoCallRequest, LeaseAcquireRequest, LeaseReleaseRequest, LeaseRenewRequest,
    StateResponse,
};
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
    /// Linearizably advance the DO's `lease_fence_token` during expired-lease recovery (and reset
    /// stale `Running` nodes if non-terminal). If the DO has never been initialized (e.g. a crash
    /// or stall occurred between lease acquire and `InitRun`), installs a terminal `Cancelled`
    /// tombstone fenced at `fence_token` so no late in-flight `InitRun` can resurrect an unleased
    /// run after the recovery lease is released.
    FenceOrTombstone {
        repo: String,
        run_id: String,
        fence_token: u64,
    },
    ApplyEval {
        nodes: BTreeMap<String, CiDagNode>,
        eval_log_digest: Option<CasDigest>,
        #[serde(default)]
        fence_token: u64,
    },
    FailEval {
        error: String,
        eval_log_digest: Option<CasDigest>,
        #[serde(default)]
        fence_token: u64,
    },
    ClaimNode {
        node_id: String,
        worker_node: NodeId,
        #[serde(default)]
        fence_token: u64,
    },
    MarkNodeCached {
        node_id: String,
        #[serde(default)]
        fence_token: u64,
    },
    CompleteNode {
        node_id: String,
        succeeded: bool,
        log_digest: Option<CasDigest>,
        error: Option<String>,
        #[serde(default)]
        job_run_id: Option<u64>,
        #[serde(default)]
        fence_token: u64,
    },
    ReleaseNode {
        node_id: String,
        #[serde(default)]
        fence_token: u64,
    },
    RecoverStale {
        stale_ms: u64,
        #[serde(default)]
        fence_token: u64,
    },
    SetCheckId {
        node_id: String,
        check_id: u64,
    },
    SetEffectJobRunId {
        node_id: String,
        job_run_id: u64,
        #[serde(default)]
        fence_token: u64,
    },
    Cancel,
    InvalidateAndRetry {
        node_ids: Vec<String>,
        all: bool,
        #[serde(default)]
        fence_token: u64,
    },
    /// Recorded by an isolated CI `JobRun` (`alakir _ci-exec` or `MockRuntime` CI handler) before
    /// exiting `0` so the coordinator can read the job's CAS output deterministically.
    RecordJobOutput {
        job_name: String,
        result_digest: CasDigest,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct InvalidateReply {
    hashes: Vec<String>,
    state: CiRunState,
}

/// Built-in sans-IO `NativeWorker` backing `_ci/Repo/*` and `_ci/Run/*` Durable Objects.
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
                if let Msg::Call {
                    call_id, payload, ..
                } = &input.msg
                {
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
                if let Msg::Call {
                    call_id, payload, ..
                } = &input.msg
                {
                    let call: CiRunCall = ciborium::from_reader(payload.as_slice())
                        .map_err(|e| format!("decode CiRunCall: {e}"))?;
                    match call {
                        CiRunCall::InitRun { state } => {
                            if run_state.is_none() {
                                run_state = Some(*state);
                            }
                            let stored = run_state.as_ref().expect("run_state initialized");
                            cmds.push(Cmd::ReplyCall {
                                call_id: *call_id,
                                payload: encode_cbor(stored)?,
                            });
                        }
                        CiRunCall::FenceOrTombstone {
                            repo,
                            run_id,
                            fence_token,
                        } => {
                            let st = match run_state.as_mut() {
                                Some(st) => {
                                    if st.accept_fence(fence_token) && !st.status.is_terminal() {
                                        st.recover_stale(now_ms, 0);
                                    }
                                    st
                                }
                                None => {
                                    let mut tomb = CiRunState::new(
                                        run_id,
                                        repo,
                                        String::new(),
                                        Vec::new(),
                                        None,
                                        None,
                                        "tombstone".to_string(),
                                        false,
                                        now_ms,
                                    );
                                    tomb.lease_fence_token = fence_token;
                                    tomb.cancel(now_ms);
                                    run_state.insert(tomb)
                                }
                            };
                            cmds.push(Cmd::ReplyCall {
                                call_id: *call_id,
                                payload: encode_cbor(st)?,
                            });
                        }
                        CiRunCall::ApplyEval {
                            nodes,
                            eval_log_digest,
                            fence_token,
                        } => {
                            let st = run_state.as_mut().ok_or("CiRunState not initialized")?;
                            if st.accept_fence(fence_token) {
                                st.apply_eval_result(nodes, eval_log_digest, now_ms);
                            }
                            cmds.push(Cmd::ReplyCall {
                                call_id: *call_id,
                                payload: encode_cbor(st)?,
                            });
                        }
                        CiRunCall::FailEval {
                            error,
                            eval_log_digest,
                            fence_token,
                        } => {
                            let st = run_state.as_mut().ok_or("CiRunState not initialized")?;
                            if st.accept_fence(fence_token) {
                                st.apply_eval_failed(error, eval_log_digest, now_ms);
                            }
                            cmds.push(Cmd::ReplyCall {
                                call_id: *call_id,
                                payload: encode_cbor(st)?,
                            });
                        }
                        CiRunCall::ClaimNode {
                            node_id,
                            worker_node,
                            fence_token,
                        } => {
                            let st = run_state.as_mut().ok_or("CiRunState not initialized")?;
                            let claimed = if st.accept_fence(fence_token) {
                                st.claim_node(&node_id, worker_node, now_ms)
                            } else {
                                false
                            };
                            cmds.push(Cmd::ReplyCall {
                                call_id: *call_id,
                                payload: encode_cbor(&claimed)?,
                            });
                        }
                        CiRunCall::MarkNodeCached {
                            node_id,
                            fence_token,
                        } => {
                            let st = run_state.as_mut().ok_or("CiRunState not initialized")?;
                            if st.accept_fence(fence_token) {
                                let _ = st.mark_node_cached(&node_id, now_ms);
                            }
                            cmds.push(Cmd::ReplyCall {
                                call_id: *call_id,
                                payload: encode_cbor(st)?,
                            });
                        }
                        CiRunCall::CompleteNode {
                            node_id,
                            succeeded,
                            log_digest,
                            error,
                            job_run_id,
                            fence_token,
                        } => {
                            let st = run_state.as_mut().ok_or("CiRunState not initialized")?;
                            if st.accept_fence(fence_token) {
                                if let Some(jid) = job_run_id {
                                    st.set_effect_job_run_id(&node_id, jid);
                                }
                                let _ = st
                                    .complete_node(&node_id, succeeded, log_digest, error, now_ms);
                            }
                            cmds.push(Cmd::ReplyCall {
                                call_id: *call_id,
                                payload: encode_cbor(st)?,
                            });
                        }
                        CiRunCall::ReleaseNode {
                            node_id,
                            fence_token,
                        } => {
                            let st = run_state.as_mut().ok_or("CiRunState not initialized")?;
                            let released = if st.accept_fence(fence_token) {
                                st.release_node(&node_id)
                            } else {
                                false
                            };
                            cmds.push(Cmd::ReplyCall {
                                call_id: *call_id,
                                payload: encode_cbor(&released)?,
                            });
                        }
                        CiRunCall::RecoverStale {
                            stale_ms,
                            fence_token,
                        } => {
                            let st = run_state.as_mut().ok_or("CiRunState not initialized")?;
                            let needs_drive = if st.accept_fence(fence_token) {
                                st.recover_stale(now_ms, stale_ms)
                            } else {
                                false
                            };
                            cmds.push(Cmd::ReplyCall {
                                call_id: *call_id,
                                payload: encode_cbor(&needs_drive)?,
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
                        CiRunCall::SetEffectJobRunId {
                            node_id,
                            job_run_id,
                            fence_token,
                        } => {
                            let st = run_state.as_mut().ok_or("CiRunState not initialized")?;
                            if st.accept_fence(fence_token) {
                                st.set_effect_job_run_id(&node_id, job_run_id);
                            }
                            cmds.push(Cmd::ReplyCall {
                                call_id: *call_id,
                                payload: Vec::new(),
                            });
                        }
                        CiRunCall::Cancel => {
                            let st = run_state.as_mut().ok_or("CiRunState not initialized")?;
                            st.cancel(now_ms);
                            cmds.push(Cmd::ReplyCall {
                                call_id: *call_id,
                                payload: encode_cbor(st)?,
                            });
                        }
                        CiRunCall::InvalidateAndRetry {
                            node_ids,
                            all,
                            fence_token,
                        } => {
                            let st = run_state.as_mut().ok_or("CiRunState not initialized")?;
                            let hashes = if st.accept_fence(fence_token) {
                                st.invalidate_and_retry(&node_ids, all)
                            } else {
                                Vec::new()
                            };
                            let reply = InvalidateReply {
                                hashes,
                                state: st.clone(),
                            };
                            cmds.push(Cmd::ReplyCall {
                                call_id: *call_id,
                                payload: encode_cbor(&reply)?,
                            });
                        }
                        CiRunCall::RecordJobOutput {
                            job_name,
                            result_digest,
                        } => {
                            if let Some(st) = run_state.as_mut() {
                                st.record_job_output(job_name, result_digest);
                            }
                            cmds.push(Cmd::ReplyCall {
                                call_id: *call_id,
                                payload: Vec::new(),
                            });
                        }
                    }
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

/// Prefix for Core Raft Chubby leases guarding active CI run coordinators (`ci/run/<repo>/<run_id>`).
pub const CI_RUN_LEASE_PREFIX: &str = "ci/run/";

/// Build the Chubby lease name for a CI run.
pub fn ci_run_lease_name(repo: &str, run_id: &str) -> String {
    format!("{CI_RUN_LEASE_PREFIX}{repo}/{run_id}")
}

/// Parse a `ci/run/<repo>/<run_id>` Chubby lease key back into `(repo, run_id)`.
pub fn parse_ci_run_lease(lease_name: &str) -> Option<(String, String)> {
    let rest = lease_name.strip_prefix(CI_RUN_LEASE_PREFIX)?;
    let (repo, run_id) = rest.rsplit_once('/')?;
    if repo.is_empty() || run_id.is_empty() {
        return None;
    }
    Some((repo.to_string(), run_id.to_string()))
}

/// Configured TTL for CI run Chubby leases (`ALAKIR_CI_RECOVER_STALE_MS`, default 15s, min 1s).
pub fn configured_ci_lease_ttl_ms() -> u64 {
    std::env::var("ALAKIR_CI_RECOVER_STALE_MS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(15_000)
        .max(1_000)
}

#[derive(Debug, Clone)]
struct CiRunLease {
    name: String,
    holder: String,
    fence_token: u64,
    ttl_ms: u64,
    acquired_at: tokio::time::Instant,
}

/// Coordinates `_ci` DOs, `NixBinaryCache`, `CasStore`, worker builders, and GitHub App API.
pub struct CiController {
    local_node_id: NodeId,
    local_api_addr: String,
    api_token: Option<String>,
    do_gateway: Arc<DoGateway>,
    nix_cache: Arc<NixBinaryCache>,
    cas: Arc<CasStore>,
    runner: Arc<dyn NixCommandRunner>,
    github: Arc<dyn GitHubClient>,
    list_workers: WorkerListFn,
    leases_rx: tokio::sync::watch::Receiver<BTreeMap<String, Lease>>,
    /// Tracks `(repo/run_id -> active lease fence_token)` so a newer fenced takeover is never
    /// blocked by an unwinding stale drive from an older lease.
    active_drives: std::sync::Mutex<BTreeMap<String, u64>>,
}

impl CiController {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        local_node_id: NodeId,
        local_api_addr: String,
        api_token: Option<String>,
        do_gateway: Arc<DoGateway>,
        nix_cache: Arc<NixBinaryCache>,
        cas: Arc<CasStore>,
        runner: Arc<dyn NixCommandRunner>,
        github: Arc<dyn GitHubClient>,
        list_workers: WorkerListFn,
        leases_rx: tokio::sync::watch::Receiver<BTreeMap<String, Lease>>,
    ) -> Self {
        Self {
            local_node_id,
            local_api_addr,
            api_token,
            do_gateway,
            nix_cache,
            cas,
            runner,
            github,
            list_workers,
            leases_rx,
            active_drives: std::sync::Mutex::new(BTreeMap::new()),
        }
    }

    fn lease_holder(&self) -> String {
        format!("ci-node-{}", self.local_node_id.0)
    }

    fn peer_api_addrs(&self) -> Vec<String> {
        let mut addrs: Vec<String> = (self.list_workers)()
            .into_iter()
            .filter(|w| w.node_id != self.local_node_id && !w.api_addr.is_empty())
            .map(|w| w.api_addr)
            .collect();
        addrs.sort();
        addrs.dedup();
        addrs
    }

    /// Acquire a Core Raft Chubby lease (local leader fast-path + Ready peer fallback).
    /// Returns `Ok(None)` on `409 Conflict` (another live holder currently owns the lease).
    async fn acquire_lease(
        &self,
        name: String,
        holder: String,
        ttl_ms: u64,
        max_attempts: u32,
    ) -> io::Result<Option<CiRunLease>> {
        let mut last_err = String::new();
        for attempt in 0..max_attempts.max(1) {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(150)).await;
            }
            match self
                .do_gateway
                .bridge
                .exec_acquire_lease(name.clone(), holder.clone(), ttl_ms)
                .await
            {
                EffectOutput::LeaseOk {
                    name,
                    holder,
                    fence_token,
                    ..
                } => {
                    return Ok(Some(CiRunLease {
                        name,
                        holder,
                        fence_token,
                        ttl_ms,
                        acquired_at: tokio::time::Instant::now(),
                    }));
                }
                EffectOutput::LeaseConflict => return Ok(None),
                EffectOutput::LeaseErr(e) => last_err = e,
                _ => last_err = "unexpected lease acquire output".into(),
            }
            let req = LeaseAcquireRequest {
                name: name.clone(),
                holder: holder.clone(),
                ttl_ms,
            };
            for addr in self.peer_api_addrs() {
                match ApiClient::new(&addr)
                    .with_token(self.api_token.clone())
                    .post::<_, Lease>("/v1/leases/acquire", &req)
                    .await
                {
                    Ok(l) => {
                        return Ok(Some(CiRunLease {
                            name: l.name,
                            holder: l.holder,
                            fence_token: l.fence_token,
                            ttl_ms,
                            acquired_at: tokio::time::Instant::now(),
                        }));
                    }
                    Err(e) if e.to_string().contains("HTTP 409:") => return Ok(None),
                    Err(e) => last_err = e.to_string(),
                }
            }
        }
        Err(io::Error::other(format!(
            "acquire CI lease {name} failed: {last_err}"
        )))
    }

    async fn acquire_run_lease(
        &self,
        repo: &str,
        run_id: &str,
        ttl_ms: u64,
    ) -> io::Result<Option<CiRunLease>> {
        self.acquire_lease(
            ci_run_lease_name(repo, run_id),
            self.lease_holder(),
            ttl_ms,
            6,
        )
        .await
    }

    /// Non-blocking single-attempt acquire of a hash-level Chubby lease `ci/drv/<out_hash>` so
    /// concurrent CI runs deduplicate builds of identical derivations and losers immediately
    /// steal other runnable nodes.
    async fn acquire_drv_lease(
        &self,
        out_hash: &str,
        repo: &str,
        run_id: &str,
        ttl_ms: u64,
    ) -> io::Result<Option<CiRunLease>> {
        let holder = format!("ci-drv-node-{}-{repo}-{run_id}", self.local_node_id.0);
        self.acquire_lease(ci_drv_lease_name(out_hash), holder, ttl_ms, 2)
            .await
    }

    /// Event-driven wait on the local Core Raft `ClusterState.leases` watch channel until at
    /// least one deferred `ci/drv/<out_hash>` lease is released or expires (zero S3 GETs / DO views).
    async fn wait_for_any_drv_lease_free(&self, lease_names: &[String], lease_lost: &AtomicBool) {
        let mut rx = self.leases_rx.clone();
        loop {
            if lease_lost.load(Ordering::Acquire) {
                return;
            }
            let now_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64;
            let min_rem_ms = {
                let map = rx.borrow();
                let mut min_rem = u64::MAX;
                for name in lease_names {
                    match map.get(name) {
                        None => return,
                        Some(l) if l.is_expired(now_ms) => return,
                        Some(l) => {
                            min_rem = min_rem.min(l.expires_at_ms.saturating_sub(now_ms));
                        }
                    }
                }
                min_rem
            };
            let wait_ms = min_rem_ms.clamp(50, 500);
            tokio::select! {
                changed = rx.changed() => {
                    if changed.is_err() {
                        return;
                    }
                }
                _ = tokio::time::sleep(Duration::from_millis(wait_ms)) => {
                    return;
                }
            }
        }
    }

    /// Renew an owned CI run Chubby lease. Returns `Ok(false)` on `409 Conflict` (lease lost).
    async fn renew_run_lease(&self, lease: &CiRunLease) -> io::Result<bool> {
        let mut last_err = match self
            .do_gateway
            .bridge
            .exec_renew_lease(
                lease.name.clone(),
                lease.holder.clone(),
                lease.fence_token,
                lease.ttl_ms,
            )
            .await
        {
            EffectOutput::LeaseOk { .. } => return Ok(true),
            EffectOutput::LeaseConflict => return Ok(false),
            EffectOutput::LeaseErr(e) => e,
            _ => "unexpected lease renew output".into(),
        };
        let req = LeaseRenewRequest {
            name: lease.name.clone(),
            holder: lease.holder.clone(),
            fence_token: lease.fence_token,
            ttl_ms: lease.ttl_ms,
        };
        for addr in self.peer_api_addrs() {
            match ApiClient::new(&addr)
                .with_token(self.api_token.clone())
                .post::<_, Lease>("/v1/leases/renew", &req)
                .await
            {
                Ok(_) => return Ok(true),
                Err(e) if e.to_string().contains("HTTP 409:") => return Ok(false),
                Err(e) => last_err = e.to_string(),
            }
        }
        Err(io::Error::other(format!(
            "renew CI run lease {} failed: {last_err}",
            lease.name
        )))
    }

    /// Best-effort fenced release of a CI run Chubby lease once the run is confirmed terminal or absent.
    async fn release_run_lease(&self, lease: &CiRunLease) {
        match self
            .do_gateway
            .bridge
            .exec_release_lease(lease.name.clone(), lease.holder.clone(), lease.fence_token)
            .await
        {
            EffectOutput::LeaseReleased | EffectOutput::LeaseConflict => return,
            _ => {}
        }
        let req = LeaseReleaseRequest {
            name: lease.name.clone(),
            holder: lease.holder.clone(),
            fence_token: lease.fence_token,
        };
        for addr in self.peer_api_addrs() {
            match ApiClient::new(&addr)
                .with_token(self.api_token.clone())
                .post::<_, serde_json::Value>("/v1/leases/release", &req)
                .await
            {
                Ok(_) => return,
                Err(e) if e.to_string().contains("HTTP 409:") => return,
                Err(_) => {}
            }
        }
    }

    /// Lease-driven crash recovery: invoked by the Core Raft leader ONLY when one or more
    /// `ci/run/<repo>/<run_id>` Chubby leases in `ClusterState::leases` have expired.
    /// Zero DO views and zero S3 GETs when no CI run leases are expired!
    pub async fn recover_expired_runs(
        self: &Arc<Self>,
        expired: Vec<(String, String)>,
        creds: GitHubCreds,
        ttl_ms: u64,
    ) {
        for (repo, run_id) in expired {
            let Ok(Some(lease)) = self.acquire_run_lease(&repo, &run_id, ttl_ms).await else {
                continue;
            };
            let run_key = Self::run_key(&repo, &run_id);
            // Atomically fence the DO at `lease.fence_token` (or install a terminal `Cancelled`
            // tombstone if `InitRun` never landed) BEFORE inspecting terminal state or releasing
            // the lease! This guarantees that no delayed `InitRun` or `InvalidateAndRetry` from
            // the expired lease can resurrect the run after we release `lease`.
            match self
                .call_do_cbor::<_, CiRunState>(
                    &run_key,
                    &CiRunCall::FenceOrTombstone {
                        repo: repo.clone(),
                        run_id: run_id.clone(),
                        fence_token: lease.fence_token,
                    },
                )
                .await
            {
                Ok(run) => {
                    let _ = self
                        .call_do_unit(
                            &Self::repo_key(&repo),
                            &CiRepoCall::UpsertSummary {
                                summary: run.summary(),
                            },
                        )
                        .await;
                    if run.status.is_terminal() || run.lease_fence_token > lease.fence_token {
                        self.release_run_lease(&lease).await;
                        continue;
                    }
                    let ctrl = self.clone();
                    let c = creds.clone();
                    tokio::spawn(async move {
                        ctrl.drive_run(repo, run_id, c, lease).await;
                    });
                }
                Err(_) => {
                    // Transient DO shard error: keep lease in Raft so TTL expiry retries cleanly.
                }
            }
        }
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

        let ttl_ms = configured_ci_lease_ttl_ms();
        let lease = self
            .acquire_run_lease(&req.repo, &run_id, ttl_ms)
            .await?
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::AddrInUse,
                    format!("CI run lease already held for {}/{run_id}", req.repo),
                )
            })?;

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
        init_state.lease_fence_token = lease.fence_token;
        let stored: CiRunState = self
            .call_do_cbor(
                &Self::run_key(&req.repo, &run_id),
                &CiRunCall::InitRun {
                    state: Box::new(init_state),
                },
            )
            .await?;
        // Note: on `InitRun` error/timeout, do NOT release `lease` — the proposal may have
        // committed before the timeout! Letting `lease` expire triggers `recover_expired_runs`,
        // which calls `FenceOrTombstone` and either completes the run or tombstones+releases cleanly.
        if stored.lease_fence_token != lease.fence_token || stored.status.is_terminal() {
            return Err(io::Error::other(format!(
                "CI run {}/{run_id} was tombstoned or superseded during init",
                req.repo
            )));
        }

        let ctrl = self.clone();
        let repo = req.repo;
        tokio::spawn(async move {
            ctrl.drive_run(repo, run_id, creds, lease).await;
        });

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
    /// entries from `/nix-cache`, reset them + downstream dependents to `Queued`, and re-drive!
    pub async fn invalidate_and_retry(
        self: &Arc<Self>,
        repo: &str,
        run_id: &str,
        req: InvalidateCiRunRequest,
        creds: GitHubCreds,
    ) -> io::Result<InvalidateCiRunResponse> {
        let ttl_ms = configured_ci_lease_ttl_ms();
        // Strictly acquire the exclusive Chubby lease BEFORE mutating `_ci/Run` so an exiting
        // previous `drive_run` can NEVER release the lease out from under a newly-retried run!
        let mut acquired = None;
        for attempt in 0..5u32 {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(150)).await;
            }
            if let Some(l) = self.acquire_run_lease(repo, run_id, ttl_ms).await? {
                acquired = Some(l);
                break;
            }
        }
        let lease = acquired.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::AddrInUse,
                format!("CI run {repo}/{run_id} is currently active; retry once finished"),
            )
        })?;

        // Do NOT release `lease` on `InvalidateAndRetry` or `invalidate_hashes` error/timeout:
        // the mutation may already have committed in the DO shard, so letting TTL expire lets
        // `recover_expired_runs` finish the run (or release if the mutation never committed).
        let reply: InvalidateReply = self
            .call_do_cbor(
                &Self::run_key(repo, run_id),
                &CiRunCall::InvalidateAndRetry {
                    node_ids: req.node_ids,
                    all: req.all,
                    fence_token: lease.fence_token,
                },
            )
            .await?;
        if reply.state.lease_fence_token != lease.fence_token {
            return Err(io::Error::other(format!(
                "CI run {repo}/{run_id} invalidate_and_retry superseded by newer lease fence {}",
                reply.state.lease_fence_token
            )));
        }
        let invalidated_hashes = self.nix_cache.invalidate_hashes(&reply.hashes).await?;
        let _ = self
            .call_do_unit(
                &Self::repo_key(repo),
                &CiRepoCall::UpsertSummary {
                    summary: reply.state.summary(),
                },
            )
            .await;

        let ctrl = self.clone();
        let repo_s = repo.to_string();
        let run_s = run_id.to_string();
        tokio::spawn(async move {
            ctrl.drive_run(repo_s, run_s, creds, lease).await;
        });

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

    fn placement_for_ci_job(
        &self,
        target_system: Option<&str>,
        local_only: bool,
    ) -> BTreeMap<String, String> {
        let mut placement = BTreeMap::new();
        if local_only {
            if !self.local_api_addr.is_empty() {
                placement.insert("_api_addr".into(), self.local_api_addr.clone());
            }
            return placement;
        }
        let workers = (self.list_workers)();
        if let Some(sys) = target_system {
            if workers.iter().any(|w| w.system == sys && w.is_ci_role) {
                placement.insert("system".into(), sys.to_string());
                placement.insert("role".into(), "ci".into());
            } else if workers.iter().any(|w| w.system == sys) {
                placement.insert("system".into(), sys.to_string());
            }
        } else if workers.iter().any(|w| w.is_ci_role) {
            placement.insert("role".into(), "ci".into());
        }
        placement
    }

    fn job_api_addrs(&self) -> Vec<String> {
        let mut addrs = Vec::new();
        if !self.local_api_addr.is_empty() {
            addrs.push(self.local_api_addr.clone());
        }
        addrs.extend(self.peer_api_addrs());
        addrs
    }

    /// Submit an isolated cgroup-bounded Alakir `JobSpec` (`alakir _ci-exec <input_digest>`),
    /// await its completion via Core Raft `ClusterState.jobs`, and load its [`CiExecResult`]
    /// from CAS via `_ci/Run`'s `job_outputs`.
    #[allow(clippy::too_many_arguments)]
    async fn submit_and_await_ci_job(
        &self,
        repo: &str,
        run_id: &str,
        job_name: String,
        req: &CiExecRequest,
        target_system: Option<&str>,
        local_only: bool,
        installation_id: Option<u64>,
        lease_lost: &AtomicBool,
    ) -> io::Result<CiExecResult> {
        let req_bytes = serde_json::to_vec(req)
            .map_err(|e| io::Error::other(format!("encode CiExecRequest: {e}")))?;
        let input_digest = self.cas.put(&req_bytes).await?;

        let exe_path = std::env::current_exe()
            .ok()
            .and_then(|p| p.to_str().map(String::from))
            .unwrap_or_else(|| resolve_bin("alakir").to_string_lossy().into_owned());
        let run_key_id = format!("{repo}/{run_id}");
        let mut env = BTreeMap::new();
        env.insert("ALAKIR_CI_JOB".into(), "1".into());
        env.insert("ALAKIR_CI_INPUT_DIGEST".into(), input_digest.0.clone());
        env.insert("ALAKIR_CI_JOB_NAME".into(), job_name.clone());
        env.insert("ALAKIR_CI_RUN_KEY_ID".into(), run_key_id);
        if let Some(inst_id) = installation_id {
            env.insert("ALAKIR_CI_INSTALLATION_ID".into(), inst_id.to_string());
        }
        let spec = JobSpec {
            name: job_name.clone(),
            store_path: StorePath(String::new()),
            exec: vec![exe_path, "_ci-exec".into(), input_digest.0],
            resources: configured_ci_job_resources(),
            env,
            secrets: Vec::new(),
            secret_env: BTreeMap::new(),
            databases: Vec::new(),
            placement: self.placement_for_ci_job(target_system, local_only),
            max_retries: 2,
            capabilities: Some(ci_job_capabilities()),
        };

        let mut tracked_job_id: Option<u64> = None;
        for addr in self.job_api_addrs() {
            if let Ok(st) = ApiClient::new(&addr)
                .with_token(self.api_token.clone())
                .get::<StateResponse>("/v1/state")
                .await
                && let Some((jid, _)) = st.state.jobs.iter().rev().find(|(_, j)| {
                    j.spec.name == job_name && !matches!(j.status, JobStatus::Failed(_))
                })
            {
                tracked_job_id = Some(jid.0);
                break;
            }
        }
        if tracked_job_id.is_none() {
            let mut last_err = String::new();
            for addr in self.job_api_addrs() {
                match ApiClient::new(&addr)
                    .with_token(self.api_token.clone())
                    .post::<_, serde_json::Value>("/v1/jobs", &spec)
                    .await
                {
                    Ok(r) => {
                        tracked_job_id = r.get("job_run_id").and_then(|v| v.as_u64());
                        break;
                    }
                    Err(e) => last_err = e.to_string(),
                }
            }
            if tracked_job_id.is_none() && !last_err.is_empty() {
                // Proposal may have committed on a peer before timeout; fall through to polling
                // which adopts by `job_name` or retries cleanly.
            }
        }

        let timeout_secs = std::env::var("ALAKIR_CI_WORKER_TIMEOUT_SECS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(30 * 60);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(timeout_secs);
        let mut last_submit = tokio::time::Instant::now();
        let mut resubmit_count = 0u32;

        loop {
            if lease_lost.load(Ordering::Acquire) {
                return Err(io::Error::new(
                    io::ErrorKind::Interrupted,
                    "CI run lease lost while awaiting job",
                ));
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!("CI job `{job_name}` timed out"),
                ));
            }
            // Fast path: if `_ci/Run` already has `job_outputs[job_name]` committed, we can load
            // the CAS result immediately (also resilient if `MAX_TERMINAL_JOBS` pruned the JobRun!).
            if let Ok(Some(cur_run)) = self.get_run(repo, run_id).await
                && let Some(digest) = cur_run.job_outputs.get(&job_name)
                && let Ok(bytes) = self.cas.get(digest).await
                && let Ok(parsed) = serde_json::from_slice::<CiExecResult>(&bytes)
            {
                return Ok(parsed);
            }

            let mut state_snap: Option<StateResponse> = None;
            for addr in self.job_api_addrs() {
                if let Ok(st) = ApiClient::new(&addr)
                    .with_token(self.api_token.clone())
                    .get::<StateResponse>("/v1/state")
                    .await
                {
                    state_snap = Some(st);
                    break;
                }
            }

            if let Some(st) = state_snap {
                if tracked_job_id.is_none()
                    && let Some((jid, _)) = st
                        .state
                        .jobs
                        .iter()
                        .rev()
                        .find(|(_, j)| j.spec.name == job_name)
                {
                    tracked_job_id = Some(jid.0);
                }
                if let Some(job_id) = tracked_job_id
                    && let Some(job) = st.state.jobs.get(&JobRunId(job_id))
                {
                    match &job.status {
                        JobStatus::Succeeded => {
                            // `RecordJobOutput` committed before exit 0; retry brief DO read.
                            for _ in 0..8u32 {
                                if let Ok(Some(cur_run)) = self.get_run(repo, run_id).await
                                    && let Some(digest) = cur_run.job_outputs.get(&job_name)
                                {
                                    let bytes = self.cas.get(digest).await?;
                                    return serde_json::from_slice::<CiExecResult>(&bytes).map_err(
                                        |e| {
                                            io::Error::new(
                                                io::ErrorKind::InvalidData,
                                                format!("decode CiExecResult: {e}"),
                                            )
                                        },
                                    );
                                }
                                tokio::time::sleep(Duration::from_millis(100)).await;
                            }
                            return Err(io::Error::other(format!(
                                "CI job `{job_name}` succeeded without recording CAS output"
                            )));
                        }
                        JobStatus::Failed(reason) => {
                            return Err(io::Error::other(format!(
                                "CI job `{job_name}` failed: {reason}"
                            )));
                        }
                        JobStatus::Pending | JobStatus::Running { .. } => {}
                    }
                }
            }

            if tracked_job_id.is_none() && last_submit.elapsed() >= Duration::from_secs(2) {
                if resubmit_count >= 5 {
                    return Err(io::Error::other(format!(
                        "CI job `{job_name}` never appeared in cluster state after retries"
                    )));
                }
                resubmit_count += 1;
                last_submit = tokio::time::Instant::now();
                for addr in self.job_api_addrs() {
                    if let Ok(r) = ApiClient::new(&addr)
                        .with_token(self.api_token.clone())
                        .post::<_, serde_json::Value>("/v1/jobs", &spec)
                        .await
                        && let Some(jid) = r.get("job_run_id").and_then(|v| v.as_u64())
                    {
                        tracked_job_id = Some(jid);
                        break;
                    }
                }
            }

            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Sync per-target & per-effect GitHub Check Runs when GitHub App creds + git_rev are present.
    async fn sync_check_runs(&self, run: &CiRunState, creds: &GitHubCreds) {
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

    /// Dispatch an impure post-build CD effect as an Alakir one-shot `JobRun` with `ALAKIR_CI_OUT_*`
    /// and `secret_env`, wait until completion, and archive execution logs in S3 CAS.
    async fn execute_impure_effect(
        &self,
        run: &CiRunState,
        node: &CiDagNode,
        run_key: &ObjectKey,
        fence_token: u64,
    ) -> io::Result<WorkerRealiseResponse> {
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
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "execute_impure_effect called on PureNix node",
            ));
        };

        let Some(resolved_store_path) = resolve_effect_store_path(run, raw_store_path) else {
            let msg = format!(
                "effect `{name}` could not resolve store_path `{raw_store_path}` from pure outputs"
            );
            let digest = self.cas.put(msg.as_bytes()).await.ok();
            return Ok(WorkerRealiseResponse {
                succeeded: false,
                log_digest: digest,
                error: Some(msg),
                built_outputs: Vec::new(),
                job_run_id: None,
            });
        };

        let env = build_effect_env(run, node);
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
            run.repo.replace(['/', '.'], "-"),
            run.run_id,
            name.replace(['/', '.'], "-"),
            node.attempts
        );
        let spec = JobSpec {
            name: job_name.clone(),
            store_path: StorePath(resolved_store_path.clone()),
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

        let client = ApiClient::new(&self.local_api_addr).with_token(self.api_token.clone());
        let job_prefix = format!(
            "ci-{}-{}-{}-a",
            run.repo.replace(['/', '.'], "-"),
            run.run_id,
            name.replace(['/', '.'], "-"),
        );
        // Idempotent recovery: if an earlier coordinator already submitted a `JobRun` for this
        // `(repo, run_id, effect)` that succeeded or is still active, adopt it instead of
        // launching a duplicate impure deployment!
        let mut tracked_job_id: Option<u64> =
            if let Ok(st) = client.get::<StateResponse>("/v1/state").await {
                st.state
                    .jobs
                    .iter()
                    .rev()
                    .find(|(_, j)| {
                        j.spec.name.starts_with(&job_prefix)
                            && !matches!(j.status, JobStatus::Failed(_))
                    })
                    .map(|(jid, _)| jid.0)
            } else {
                None
            };
        if tracked_job_id.is_none() {
            let submitted: serde_json::Value = match client.post("/v1/jobs", &spec).await {
                Ok(r) => r,
                Err(e) => {
                    let msg = format!("submit impure effect job `{job_name}` failed: {e}");
                    let digest = self.cas.put(msg.as_bytes()).await.ok();
                    return Ok(WorkerRealiseResponse {
                        succeeded: false,
                        log_digest: digest,
                        error: Some(msg),
                        built_outputs: Vec::new(),
                        job_run_id: None,
                    });
                }
            };
            tracked_job_id = submitted.get("job_run_id").and_then(|v| v.as_u64());
        }
        if let Some(job_id) = tracked_job_id {
            let _ = self
                .call_do_unit(
                    run_key,
                    &CiRunCall::SetEffectJobRunId {
                        node_id: node.id.clone(),
                        job_run_id: job_id,
                        fence_token,
                    },
                )
                .await;
        }

        let mut log_buf = format!(
            "[alakir-ci] dispatched impure effect `{name}` ({job_name})\n\
             [alakir-ci] store_path={resolved_store_path} exec={exec:?}\n"
        );

        let deadline = tokio::time::Instant::now() + Duration::from_secs(30 * 60);
        let mut last_submit = tokio::time::Instant::now();
        let mut resubmit_count = 0u32;
        let (succeeded, err_opt) = loop {
            if tokio::time::Instant::now() >= deadline {
                break (false, Some(format!("effect job `{job_name}` timed out")));
            }
            if let Ok(st) = client.get::<StateResponse>("/v1/state").await {
                if tracked_job_id.is_none()
                    && let Some((jid, _)) = st
                        .state
                        .jobs
                        .iter()
                        .rev()
                        .find(|(_, j)| j.spec.name == job_name)
                {
                    tracked_job_id = Some(jid.0);
                    let _ = self
                        .call_do_unit(
                            run_key,
                            &CiRunCall::SetEffectJobRunId {
                                node_id: node.id.clone(),
                                job_run_id: jid.0,
                                fence_token,
                            },
                        )
                        .await;
                }
                if let Some(job_id) = tracked_job_id
                    && let Some(job) = st.state.jobs.get(&JobRunId(job_id))
                {
                    match &job.status {
                        JobStatus::Succeeded => {
                            log_buf.push_str(&format!("[alakir-ci] JobRun #{job_id} succeeded\n"));
                            break (true, None);
                        }
                        JobStatus::Failed(reason) => {
                            log_buf.push_str(&format!(
                                "[alakir-ci] JobRun #{job_id} failed: {reason}\n"
                            ));
                            break (false, Some(reason.clone()));
                        }
                        JobStatus::Pending | JobStatus::Running { .. } => {}
                    }
                }
            }
            // If a forwarded `POST /v1/jobs` was dropped by a transient partition before appearing
            // in Raft state, re-submit cleanly after 2s (up to 4 attempts) instead of stalling!
            if tracked_job_id.is_none() && last_submit.elapsed() >= Duration::from_secs(2) {
                if resubmit_count >= 4 {
                    break (
                        false,
                        Some(format!(
                            "effect job `{job_name}` never appeared in cluster state after retries"
                        )),
                    );
                }
                resubmit_count += 1;
                last_submit = tokio::time::Instant::now();
                if let Ok(r) = client.post::<_, serde_json::Value>("/v1/jobs", &spec).await
                    && let Some(jid) = r.get("job_run_id").and_then(|v| v.as_u64())
                {
                    tracked_job_id = Some(jid);
                }
            }
            tokio::time::sleep(Duration::from_millis(150)).await;
        };

        // Best-effort capture of the JobRun's runtime logs into CAS alongside our summary header.
        if let Ok(raw_logs) = client
            .get::<serde_json::Value>(&format!("/v1/logs/job:{job_name}"))
            .await
            && let Some(text) = raw_logs.get("logs").and_then(|v| v.as_str())
            && !text.is_empty()
        {
            log_buf.push_str(text);
        }
        let log_digest = self.cas.put(log_buf.as_bytes()).await.ok();
        Ok(WorkerRealiseResponse {
            succeeded,
            log_digest,
            error: err_opt,
            built_outputs: Vec::new(),
            job_run_id: tracked_job_id,
        })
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

    async fn drive_run(
        self: Arc<Self>,
        repo: String,
        run_id: String,
        creds: GitHubCreds,
        lease: CiRunLease,
    ) {
        struct DriveGuard {
            ctrl: Arc<CiController>,
            id: String,
            fence_token: u64,
        }
        impl Drop for DriveGuard {
            fn drop(&mut self) {
                let mut map = self.ctrl.active_drives.lock().unwrap();
                if map.get(&self.id).copied() == Some(self.fence_token) {
                    map.remove(&self.id);
                }
            }
        }
        let drive_id = format!("{repo}/{run_id}");
        {
            let mut map = self.active_drives.lock().unwrap();
            if let Some(&prev) = map.get(&drive_id)
                && prev >= lease.fence_token
            {
                return;
            }
            map.insert(drive_id.clone(), lease.fence_token);
        }
        let _guard = DriveGuard {
            ctrl: self.clone(),
            id: drive_id,
            fence_token: lease.fence_token,
        };

        // Keep our Chubby lease alive while `drive_run` executes (stops automatically on drop).
        let (stop_renew_tx, mut stop_renew_rx) = tokio::sync::oneshot::channel::<()>();
        let lease_lost = Arc::new(AtomicBool::new(false));
        {
            let ctrl = self.clone();
            let l = lease.clone();
            let lost = lease_lost.clone();
            let renew_every = Duration::from_millis((lease.ttl_ms / 3).clamp(300, 5_000));
            let initial_delay = renew_every.saturating_sub(l.acquired_at.elapsed());
            tokio::spawn(async move {
                let start = tokio::time::Instant::now() + initial_delay;
                let mut iv = tokio::time::interval_at(start, renew_every);
                iv.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    tokio::select! {
                        _ = &mut stop_renew_rx => break,
                        _ = iv.tick() => {
                            if matches!(ctrl.renew_run_lease(&l).await, Ok(false)) {
                                lost.store(true, Ordering::Release);
                                break;
                            }
                        }
                    }
                }
            });
        }

        let run_key = Self::run_key(&repo, &run_id);
        let repo_key = Self::repo_key(&repo);

        // Phase 1: Evaluate flake into DAG if still in `Evaluating` state.
        let mut run = match self.get_run(&repo, &run_id).await {
            Ok(Some(r)) => r,
            Ok(None) => {
                // Never release the lease on a plain `Ok(None)` view without fencing/tombstoning.
                if let Ok(tomb) = self
                    .call_do_cbor::<_, CiRunState>(
                        &run_key,
                        &CiRunCall::FenceOrTombstone {
                            repo: repo.clone(),
                            run_id: run_id.clone(),
                            fence_token: lease.fence_token,
                        },
                    )
                    .await
                {
                    if tomb.status.is_terminal() {
                        drop(stop_renew_tx);
                        if !lease_lost.load(Ordering::Acquire) {
                            self.release_run_lease(&lease).await;
                        }
                        return;
                    }
                    tomb
                } else {
                    drop(stop_renew_tx);
                    return;
                }
            }
            Err(_) => {
                // Transient DO shard error: keep lease in Raft so TTL expiry retries cleanly.
                drop(stop_renew_tx);
                return;
            }
        };
        let local_only_flake = run.flake_ref.starts_with("path:") || run.flake_ref.starts_with('/');
        if run.status == CiRunStatus::Evaluating {
            let allowed_systems: Vec<String> = if run.requested_attrs.is_empty() {
                let mut avail: BTreeSet<String> = (self.list_workers)()
                    .into_iter()
                    .map(|w| w.system)
                    .collect();
                if avail.is_empty() {
                    avail.insert(host_nix_system().to_string());
                }
                avail.into_iter().collect()
            } else {
                Vec::new()
            };
            let eval_job_name = format!(
                "ci-eval-{}-{}-f{}",
                repo.replace(['/', '.'], "-"),
                run_id,
                lease.fence_token
            );
            let eval_req = CiExecRequest::EvalFlake {
                flake_ref: run.flake_ref.clone(),
                requested_attrs: run.requested_attrs.clone(),
                allowed_systems,
                requested_effects: run.requested_effects.clone(),
                git_ref: run.git_ref.clone(),
                no_cache: run.no_cache,
            };
            match self
                .submit_and_await_ci_job(
                    &repo,
                    &run_id,
                    eval_job_name,
                    &eval_req,
                    None,
                    local_only_flake,
                    run.installation_id.or(creds.default_installation_id),
                    &lease_lost,
                )
                .await
            {
                Ok(CiExecResult::EvalFlake {
                    succeeded: true,
                    nodes: dag,
                    eval_log_digest,
                    ..
                }) => {
                    if lease_lost.load(Ordering::Acquire) {
                        drop(stop_renew_tx);
                        return;
                    }
                    let mut applied = None;
                    for attempt in 0..4 {
                        match self
                            .call_do_cbor::<_, CiRunState>(
                                &run_key,
                                &CiRunCall::ApplyEval {
                                    nodes: dag.clone(),
                                    eval_log_digest: eval_log_digest.clone(),
                                    fence_token: lease.fence_token,
                                },
                            )
                            .await
                        {
                            Ok(updated) => {
                                applied = Some(updated);
                                break;
                            }
                            Err(_) if attempt < 3 => {
                                tokio::time::sleep(Duration::from_millis(250)).await;
                            }
                            Err(_) => break,
                        }
                    }
                    let Some(updated) = applied else {
                        return;
                    };
                    run = updated;
                    let _ = self
                        .call_do_unit(
                            &repo_key,
                            &CiRepoCall::UpsertSummary {
                                summary: run.summary(),
                            },
                        )
                        .await;
                    self.sync_check_runs(&run, &creds).await;
                    if let Ok(Some(refreshed)) = self.get_run(&repo, &run_id).await {
                        run = refreshed;
                    }
                }
                Ok(CiExecResult::EvalFlake {
                    succeeded: false,
                    eval_log_digest,
                    error,
                    ..
                }) => {
                    let msg = error.unwrap_or_else(|| "flake evaluation failed".into());
                    let log_digest = match eval_log_digest {
                        Some(d) => Some(d),
                        None => self.cas.put(msg.as_bytes()).await.ok(),
                    };
                    if lease_lost.load(Ordering::Acquire) {
                        drop(stop_renew_tx);
                        return;
                    }
                    let mut failed = None;
                    for attempt in 0..4 {
                        match self
                            .call_do_cbor::<_, CiRunState>(
                                &run_key,
                                &CiRunCall::FailEval {
                                    error: msg.clone(),
                                    eval_log_digest: log_digest.clone(),
                                    fence_token: lease.fence_token,
                                },
                            )
                            .await
                        {
                            Ok(updated) => {
                                failed = Some(updated);
                                break;
                            }
                            Err(_) if attempt < 3 => {
                                tokio::time::sleep(Duration::from_millis(250)).await;
                            }
                            Err(_) => break,
                        }
                    }
                    let Some(updated) = failed else {
                        drop(stop_renew_tx);
                        return;
                    };
                    run = updated;
                }
                Ok(CiExecResult::RealiseDrv { .. }) => {
                    drop(stop_renew_tx);
                    return;
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {
                    drop(stop_renew_tx);
                    return;
                }
                Err(e) => {
                    let msg = e.to_string();
                    let log_digest = self.cas.put(msg.as_bytes()).await.ok();
                    if lease_lost.load(Ordering::Acquire) {
                        drop(stop_renew_tx);
                        return;
                    }
                    let mut failed = None;
                    for attempt in 0..4 {
                        match self
                            .call_do_cbor::<_, CiRunState>(
                                &run_key,
                                &CiRunCall::FailEval {
                                    error: msg.clone(),
                                    eval_log_digest: log_digest.clone(),
                                    fence_token: lease.fence_token,
                                },
                            )
                            .await
                        {
                            Ok(updated) => {
                                failed = Some(updated);
                                break;
                            }
                            Err(_) if attempt < 3 => {
                                tokio::time::sleep(Duration::from_millis(250)).await;
                            }
                            Err(_) => break,
                        }
                    }
                    let Some(updated) = failed else {
                        // Transient DO error: keep lease so TTL expiry retries cleanly.
                        drop(stop_renew_tx);
                        return;
                    };
                    run = updated;
                }
            }
        } else {
            // Sync re-queued nodes (e.g. after `/invalidate` or GitHub "Re-run") before driving.
            self.sync_check_runs(&run, &creds).await;
            if let Ok(Some(refreshed)) = self.get_run(&repo, &run_id).await {
                run = refreshed;
            }
        }

        // Phase 2: Wave-by-wave parallel DAG execution via isolated Alakir `JobRun`s until terminal.
        let cache_pubkey = self.nix_cache.public_key_string();
        let inst_id = run.installation_id.or(creds.default_installation_id);

        while run.status == CiRunStatus::Running && !lease_lost.load(Ordering::Acquire) {
            let runnable: Vec<CiDagNode> = run.runnable_nodes().into_iter().cloned().collect();
            if runnable.is_empty() {
                break;
            }
            let run_snapshot = run.clone();
            let mut handles = Vec::new();
            let mut deferred_lease_names: Vec<String> = Vec::new();
            let mut progressed_cached = false;

            for node in runnable {
                // Hash-level Chubby lease (`ci/drv/<out_hash>`) for PureNix nodes:
                // - Fast cache hit first if another concurrent CI run already populated `/nix-cache`.
                // - Non-blocking acquire: winner builds + pushes + releases; loser immediately
                //   skips the contested hash and steals other unleased runnable nodes in parallel!
                let drv_lease: Option<CiRunLease> = match &node.kind {
                    CiNodeKind::PureNix { output_hashes, .. } => {
                        if !node.force_rebuild
                            && !output_hashes.is_empty()
                            && self
                                .nix_cache
                                .missing_hashes(output_hashes)
                                .await
                                .ok()
                                .is_some_and(|m| m.is_empty())
                            && let Ok(updated) = self
                                .call_do_cbor::<_, CiRunState>(
                                    &run_key,
                                    &CiRunCall::MarkNodeCached {
                                        node_id: node.id.clone(),
                                        fence_token: lease.fence_token,
                                    },
                                )
                                .await
                        {
                            let _ = self
                                .call_do_unit(
                                    &repo_key,
                                    &CiRepoCall::UpsertSummary {
                                        summary: updated.summary(),
                                    },
                                )
                                .await;
                            progressed_cached = true;
                            continue;
                        }
                        if let Some(primary_hash) = output_hashes.iter().min() {
                            match self
                                .acquire_drv_lease(primary_hash, &repo, &run_id, lease.ttl_ms)
                                .await
                            {
                                Ok(Some(dl)) => {
                                    // Double-check cache right after winning the hash lease to
                                    // catch a peer that pushed & released 1ms before we won.
                                    if !node.force_rebuild
                                        && self
                                            .nix_cache
                                            .missing_hashes(output_hashes)
                                            .await
                                            .ok()
                                            .is_some_and(|m| m.is_empty())
                                    {
                                        self.release_run_lease(&dl).await;
                                        if let Ok(updated) = self
                                            .call_do_cbor::<_, CiRunState>(
                                                &run_key,
                                                &CiRunCall::MarkNodeCached {
                                                    node_id: node.id.clone(),
                                                    fence_token: lease.fence_token,
                                                },
                                            )
                                            .await
                                        {
                                            let _ = self
                                                .call_do_unit(
                                                    &repo_key,
                                                    &CiRepoCall::UpsertSummary {
                                                        summary: updated.summary(),
                                                    },
                                                )
                                                .await;
                                            progressed_cached = true;
                                            continue;
                                        }
                                    }
                                    Some(dl)
                                }
                                Ok(None) | Err(_) => {
                                    deferred_lease_names.push(ci_drv_lease_name(primary_hash));
                                    continue;
                                }
                            }
                        } else {
                            None
                        }
                    }
                    CiNodeKind::ImpureEffect { .. } => None,
                };

                let claimed: bool = self
                    .call_do_cbor(
                        &run_key,
                        &CiRunCall::ClaimNode {
                            node_id: node.id.clone(),
                            worker_node: self.local_node_id,
                            fence_token: lease.fence_token,
                        },
                    )
                    .await
                    .unwrap_or(false);
                if !claimed {
                    if let Some(dl) = drv_lease {
                        self.release_run_lease(&dl).await;
                    }
                    continue;
                }
                let ctrl = self.clone();
                let r_key = run_key.clone();
                let rp_key = repo_key.clone();
                let c_pub = cache_pubkey.clone();
                let snap = run_snapshot.clone();
                let repo_s = repo.clone();
                let run_id_s = run_id.clone();
                let fence_token = lease.fence_token;
                let lost_flag = lease_lost.clone();
                handles.push(tokio::spawn(async move {
                    // Keep the hash-level `ci/drv/<out_hash>` lease renewed while building.
                    let drv_stop_tx = drv_lease.as_ref().map(|dl| {
                        let (tx, mut rx) = tokio::sync::oneshot::channel::<()>();
                        let c = ctrl.clone();
                        let dl_clone = dl.clone();
                        let every = Duration::from_millis((dl.ttl_ms / 3).clamp(300, 5_000));
                        tokio::spawn(async move {
                            let start = tokio::time::Instant::now()
                                + every.saturating_sub(dl_clone.acquired_at.elapsed());
                            let mut iv = tokio::time::interval_at(start, every);
                            iv.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                            loop {
                                tokio::select! {
                                    _ = &mut rx => break,
                                    _ = iv.tick() => {
                                        if matches!(c.renew_run_lease(&dl_clone).await, Ok(false)) {
                                            break;
                                        }
                                    }
                                }
                            }
                        });
                        tx
                    });

                    let resp = match &node.kind {
                        CiNodeKind::PureNix {
                            drv_path,
                            system,
                            output_paths,
                            attr,
                            ..
                        } => {
                            let eval_attr = attr.clone().or_else(|| {
                                snap.nodes.values().find_map(|other| {
                                    if other.deps.contains(&node.id)
                                        && let CiNodeKind::PureNix { attr: Some(a), .. } =
                                            &other.kind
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
                            let drv_job_name = format!(
                                "ci-drv-{}-{}-{}-a{}",
                                repo_s.replace(['/', '.'], "-"),
                                run_id_s,
                                node_slug,
                                node.attempts.saturating_add(1)
                            );
                            let exec_req = CiExecRequest::RealiseDrv {
                                drv_path: drv_path.clone(),
                                system: system.clone(),
                                output_paths: output_paths.clone(),
                                force_rebuild: node.force_rebuild,
                                cache_pubkey: c_pub,
                                eval_flake_ref: if !local_only_flake {
                                    Some(snap.flake_ref.clone())
                                } else {
                                    None
                                },
                                eval_attr: if !local_only_flake { eval_attr } else { None },
                            };
                            match ctrl
                                .submit_and_await_ci_job(
                                    &repo_s,
                                    &run_id_s,
                                    drv_job_name,
                                    &exec_req,
                                    Some(system.as_str()),
                                    local_only_flake,
                                    inst_id,
                                    &lost_flag,
                                )
                                .await
                            {
                                Ok(CiExecResult::RealiseDrv {
                                    succeeded,
                                    log_digest,
                                    error,
                                    built_outputs,
                                }) => Ok(WorkerRealiseResponse {
                                    succeeded,
                                    log_digest,
                                    error,
                                    built_outputs,
                                    job_run_id: None,
                                }),
                                Ok(CiExecResult::EvalFlake { .. }) => {
                                    Err(io::Error::other("unexpected EvalFlake result for drv job"))
                                }
                                Err(e) => Err(e),
                            }
                        }
                        CiNodeKind::ImpureEffect { .. } => {
                            ctrl.execute_impure_effect(&snap, &node, &r_key, fence_token)
                                .await
                        }
                    };
                    // Release hash-level `ci/drv/<out_hash>` lease immediately now that the
                    // build finished (and `/nix-cache` is populated on success) so waiting runs
                    // wake up via the local leases watch channel with an instant cache hit!
                    drop(drv_stop_tx);
                    if let Some(dl) = drv_lease {
                        ctrl.release_run_lease(&dl).await;
                    }
                    if lost_flag.load(Ordering::Acquire) {
                        return;
                    }
                    let (succeeded, log_digest, error, job_run_id) = match resp {
                        Ok(r) => (r.succeeded, r.log_digest, r.error, r.job_run_id),
                        Err(e) if e.kind() == io::ErrorKind::Interrupted => return,
                        Err(e) if node.attempts < 2 => {
                            // Transient cluster/job error -> release node back to `Queued`
                            // so the next wave retries cleanly!
                            let _ = ctrl
                                .call_do_cbor::<_, bool>(
                                    &r_key,
                                    &CiRunCall::ReleaseNode {
                                        node_id: node.id,
                                        fence_token,
                                    },
                                )
                                .await;
                            let _ = e;
                            return;
                        }
                        Err(e) => (
                            false,
                            None,
                            Some(format!("worker realise error: {e}")),
                            None,
                        ),
                    };
                    // Retry CompleteNode briefly so a transient DO leader failover doesn't drop completion.
                    let mut updated_run = None;
                    for attempt in 0..4u32 {
                        if attempt > 0 {
                            tokio::time::sleep(Duration::from_millis(250)).await;
                        }
                        if let Ok(updated) = ctrl
                            .call_do_cbor::<_, CiRunState>(
                                &r_key,
                                &CiRunCall::CompleteNode {
                                    node_id: node.id.clone(),
                                    succeeded,
                                    log_digest: log_digest.clone(),
                                    error: error.clone(),
                                    job_run_id,
                                    fence_token,
                                },
                            )
                            .await
                        {
                            updated_run = Some(updated);
                            break;
                        }
                    }
                    if let Some(updated) = updated_run {
                        let _ = ctrl
                            .call_do_unit(
                                &rp_key,
                                &CiRepoCall::UpsertSummary {
                                    summary: updated.summary(),
                                },
                            )
                            .await;
                    }
                }));
            }
            if handles.is_empty() {
                if !progressed_cached && !deferred_lease_names.is_empty() {
                    self.wait_for_any_drv_lease_free(&deferred_lease_names, &lease_lost)
                        .await;
                } else if !progressed_cached {
                    break;
                }
            } else {
                // Mark newly-claimed wave nodes as `in_progress` in GitHub Check Runs while executing!
                if let Ok(Some(mid)) = self.get_run(&repo, &run_id).await {
                    self.sync_check_runs(&mid, &creds).await;
                }
                for h in handles {
                    let _ = h.await;
                }
            }
            let mut refreshed = None;
            for attempt in 0..4u32 {
                if attempt > 0 {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                }
                if let Ok(Some(st)) = self.get_run(&repo, &run_id).await {
                    refreshed = Some(st);
                    break;
                }
            }
            let Some(refreshed) = refreshed else {
                break;
            };
            self.sync_check_runs(&refreshed, &creds).await;
            let refreshed2 = self
                .get_run(&repo, &run_id)
                .await
                .ok()
                .flatten()
                .unwrap_or(refreshed);
            run = refreshed2;
        }

        drop(stop_renew_tx);
        // Only release the Chubby lease once the run is confirmed terminal (and `_ci/Repo`
        // summary is synced). On transient early exit, leave the lease to expire for recovery!
        if run.status.is_terminal()
            && !lease_lost.load(Ordering::Acquire)
            && run.lease_fence_token <= lease.fence_token
        {
            let _ = self
                .call_do_unit(
                    &repo_key,
                    &CiRepoCall::UpsertSummary {
                        summary: run.summary(),
                    },
                )
                .await;
            self.release_run_lease(&lease).await;
        }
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
    fn test_ci_run_lease_name_roundtrip() {
        let name = ci_run_lease_name("kinoko-sh/alakir", "run-42");
        assert_eq!(name, "ci/run/kinoko-sh/alakir/run-42");
        assert_eq!(
            parse_ci_run_lease(&name),
            Some(("kinoko-sh/alakir".into(), "run-42".into()))
        );
        assert_eq!(parse_ci_run_lease("pg/app/main/primary"), None);
        assert_eq!(parse_ci_run_lease("ci/run/"), None);
        assert_eq!(parse_ci_run_lease("ci/run/onlyone"), None);
        assert_eq!(parse_ci_run_lease("ci/run/repo/"), None);
    }

    #[test]
    fn test_fence_or_tombstone_blocks_late_init_and_stale_invalidate() {
        let actor = CiNativeActor;
        let call = |state: Vec<u8>, req: &CiRunCall, now_ms: u64| -> (Vec<u8>, Vec<u8>) {
            let out = actor
                .step(&StepInput {
                    class: CI_CLASS_RUN.into(),
                    state,
                    msg: Msg::Call {
                        call_id: 1,
                        from: None,
                        payload: encode_cbor(req).unwrap(),
                    },
                    ctx: alakir_sdk::StepContext {
                        now_ms,
                        ..Default::default()
                    },
                })
                .unwrap();
            let reply = out
                .cmds
                .into_iter()
                .find_map(|c| match c {
                    Cmd::ReplyCall { payload, .. } => Some(payload),
                    _ => None,
                })
                .unwrap();
            (out.state, reply)
        };

        // Case 1: Recovery tombstones an absent run at fence 10 before a delayed InitRun (fence 8) arrives.
        let (state1, reply1) = call(
            Vec::new(),
            &CiRunCall::FenceOrTombstone {
                repo: "acme/app".into(),
                run_id: "run-1".into(),
                fence_token: 10,
            },
            1_000,
        );
        let tomb: CiRunState = ciborium::from_reader(reply1.as_slice()).unwrap();
        assert_eq!(tomb.status, CiRunStatus::Cancelled);
        assert_eq!(tomb.lease_fence_token, 10);

        let mut late_init = CiRunState::new(
            "run-1".into(),
            "acme/app".into(),
            "github:acme/app".into(),
            Vec::new(),
            None,
            None,
            "manual".into(),
            false,
            900,
        );
        late_init.lease_fence_token = 8;
        let (state2, reply2) = call(
            state1,
            &CiRunCall::InitRun {
                state: Box::new(late_init),
            },
            1_100,
        );
        let after_late_init: CiRunState = ciborium::from_reader(reply2.as_slice()).unwrap();
        assert_eq!(after_late_init.status, CiRunStatus::Cancelled);
        assert_eq!(after_late_init.lease_fence_token, 10);

        // Case 2: Recovery fences an already-terminal run at fence 20 before a delayed InvalidateAndRetry (fence 15) arrives.
        let (state3, reply3) = call(
            state2,
            &CiRunCall::FenceOrTombstone {
                repo: "acme/app".into(),
                run_id: "run-1".into(),
                fence_token: 20,
            },
            2_000,
        );
        let fenced: CiRunState = ciborium::from_reader(reply3.as_slice()).unwrap();
        assert_eq!(fenced.lease_fence_token, 20);

        let (_state4, reply4) = call(
            state3,
            &CiRunCall::InvalidateAndRetry {
                node_ids: Vec::new(),
                all: true,
                fence_token: 15,
            },
            2_100,
        );
        let inv: InvalidateReply = ciborium::from_reader(reply4.as_slice()).unwrap();
        assert_eq!(inv.state.status, CiRunStatus::Cancelled);
        assert_eq!(inv.state.lease_fence_token, 20);
        assert!(inv.hashes.is_empty());

        // Case 3: RecordJobOutput stores the isolated CI Job's CAS output digest on `_ci/Run`.
        let digest = CasDigest(
            "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef".into(),
        );
        let (state5, _reply5) = call(
            _state4,
            &CiRunCall::RecordJobOutput {
                job_name: "ci-eval-acme-app-run-1-f10".into(),
                result_digest: digest.clone(),
            },
            2_200,
        );
        let decoded: CiRunState = ciborium::from_reader(state5.as_slice()).unwrap();
        assert_eq!(
            decoded.job_outputs.get("ci-eval-acme-app-run-1-f10"),
            Some(&digest)
        );
    }
}
