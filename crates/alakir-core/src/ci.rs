//! Pure, sans-IO Nix DAG CI planner and Durable Object state machines (`_ci/Repo`, `_ci/Run`).
//!
//! Zero I/O, zero clocks, zero external dependencies.
//!
//! Design highlights:
//! - **Nix `.drv` graph IS the build DAG:** Given evaluated target derivations and their
//!   recursive `inputDrvs` / output store paths, `build_ci_dag` prunes any target or subtree
//!   whose output store hashes are already cached in `/nix-cache` (unless `no_cache` is set).
//! - **Automatic maximal shared-`.drv` cut-points:** When multiple uncached targets share a
//!   common dependency (e.g. `crane` `buildDepsOnly` shared by `default`, `clippy`, `tests`,
//!   `canary`), the planner extracts only the dominating (maximal) `.drv` per shared consumer
//!   set so it builds ONCE, publishes to `/nix-cache`, and fans out all consumers in parallel
//!   without spawning hundreds of tiny jobs for 50ms source derivations.
//! - **Safe invalidation for flaky pure tests:** Failed nodes are never cached; `invalidate_and_retry`
//!   returns output store hashes to delete from `/nix-cache` and resets target nodes + downstream
//!   dependents back to `Queued`.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use crate::types::{CasDigest, NodeId};

/// Native system worker name for built-in Alakir CI DOs (parallel to `_temporal`).
pub const CI_WORKER: &str = "_ci";
/// DO class tracking per-repository run history and monotonic run IDs.
pub const CI_CLASS_REPO: &str = "Repo";
/// DO class orchestrating a single CI pipeline run DAG.
pub const CI_CLASS_RUN: &str = "Run";
/// DO class indexing known repositories (`_ci/Index/default`) without touching Core Raft.
pub const CI_CLASS_INDEX: &str = "Index";
/// Prefix for Core Raft Chubby leases deduplicating concurrent pure-Nix derivation builds
/// by output store hash (`ci/drv/<out_hash>`).
pub const CI_DRV_LEASE_PREFIX: &str = "ci/drv/";

/// Build the hash-level Chubby lease name for a Nix output store hash.
pub fn ci_drv_lease_name(out_hash: &str) -> String {
    format!("{CI_DRV_LEASE_PREFIX}{out_hash}")
}
/// Maximum recent runs retained inline in `CiRepoState` (bounds DO state size).
pub const MAX_REPO_RECENT_RUNS: usize = 50;

/// Overall lifecycle status of one CI pipeline run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum CiRunStatus {
    Evaluating,
    Running,
    Passed,
    Failed,
    Cancelled,
}

impl CiRunStatus {
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Passed | Self::Failed | Self::Cancelled)
    }
}

/// Execution status of one node in a CI DAG.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum CiNodeStatus {
    Queued,
    Cached,
    Running,
    Passed,
    Failed,
    Skipped,
    Cancelled,
}

impl CiNodeStatus {
    pub fn is_success(self) -> bool {
        matches!(self, Self::Cached | Self::Passed)
    }

    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Cached | Self::Passed | Self::Failed | Self::Skipped | Self::Cancelled
        )
    }
}

/// Target evaluated from a repository's `flake.nix` (e.g. `checks.x86_64-linux.rust-tests`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct EvaluatedTarget {
    pub attr: String,
    pub drv_path: String,
    pub system: String,
}

/// Minimal derivation graph node parsed from `nix derivation show --recursive`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct RawDerivation {
    pub system: String,
    /// Prerequisite `.drv` paths (`inputDrvs` keys).
    pub input_drvs: Vec<String>,
    /// Output name -> full `/nix/store/<hash>-<name>` path.
    pub outputs: BTreeMap<String, String>,
}

impl RawDerivation {
    /// Extract all valid 32-char Nix store hashes from `self.outputs`.
    pub fn output_hashes(&self) -> Vec<String> {
        self.outputs
            .values()
            .filter_map(|p| extract_store_hash(p).map(str::to_string))
            .collect()
    }
}

/// Extract the 32-character Nix base32 store hash from `/nix/store/<hash>-<name>`.
pub fn extract_store_hash(store_path: &str) -> Option<&str> {
    let (_, base) = store_path.rsplit_once('/')?;
    if base.len() < 34 || base.as_bytes()[32] != b'-' {
        return None;
    }
    let h = &base[..32];
    if crate::nix_cache::is_valid_store_hash(h) {
        Some(h)
    } else {
        None
    }
}

/// Human-readable short name for a `.drv` path (`/nix/store/<hash>-alakir-0.1.0.drv` -> `alakir-0.1.0`).
pub fn drv_short_name(drv_path: &str) -> String {
    let base = drv_path.rsplit('/').next().unwrap_or(drv_path);
    let stripped = base.strip_suffix(".drv").unwrap_or(base);
    if stripped.len() > 33 && stripped.as_bytes()[32] == b'-' {
        stripped[33..].to_string()
    } else {
        stripped.to_string()
    }
}

#[cfg(feature = "serde")]
fn default_effect_system() -> String {
    "x86_64-linux".to_string()
}

/// Specification for an impure post-build CD effect dispatched as an Alakir `JobRun`
/// once its pure Nix prerequisites succeed (never cached in `/nix-cache`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ImpureEffectSpec {
    pub name: String,
    /// Optional git ref filter (`"refs/heads/main"` or prefix wildcard `"refs/tags/*"`).
    /// When `None`, the effect runs on every ref.
    #[cfg_attr(feature = "serde", serde(default))]
    pub only_ref: Option<String>,
    /// Prerequisite target attrs/labels that must succeed first. Empty = ALL pure targets.
    #[cfg_attr(feature = "serde", serde(default))]
    pub needs: Vec<String>,
    /// Either a direct `/nix/store/...` path or a pure target attr name whose output provides the store path.
    pub store_path: String,
    pub exec: Vec<String>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub env: BTreeMap<String, String>,
    /// Secret bindings `ENV_VAR -> Alakir SecretName` decrypted & mounted via Alakir `JobRun`.
    #[cfg_attr(feature = "serde", serde(default))]
    pub secret_env: BTreeMap<String, String>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub placement: BTreeMap<String, String>,
    #[cfg_attr(feature = "serde", serde(default = "default_effect_system"))]
    pub system: String,
}

/// Distinguishes pure content-addressed Nix builds from impure post-build CD effects.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum CiNodeKind {
    PureNix {
        drv_path: String,
        system: String,
        output_paths: Vec<String>,
        output_hashes: Vec<String>,
        attr: Option<String>,
        is_shared_dep: bool,
    },
    ImpureEffect {
        name: String,
        store_path: String,
        exec: Vec<String>,
        #[cfg_attr(feature = "serde", serde(default))]
        env: BTreeMap<String, String>,
        #[cfg_attr(feature = "serde", serde(default))]
        secret_env: BTreeMap<String, String>,
        #[cfg_attr(feature = "serde", serde(default))]
        placement: BTreeMap<String, String>,
        system: String,
        #[cfg_attr(feature = "serde", serde(default))]
        job_run_id: Option<u64>,
    },
}

impl CiNodeKind {
    pub fn system(&self) -> &str {
        match self {
            Self::PureNix { system, .. } | Self::ImpureEffect { system, .. } => system,
        }
    }

    pub fn output_hashes(&self) -> &[String] {
        match self {
            Self::PureNix { output_hashes, .. } => output_hashes,
            Self::ImpureEffect { .. } => &[],
        }
    }

    pub fn is_impure(&self) -> bool {
        matches!(self, Self::ImpureEffect { .. })
    }
}

/// One scheduled unit of work in a CI pipeline DAG.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct CiDagNode {
    pub id: String,
    pub label: String,
    pub kind: CiNodeKind,
    /// IDs of prerequisite `CiDagNode`s that must succeed (`Cached | Passed`) before this runs.
    pub deps: Vec<String>,
    pub status: CiNodeStatus,
    pub worker_node: Option<NodeId>,
    pub attempts: u32,
    pub force_rebuild: bool,
    pub started_at_ms: Option<u64>,
    pub finished_at_ms: Option<u64>,
    /// 32-byte S3 CAS digest pointing to the full captured build log (never inline in DO state).
    pub log_digest: Option<CasDigest>,
    pub error: Option<String>,
    /// Optional GitHub Check Run ID created for this node so status updates PATCH in place.
    #[cfg_attr(feature = "serde", serde(default))]
    pub github_check_id: Option<u64>,
}

/// Pure Nix DAG planner: prunes cached subtrees and extracts maximal shared-`.drv` cut-points.
pub fn build_ci_dag(
    targets: &[EvaluatedTarget],
    drvs: &BTreeMap<String, RawDerivation>,
    cached_store_hashes: &BTreeSet<String>,
    no_cache: bool,
) -> BTreeMap<String, CiDagNode> {
    let is_drv_cached = |drv_path: &str| -> bool {
        let Some(d) = drvs.get(drv_path) else {
            return false;
        };
        let hashes = d.output_hashes();
        !hashes.is_empty() && hashes.iter().all(|h| cached_store_hashes.contains(h))
    };

    // Deduplicate targets by drv_path (preserving first attr label).
    let mut target_by_drv: BTreeMap<String, &EvaluatedTarget> = BTreeMap::new();
    for t in targets {
        target_by_drv.entry(t.drv_path.clone()).or_insert(t);
    }

    // 1. Identify which targets are immediately satisfied by cache vs need building.
    let mut cached_targets: BTreeSet<String> = BTreeSet::new();
    let mut uncached_targets: Vec<String> = Vec::new();
    for drv_path in target_by_drv.keys() {
        if !no_cache && is_drv_cached(drv_path) {
            cached_targets.insert(drv_path.clone());
        } else {
            uncached_targets.push(drv_path.clone());
        }
    }

    // 2. For each uncached target, walk uncached inputDrvs to compute consumer sets.
    //    Stop walking whenever an intermediate derivation is already cached (it won't be built!).
    let mut consumers: BTreeMap<String, BTreeSet<usize>> = BTreeMap::new();
    let mut uncached_edges: BTreeMap<String, Vec<String>> = BTreeMap::new();

    for (t_idx, root_drv) in uncached_targets.iter().enumerate() {
        let mut visited: BTreeSet<String> = BTreeSet::new();
        let mut q = VecDeque::new();
        visited.insert(root_drv.clone());
        q.push_back(root_drv.clone());

        while let Some(cur) = q.pop_front() {
            consumers.entry(cur.clone()).or_default().insert(t_idx);
            let Some(raw) = drvs.get(&cur) else {
                continue;
            };
            let mut nexts = Vec::new();
            for dep in &raw.input_drvs {
                if !drvs.contains_key(dep) {
                    continue;
                }
                // Prune already-cached intermediate derivations unless the dep itself is an
                // explicitly requested target under `no_cache`.
                let dep_is_uncached_target = uncached_targets.contains(dep);
                if !dep_is_uncached_target && is_drv_cached(dep) {
                    continue;
                }
                nexts.push(dep.clone());
                if visited.insert(dep.clone()) {
                    q.push_back(dep.clone());
                }
            }
            uncached_edges.entry(cur).or_insert(nexts);
        }
    }

    // 3. Extract maximal shared-`.drv` cut-points:
    //    A non-target derivation D is a shared cut-point iff:
    //    - It is consumed by >= 2 distinct uncached targets, AND
    //    - No parent P that depends on D has the EXACT same consumer set (dominator check!).
    //    This collapses entire shared sub-trees (e.g. vendor + 300 crates -> `alakir-deps`)
    //    into a single shared build node without fragile name heuristics!
    let mut reverse_edges: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (parent, children) in &uncached_edges {
        for child in children {
            reverse_edges
                .entry(child.clone())
                .or_default()
                .push(parent.clone());
        }
    }

    let mut cutpoints: BTreeSet<String> = BTreeSet::new();
    for drv in target_by_drv.keys() {
        cutpoints.insert(drv.clone());
    }
    for (drv, cons) in &consumers {
        if cons.len() < 2 || cutpoints.contains(drv) {
            continue;
        }
        let dominated_by_same_consumers = reverse_edges
            .get(drv)
            .is_some_and(|parents| parents.iter().any(|p| consumers.get(p) == Some(cons)));
        if !dominated_by_same_consumers {
            cutpoints.insert(drv.clone());
        }
    }

    // 4. Compute reduced DAG edges between cut-points (BFS through non-cutpoint intermediaries).
    let mut cut_deps: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for cp in &cutpoints {
        if cached_targets.contains(cp) {
            cut_deps.insert(cp.clone(), BTreeSet::new());
            continue;
        }
        let mut found = BTreeSet::new();
        let mut seen = BTreeSet::new();
        let mut q = VecDeque::new();
        if let Some(children) = uncached_edges.get(cp) {
            for c in children {
                if seen.insert(c.clone()) {
                    q.push_back(c.clone());
                }
            }
        }
        while let Some(cur) = q.pop_front() {
            if cutpoints.contains(&cur) && &cur != cp {
                found.insert(cur);
                // Don't traverse past a cutpoint: transitive edges are redundant!
                continue;
            }
            if let Some(children) = uncached_edges.get(&cur) {
                for c in children {
                    if seen.insert(c.clone()) {
                        q.push_back(c.clone());
                    }
                }
            }
        }
        cut_deps.insert(cp.clone(), found);
    }

    // 5. Materialize deterministic `CiDagNode` map.
    let node_id_for = |drv_path: &str| -> String {
        let base = drv_path.rsplit('/').next().unwrap_or(drv_path);
        format!("drv:{}", base.strip_suffix(".drv").unwrap_or(base))
    };

    let mut nodes: BTreeMap<String, CiDagNode> = BTreeMap::new();
    for cp in &cutpoints {
        let id = node_id_for(cp);
        let target_meta = target_by_drv.get(cp).copied();
        let raw = drvs.get(cp);
        let system = target_meta
            .map(|t| t.system.clone())
            .or_else(|| raw.map(|r| r.system.clone()))
            .unwrap_or_else(|| "x86_64-linux".to_string());
        let output_paths: Vec<String> = raw
            .map(|r| r.outputs.values().cloned().collect())
            .unwrap_or_default();
        let output_hashes: Vec<String> = raw.map(RawDerivation::output_hashes).unwrap_or_default();
        let is_shared_dep = target_meta.is_none();
        let label = match target_meta {
            Some(t) => t.attr.clone(),
            None => format!("deps:{}", drv_short_name(cp)),
        };
        let is_cached = cached_targets.contains(cp);
        let deps: Vec<String> = cut_deps
            .get(cp)
            .map(|s| s.iter().map(|d| node_id_for(d)).collect())
            .unwrap_or_default();

        nodes.insert(
            id.clone(),
            CiDagNode {
                id,
                label,
                kind: CiNodeKind::PureNix {
                    drv_path: cp.clone(),
                    system,
                    output_paths,
                    output_hashes,
                    attr: target_meta.map(|t| t.attr.clone()),
                    is_shared_dep,
                },
                deps,
                status: if is_cached {
                    CiNodeStatus::Cached
                } else {
                    CiNodeStatus::Queued
                },
                worker_node: None,
                attempts: 0,
                force_rebuild: no_cache && target_meta.is_some(),
                started_at_ms: None,
                finished_at_ms: None,
                log_digest: None,
                error: None,
                github_check_id: None,
            },
        );
    }

    nodes
}

/// Match an optional git ref filter (`"refs/heads/main"` or prefix wildcard `"refs/tags/*"`).
pub fn ref_matches_filter(filter: Option<&str>, git_ref: Option<&str>) -> bool {
    let Some(f) = filter else {
        return true;
    };
    if f.is_empty() {
        return true;
    }
    let Some(r) = git_ref else {
        return false;
    };
    if let Some(prefix) = f.strip_suffix('*') {
        r.starts_with(prefix)
    } else {
        r == f
    }
}

/// Attach impure post-build CD `effects` to a pure Nix DAG.
///
/// Effects are NEVER cached (`status = Queued`, `force_rebuild = true`), only attach when
/// `only_ref` matches `git_ref`, and depend on either `effect.needs` or all pure target nodes.
pub fn attach_impure_effects(
    nodes: &mut BTreeMap<String, CiDagNode>,
    effects: &[ImpureEffectSpec],
    git_ref: Option<&str>,
) {
    let all_pure_targets: Vec<String> = {
        let targets: Vec<String> = nodes
            .values()
            .filter(|n| {
                matches!(
                    &n.kind,
                    CiNodeKind::PureNix {
                        is_shared_dep: false,
                        ..
                    }
                )
            })
            .map(|n| n.id.clone())
            .collect();
        if targets.is_empty() {
            nodes
                .values()
                .filter(|n| matches!(&n.kind, CiNodeKind::PureNix { .. }))
                .map(|n| n.id.clone())
                .collect()
        } else {
            targets
        }
    };

    for eff in effects {
        if !ref_matches_filter(eff.only_ref.as_deref(), git_ref) {
            continue;
        }
        let id = format!("effect:{}", eff.name);
        let deps: Vec<String> = if eff.needs.is_empty() {
            all_pure_targets.clone()
        } else {
            let mut matched = BTreeSet::new();
            for need in &eff.needs {
                for n in nodes.values() {
                    let attr_match = match &n.kind {
                        CiNodeKind::PureNix { attr, .. } => attr.as_deref() == Some(need.as_str()),
                        CiNodeKind::ImpureEffect { name, .. } => name == need,
                    };
                    if &n.id == need || &n.label == need || attr_match {
                        matched.insert(n.id.clone());
                    }
                }
            }
            matched.into_iter().collect()
        };

        nodes.insert(
            id.clone(),
            CiDagNode {
                id,
                label: format!("effect:{}", eff.name),
                kind: CiNodeKind::ImpureEffect {
                    name: eff.name.clone(),
                    store_path: eff.store_path.clone(),
                    exec: eff.exec.clone(),
                    env: eff.env.clone(),
                    secret_env: eff.secret_env.clone(),
                    placement: eff.placement.clone(),
                    system: eff.system.clone(),
                    job_run_id: None,
                },
                deps,
                status: CiNodeStatus::Queued,
                worker_node: None,
                attempts: 0,
                force_rebuild: true,
                started_at_ms: None,
                finished_at_ms: None,
                log_digest: None,
                error: None,
                github_check_id: None,
            },
        );
    }
}

fn sanitize_env_ident(raw: &str) -> String {
    raw.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_uppercase()
            } else {
                '_'
            }
        })
        .collect()
}

/// Resolve an effect's `store_path`: either a literal `/nix/store/...` path or the first output
/// store path of a pure target attr/label in `run`.
pub fn resolve_effect_store_path(run: &CiRunState, raw_store_path: &str) -> Option<String> {
    if raw_store_path.starts_with("/nix/store/") {
        return Some(raw_store_path.to_string());
    }
    run.nodes.values().find_map(|n| match &n.kind {
        CiNodeKind::PureNix {
            attr, output_paths, ..
        } if attr.as_deref() == Some(raw_store_path) || n.label == raw_store_path => {
            output_paths.first().cloned()
        }
        _ => None,
    })
}

/// Build deterministic environment variables for an impure CD `JobRun`, injecting
/// `ALAKIR_CI_OUT_*` pointers to all realized pure Nix target outputs alongside run metadata.
pub fn build_effect_env(run: &CiRunState, effect_node: &CiDagNode) -> BTreeMap<String, String> {
    let mut env = BTreeMap::new();
    env.insert("ALAKIR_CI_REPO".into(), run.repo.clone());
    env.insert("ALAKIR_CI_RUN_ID".into(), run.run_id.clone());
    env.insert("ALAKIR_CI_FLAKE_REF".into(), run.flake_ref.clone());
    if let Some(rev) = &run.git_rev {
        env.insert("ALAKIR_CI_REV".into(), rev.clone());
    }
    if let Some(git_ref) = &run.git_ref {
        env.insert("ALAKIR_CI_REF".into(), git_ref.clone());
    }

    // Export `ALAKIR_CI_OUT_<FULL_ATTR>` and unambiguous short leaf `ALAKIR_CI_OUT_<LEAF>`.
    let mut leaf_counts: BTreeMap<String, usize> = BTreeMap::new();
    let mut outputs: Vec<(String, String, String)> = Vec::new();
    for n in run.nodes.values() {
        if let CiNodeKind::PureNix {
            attr: Some(attr),
            output_paths,
            ..
        } = &n.kind
            && let Some(first_out) = output_paths.first()
        {
            let full_key = format!("ALAKIR_CI_OUT_{}", sanitize_env_ident(attr));
            let leaf = attr.rsplit('.').next().unwrap_or(attr);
            let leaf_key = format!("ALAKIR_CI_OUT_{}", sanitize_env_ident(leaf));
            *leaf_counts.entry(leaf_key.clone()).or_default() += 1;
            outputs.push((full_key, leaf_key, first_out.clone()));
        }
    }
    for (full_key, leaf_key, out_path) in outputs {
        env.insert(full_key, out_path.clone());
        if leaf_counts.get(&leaf_key).copied().unwrap_or(0) == 1 {
            env.entry(leaf_key).or_insert(out_path);
        }
    }

    if let CiNodeKind::ImpureEffect {
        env: custom_env, ..
    } = &effect_node.kind
    {
        for (k, v) in custom_env {
            env.insert(k.clone(), v.clone());
        }
    }
    env
}

/// Map a `CiNodeStatus` to GitHub Check Run `(status, conclusion)`.
pub fn check_run_status_and_conclusion(
    status: CiNodeStatus,
) -> (&'static str, Option<&'static str>) {
    match status {
        CiNodeStatus::Queued => ("queued", None),
        CiNodeStatus::Running => ("in_progress", None),
        CiNodeStatus::Cached | CiNodeStatus::Passed => ("completed", Some("success")),
        CiNodeStatus::Failed => ("completed", Some("failure")),
        CiNodeStatus::Skipped => ("completed", Some("skipped")),
        CiNodeStatus::Cancelled => ("completed", Some("cancelled")),
    }
}

/// Encode `(run_id, node_id)` into GitHub Check Run `external_id` so clicking "Re-run" in GitHub
/// routes straight back to `invalidate_and_retry` for that exact DAG node.
pub fn format_check_external_id(run_id: &str, node_id: &str) -> String {
    format!("{run_id}|{node_id}")
}

/// Decode a GitHub Check Run `external_id` back into `(run_id, node_id)`.
pub fn parse_check_external_id(external_id: &str) -> Option<(&str, &str)> {
    external_id.split_once('|')
}

/// Persistent Durable Object state for `_ci/Index/default` listing known repositories.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct CiIndexState {
    pub repos: BTreeSet<String>,
}

impl CiIndexState {
    pub fn record_repo(&mut self, repo: &str) -> bool {
        self.repos.insert(repo.to_string())
    }
}

/// Compact summary stored in `CiRepoState::recent_runs`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct CiRunSummary {
    pub run_id: String,
    pub flake_ref: String,
    pub git_rev: Option<String>,
    pub git_ref: Option<String>,
    pub status: CiRunStatus,
    pub total_nodes: usize,
    pub passed_nodes: usize,
    pub cached_nodes: usize,
    pub failed_nodes: usize,
    pub created_at_ms: u64,
    pub finished_at_ms: Option<u64>,
}

/// Persistent Durable Object state for `_ci/Repo/<owner>/<repo>`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct CiRepoState {
    pub repo: String,
    pub next_run_seq: u64,
    pub recent_runs: Vec<CiRunSummary>,
}

impl CiRepoState {
    pub fn allocate_run(&mut self, repo: &str, mut summary: CiRunSummary) -> String {
        if self.repo.is_empty() {
            self.repo = repo.to_string();
        }
        self.next_run_seq = self.next_run_seq.saturating_add(1);
        let run_id = format!("run-{}", self.next_run_seq);
        summary.run_id = run_id.clone();
        self.recent_runs.insert(0, summary);
        if self.recent_runs.len() > MAX_REPO_RECENT_RUNS {
            self.recent_runs.truncate(MAX_REPO_RECENT_RUNS);
        }
        run_id
    }

    pub fn upsert_summary(&mut self, summary: CiRunSummary) {
        if let Some(existing) = self
            .recent_runs
            .iter_mut()
            .find(|r| r.run_id == summary.run_id)
        {
            *existing = summary;
        } else {
            self.recent_runs.insert(0, summary);
            if self.recent_runs.len() > MAX_REPO_RECENT_RUNS {
                self.recent_runs.truncate(MAX_REPO_RECENT_RUNS);
            }
        }
    }
}

/// Persistent Durable Object state for `_ci/Run/<owner>/<repo>/<run_id>`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct CiRunState {
    pub run_id: String,
    pub repo: String,
    pub flake_ref: String,
    pub requested_attrs: Vec<String>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub requested_effects: Vec<ImpureEffectSpec>,
    pub git_rev: Option<String>,
    pub git_ref: Option<String>,
    pub trigger: String,
    #[cfg_attr(feature = "serde", serde(default))]
    pub installation_id: Option<u64>,
    pub no_cache: bool,
    pub status: CiRunStatus,
    pub created_at_ms: u64,
    pub finished_at_ms: Option<u64>,
    pub nodes: BTreeMap<String, CiDagNode>,
    pub eval_log_digest: Option<CasDigest>,
    pub eval_error: Option<String>,
    /// Strictly monotonic Chubby lease fencing token of the owning coordinator (rejects zombie RPCs).
    #[cfg_attr(feature = "serde", serde(default))]
    pub lease_fence_token: u64,
    /// CAS digests of `CiExecResult` payloads produced by isolated CI `JobRun`s (`job_name -> digest`).
    #[cfg_attr(feature = "serde", serde(default))]
    pub job_outputs: BTreeMap<String, CasDigest>,
    /// Durable Elm-style DO workflow state driving eval, hash-leased builds, and impure effects.
    #[cfg_attr(feature = "serde", serde(default))]
    pub workflow: CiWorkflowRuntime,
}

/// Environment snapshot captured at run start/retry so `_ci/Run`'s pure `step()` can build
/// `JobSpec`s deterministically across DO shard leader failovers.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct CiWorkflowEnvCtx {
    #[cfg_attr(feature = "serde", serde(default))]
    pub allowed_systems: Vec<String>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub cache_pubkey: String,
    #[cfg_attr(feature = "serde", serde(default))]
    pub exe_path: String,
    #[cfg_attr(feature = "serde", serde(default))]
    pub local_api_addr: String,
    #[cfg_attr(feature = "serde", serde(default))]
    pub lease_ttl_ms: u64,
    #[cfg_attr(feature = "serde", serde(default))]
    pub job_memory_mb: u64,
    #[cfg_attr(feature = "serde", serde(default))]
    pub job_cpu_millicores: u32,
    /// `(nix_system, is_ci_role)` snapshot of Ready cluster workers for placement hints.
    #[cfg_attr(feature = "serde", serde(default))]
    pub worker_systems: Vec<(String, bool)>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub has_github_app: bool,
}

/// Active hash-level Chubby lease (`ci/drv/<out_hash>`) owned by a `_ci/Run` DO workflow.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct CiDrvLeaseState {
    pub name: String,
    pub holder: String,
    pub fence_token: u64,
    pub expires_at_ms: u64,
    pub last_renew_ms: u64,
}

/// Active eval/build/effect `JobRun` tracked durably inside `_ci/Run`'s DO state.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct CiActiveExec {
    pub job_name: String,
    pub job_run_id: Option<u64>,
    pub input_digest: Option<CasDigest>,
    pub submitted_at_ms: u64,
    pub submit_attempts: u32,
    pub drv_lease: Option<CiDrvLeaseState>,
    pub is_impure: bool,
    #[cfg_attr(feature = "serde", serde(default))]
    pub log_header: String,
    #[cfg_attr(feature = "serde", serde(default))]
    pub fetching_output: bool,
}

/// Pending durable outbox command emitted by `_ci/Run` awaiting `Msg::EffectResult`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum CiPendingEffect {
    PutEvalReq {
        job_name: String,
    },
    SubmitEvalJob {
        job_name: String,
    },
    GetEvalResult {
        job_name: String,
    },
    CheckCache {
        node_id: String,
        after_lease: bool,
    },
    AcquireDrvLease {
        node_id: String,
        lease_name: String,
        holder: String,
    },
    RenewDrvLease {
        node_id: String,
    },
    ReleaseDrvLease,
    PutDrvReq {
        node_id: String,
        job_name: String,
    },
    SubmitNodeJob {
        node_id: String,
        job_name: String,
        is_impure: bool,
    },
    GetDrvResult {
        node_id: String,
        job_name: String,
    },
    PollClusterState,
    FetchEffectLogs {
        node_id: String,
        job_name: String,
        job_run_id: u64,
        succeeded: bool,
        error: Option<String>,
    },
    PutEffectLog {
        node_id: String,
        job_run_id: u64,
        succeeded: bool,
        error: Option<String>,
    },
}

/// Durable Elm-style workflow state embedded in [`CiRunState`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct CiWorkflowRuntime {
    #[cfg_attr(feature = "serde", serde(default))]
    pub next_cmd_id: u64,
    #[cfg_attr(feature = "serde", serde(default))]
    pub pending: BTreeMap<u64, CiPendingEffect>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub eval_exec: Option<CiActiveExec>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub active_nodes: BTreeMap<String, CiActiveExec>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub deferred_nodes: BTreeSet<String>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub waiting_invalidation: bool,
    #[cfg_attr(feature = "serde", serde(default))]
    pub env_ctx: CiWorkflowEnvCtx,
}

impl CiWorkflowRuntime {
    pub fn is_empty(&self) -> bool {
        self.pending.is_empty()
            && self.eval_exec.is_none()
            && self.active_nodes.is_empty()
            && self.deferred_nodes.is_empty()
            && !self.waiting_invalidation
    }

    pub fn alloc_cmd_id(&mut self) -> u64 {
        self.next_cmd_id = self.next_cmd_id.saturating_add(1).max(1);
        self.next_cmd_id
    }

    pub fn has_pending_for_node(&self, node_id: &str) -> bool {
        self.pending.values().any(|p| match p {
            CiPendingEffect::CheckCache { node_id: n, .. }
            | CiPendingEffect::AcquireDrvLease { node_id: n, .. }
            | CiPendingEffect::PutDrvReq { node_id: n, .. }
            | CiPendingEffect::SubmitNodeJob { node_id: n, .. }
            | CiPendingEffect::GetDrvResult { node_id: n, .. }
            | CiPendingEffect::FetchEffectLogs { node_id: n, .. }
            | CiPendingEffect::PutEffectLog { node_id: n, .. } => n == node_id,
            _ => false,
        })
    }

    pub fn has_pending_poll(&self) -> bool {
        self.pending
            .values()
            .any(|p| matches!(p, CiPendingEffect::PollClusterState))
    }

    pub fn has_pending_renew(&self, node_id: &str) -> bool {
        self.pending
            .values()
            .any(|p| matches!(p, CiPendingEffect::RenewDrvLease { node_id: n } if n == node_id))
    }

    pub fn has_pending_eval(&self) -> bool {
        self.pending.values().any(|p| {
            matches!(
                p,
                CiPendingEffect::PutEvalReq { .. }
                    | CiPendingEffect::SubmitEvalJob { .. }
                    | CiPendingEffect::GetEvalResult { .. }
            )
        })
    }
}

impl CiRunState {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        run_id: String,
        repo: String,
        flake_ref: String,
        requested_attrs: Vec<String>,
        git_rev: Option<String>,
        git_ref: Option<String>,
        trigger: String,
        no_cache: bool,
        now_ms: u64,
    ) -> Self {
        Self {
            run_id,
            repo,
            flake_ref,
            requested_attrs,
            requested_effects: Vec::new(),
            git_rev,
            git_ref,
            trigger,
            installation_id: None,
            no_cache,
            status: CiRunStatus::Evaluating,
            created_at_ms: now_ms,
            finished_at_ms: None,
            nodes: BTreeMap::new(),
            eval_log_digest: None,
            eval_error: None,
            lease_fence_token: 0,
            job_outputs: BTreeMap::new(),
            workflow: CiWorkflowRuntime::default(),
        }
    }

    pub fn record_job_output(&mut self, job_name: String, digest: CasDigest) {
        self.job_outputs.insert(job_name, digest);
    }

    /// Enforce monotonic Chubby lease fencing on coordinator mutations (`0` = unfenced legacy).
    pub fn accept_fence(&mut self, fence_token: u64) -> bool {
        if fence_token == 0 {
            return true;
        }
        if fence_token < self.lease_fence_token {
            return false;
        }
        self.lease_fence_token = fence_token;
        true
    }

    pub fn set_node_check_id(&mut self, node_id: &str, check_id: u64) {
        if let Some(node) = self.nodes.get_mut(node_id) {
            node.github_check_id = Some(check_id);
        }
    }

    pub fn set_effect_job_run_id(&mut self, node_id: &str, job_run_id: u64) {
        if let Some(node) = self.nodes.get_mut(node_id)
            && node.status == CiNodeStatus::Running
            && let CiNodeKind::ImpureEffect {
                job_run_id: slot, ..
            } = &mut node.kind
        {
            *slot = Some(job_run_id);
        }
    }

    pub fn summary(&self) -> CiRunSummary {
        let mut passed = 0usize;
        let mut cached = 0usize;
        let mut failed = 0usize;
        for n in self.nodes.values() {
            match n.status {
                CiNodeStatus::Passed => passed += 1,
                CiNodeStatus::Cached => cached += 1,
                CiNodeStatus::Failed => failed += 1,
                _ => {}
            }
        }
        CiRunSummary {
            run_id: self.run_id.clone(),
            flake_ref: self.flake_ref.clone(),
            git_rev: self.git_rev.clone(),
            git_ref: self.git_ref.clone(),
            status: self.status,
            total_nodes: self.nodes.len(),
            passed_nodes: passed,
            cached_nodes: cached,
            failed_nodes: failed,
            created_at_ms: self.created_at_ms,
            finished_at_ms: self.finished_at_ms,
        }
    }

    /// Install the evaluated DAG into the run and advance status.
    pub fn apply_eval_result(
        &mut self,
        nodes: BTreeMap<String, CiDagNode>,
        eval_log_digest: Option<CasDigest>,
        now_ms: u64,
    ) {
        if self.status != CiRunStatus::Evaluating {
            return;
        }
        self.nodes = nodes;
        self.eval_log_digest = eval_log_digest;
        self.eval_error = None;
        self.status = CiRunStatus::Running;
        self.recompute_status(now_ms);
    }

    /// Record an evaluation failure (e.g. broken `flake.nix` syntax or fetch error).
    pub fn apply_eval_failed(
        &mut self,
        error: String,
        eval_log_digest: Option<CasDigest>,
        now_ms: u64,
    ) {
        if self.status != CiRunStatus::Evaluating {
            return;
        }
        self.eval_error = Some(error);
        self.eval_log_digest = eval_log_digest;
        self.status = CiRunStatus::Failed;
        self.finished_at_ms = Some(now_ms);
    }

    /// Return all `Queued` nodes whose prerequisites have all succeeded (`Cached | Passed`).
    pub fn runnable_nodes(&self) -> Vec<&CiDagNode> {
        if self.status != CiRunStatus::Running {
            return Vec::new();
        }
        self.nodes
            .values()
            .filter(|n| {
                n.status == CiNodeStatus::Queued
                    && n.deps.iter().all(|dep_id| {
                        self.nodes
                            .get(dep_id)
                            .is_some_and(|d| d.status.is_success())
                    })
            })
            .collect()
    }

    /// Mark a runnable node `Running` on `worker_node`. Returns `false` if not claimable.
    pub fn claim_node(&mut self, node_id: &str, worker_node: NodeId, now_ms: u64) -> bool {
        if self.status != CiRunStatus::Running {
            return false;
        }
        let deps_ok = self.nodes.get(node_id).is_some_and(|n| {
            n.status == CiNodeStatus::Queued
                && n.deps
                    .iter()
                    .all(|d| self.nodes.get(d).is_some_and(|dn| dn.status.is_success()))
        });
        if !deps_ok {
            return false;
        }
        if let Some(node) = self.nodes.get_mut(node_id) {
            node.status = CiNodeStatus::Running;
            node.worker_node = Some(worker_node);
            node.attempts = node.attempts.saturating_add(1);
            node.started_at_ms = Some(now_ms);
            node.finished_at_ms = None;
            node.error = None;
            true
        } else {
            false
        }
    }

    /// Mark a runnable `Queued` pure-Nix node directly `Cached` (e.g. after another concurrent
    /// CI run holding `ci/drv/<out_hash>` populated `/nix-cache`). Returns `false` if not claimable.
    pub fn mark_node_cached(&mut self, node_id: &str, now_ms: u64) -> bool {
        if self.status != CiRunStatus::Running {
            return false;
        }
        let ok = self.nodes.get(node_id).is_some_and(|n| {
            n.status == CiNodeStatus::Queued
                && matches!(n.kind, CiNodeKind::PureNix { .. })
                && n.deps
                    .iter()
                    .all(|d| self.nodes.get(d).is_some_and(|dn| dn.status.is_success()))
        });
        if !ok {
            return false;
        }
        if let Some(node) = self.nodes.get_mut(node_id) {
            node.status = CiNodeStatus::Cached;
            node.finished_at_ms = Some(now_ms);
            node.error = None;
            node.force_rebuild = false;
        }
        self.recompute_status(now_ms);
        true
    }

    /// Record completion of a `Running` node, propagating `Skipped` to downstream dependents on failure.
    pub fn complete_node(
        &mut self,
        node_id: &str,
        succeeded: bool,
        log_digest: Option<CasDigest>,
        error: Option<String>,
        now_ms: u64,
    ) -> bool {
        let Some(node) = self.nodes.get_mut(node_id) else {
            return false;
        };
        if node.status != CiNodeStatus::Running {
            return false;
        }
        node.status = if succeeded {
            CiNodeStatus::Passed
        } else {
            CiNodeStatus::Failed
        };
        node.finished_at_ms = Some(now_ms);
        if log_digest.is_some() {
            node.log_digest = log_digest;
        }
        node.error = if succeeded { None } else { error };
        if succeeded {
            node.force_rebuild = false;
        }

        if !succeeded {
            self.skip_dependents_of(node_id, now_ms);
        }
        self.recompute_status(now_ms);
        true
    }

    /// Release a `Running` node back to `Queued` after a transient worker transport failure
    /// (e.g., remote worker crashed or partitioned mid-build) so a healthy node can execute it.
    pub fn release_node(&mut self, node_id: &str) -> bool {
        let Some(node) = self.nodes.get_mut(node_id) else {
            return false;
        };
        if node.status != CiNodeStatus::Running {
            return false;
        }
        node.status = CiNodeStatus::Queued;
        node.worker_node = None;
        node.started_at_ms = None;
        true
    }

    /// Re-queue orphaned `Running` nodes (older than `stale_ms`) or signal stale `Evaluating`
    /// runs after a coordinator crash/restart so a surviving node can resume driving the DAG.
    pub fn recover_stale(&mut self, now_ms: u64, stale_ms: u64) -> bool {
        match self.status {
            CiRunStatus::Evaluating => now_ms.saturating_sub(self.created_at_ms) >= stale_ms,
            CiRunStatus::Running => {
                let mut reset_any = false;
                for n in self.nodes.values_mut() {
                    if n.status == CiNodeStatus::Running
                        && now_ms.saturating_sub(n.started_at_ms.unwrap_or(self.created_at_ms))
                            >= stale_ms
                    {
                        n.status = CiNodeStatus::Queued;
                        n.worker_node = None;
                        n.started_at_ms = None;
                        reset_any = true;
                    }
                }
                reset_any || !self.runnable_nodes().is_empty()
            }
            _ => false,
        }
    }

    /// Cancel the run and all non-terminal nodes.
    pub fn cancel(&mut self, now_ms: u64) {
        if self.status.is_terminal() {
            return;
        }
        for n in self.nodes.values_mut() {
            if !n.status.is_terminal() {
                n.status = CiNodeStatus::Cancelled;
                n.finished_at_ms = Some(now_ms);
            }
        }
        self.status = CiRunStatus::Cancelled;
        self.finished_at_ms = Some(now_ms);
    }

    /// Invalidate pure cache results for `target_node_ids` (or all non-passing/all nodes if empty),
    /// reset them and all transitive downstream dependents back to `Queued` with `force_rebuild = true`,
    /// and return the list of Nix store hashes to delete from `/nix-cache`.
    ///
    /// This guarantees flaky pure tests are never permanently stuck red (or stale green)!
    pub fn invalidate_and_retry(&mut self, target_node_ids: &[String], all: bool) -> Vec<String> {
        let seeds: BTreeSet<String> = if all {
            self.nodes.keys().cloned().collect()
        } else if target_node_ids.is_empty() {
            // Default: retry all failed, skipped, or cancelled nodes.
            self.nodes
                .values()
                .filter(|n| {
                    matches!(
                        n.status,
                        CiNodeStatus::Failed | CiNodeStatus::Skipped | CiNodeStatus::Cancelled
                    )
                })
                .map(|n| n.id.clone())
                .collect()
        } else {
            target_node_ids
                .iter()
                .filter(|id| self.nodes.contains_key(*id))
                .cloned()
                .collect()
        };

        if seeds.is_empty() {
            return Vec::new();
        }

        // Expand transitively to all downstream dependents so invalidated outputs are re-consumed.
        let mut to_reset = seeds;
        let mut changed = true;
        while changed {
            changed = false;
            for (id, node) in &self.nodes {
                if !to_reset.contains(id) && node.deps.iter().any(|d| to_reset.contains(d)) {
                    to_reset.insert(id.clone());
                    changed = true;
                }
            }
        }

        let mut hashes_to_invalidate: BTreeSet<String> = BTreeSet::new();
        for id in &to_reset {
            if let Some(node) = self.nodes.get_mut(id) {
                for h in node.kind.output_hashes() {
                    hashes_to_invalidate.insert(h.clone());
                }
                node.status = CiNodeStatus::Queued;
                node.worker_node = None;
                node.started_at_ms = None;
                node.finished_at_ms = None;
                node.error = None;
                node.force_rebuild = true;
                if let CiNodeKind::ImpureEffect { job_run_id, .. } = &mut node.kind {
                    *job_run_id = None;
                }
            }
        }

        self.status = CiRunStatus::Running;
        self.finished_at_ms = None;
        hashes_to_invalidate.into_iter().collect()
    }

    fn skip_dependents_of(&mut self, failed_id: &str, now_ms: u64) {
        let mut blocked: BTreeSet<String> = BTreeSet::new();
        blocked.insert(failed_id.to_string());
        let mut changed = true;
        while changed {
            changed = false;
            for (id, node) in &self.nodes {
                if !blocked.contains(id) && node.deps.iter().any(|d| blocked.contains(d)) {
                    blocked.insert(id.clone());
                    changed = true;
                }
            }
        }
        blocked.remove(failed_id);
        for id in blocked {
            if let Some(node) = self.nodes.get_mut(&id)
                && node.status == CiNodeStatus::Queued
            {
                node.status = CiNodeStatus::Skipped;
                node.finished_at_ms = Some(now_ms);
            }
        }
    }

    fn recompute_status(&mut self, now_ms: u64) {
        if self.status == CiRunStatus::Cancelled {
            return;
        }
        let any_active = self
            .nodes
            .values()
            .any(|n| matches!(n.status, CiNodeStatus::Queued | CiNodeStatus::Running));
        if any_active {
            self.status = CiRunStatus::Running;
            self.finished_at_ms = None;
            return;
        }
        let any_failed = self
            .nodes
            .values()
            .any(|n| matches!(n.status, CiNodeStatus::Failed | CiNodeStatus::Skipped));
        self.status = if any_failed {
            CiRunStatus::Failed
        } else {
            CiRunStatus::Passed
        };
        self.finished_at_ms = Some(now_ms);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zombie_eval_and_stale_fence_tokens_are_rejected() {
        let mut st = CiRunState::new(
            "run-1".into(),
            "org/repo".into(),
            "github:org/repo/abc".into(),
            Vec::new(),
            None,
            None,
            "manual".into(),
            false,
            100,
        );
        assert!(st.accept_fence(5));
        assert_eq!(st.lease_fence_token, 5);
        assert!(!st.accept_fence(4));
        assert!(st.accept_fence(5));
        assert!(st.accept_fence(7));
        assert_eq!(st.lease_fence_token, 7);
        assert!(!st.accept_fence(6));

        // Empty DAG transitions Evaluating -> Passed.
        st.apply_eval_result(BTreeMap::new(), None, 200);
        assert_eq!(st.status, CiRunStatus::Passed);

        // Zombie ApplyEval / FailEval after leaving Evaluating must be ignored!
        let mut zombie_nodes = BTreeMap::new();
        zombie_nodes.insert(
            "n1".into(),
            CiDagNode {
                id: "n1".into(),
                label: "n1".into(),
                kind: CiNodeKind::PureNix {
                    drv_path: "/nix/store/aaaa-n1.drv".into(),
                    output_paths: vec!["/nix/store/bbbb-n1".into()],
                    output_hashes: vec!["bbbb".into()],
                    system: "x86_64-linux".into(),
                    attr: Some("checks.x86_64-linux.n1".into()),
                    is_shared_dep: false,
                },
                deps: Vec::new(),
                status: CiNodeStatus::Queued,
                worker_node: None,
                log_digest: None,
                error: None,
                attempts: 0,
                started_at_ms: None,
                finished_at_ms: None,
                force_rebuild: false,
                github_check_id: None,
            },
        );
        st.apply_eval_result(zombie_nodes, None, 300);
        assert_eq!(st.status, CiRunStatus::Passed);
        assert!(st.nodes.is_empty());

        st.apply_eval_failed("stale eval err".into(), None, 400);
        assert_eq!(st.status, CiRunStatus::Passed);
        assert!(st.eval_error.is_none());
    }
}
