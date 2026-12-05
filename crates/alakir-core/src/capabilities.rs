//! Deny-by-default Capability model, fail-closed deploy-time validation, and live Capability Graph.
//!
//! Pure, sans-IO logic shared identically between:
//! - Deploy-time validation (`alakir deploy` / `POST /v1/apps/deploy` / `ClusterState::apply_mut`)
//! - Wasm runtime enforcement (`DoRuntime` on every `Cmd`)
//! - Nix/systemd runtime enforcement (`ALAKIR_SOCK` Unix socket daemon)
//! - Introspection (`GET /v1/graph` / `alakir graph`)

use std::collections::{BTreeMap, BTreeSet};

use crate::state::ClusterState;
use crate::types::{DbName, JobSpec, SecretName, ServiceName, ServiceSpec, WorkerName, WorkerSpec};

/// Allowed Content-Addressable Store operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "lowercase"))]
pub enum CasOp {
    Read,
    Write,
}

/// Allowed Durable Object / Workflow inter-actor operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "lowercase"))]
pub enum DoOp {
    Call,
    Cast,
}

/// Declaration granting access to a Durable Object or Workflow class.
///
/// Accepts both structured form `{ class = "user", worker = "app", ops = ["call"] }` and
/// shorthand strings `"user"` or `"app/user"` (which default `ops` to `["call", "cast"]`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DoCapability {
    pub worker: Option<WorkerName>,
    pub class: String,
    pub ops: Vec<DoOp>,
}

impl DoCapability {
    pub fn all(class: impl Into<String>) -> Self {
        Self {
            worker: None,
            class: class.into(),
            ops: vec![DoOp::Call, DoOp::Cast],
        }
    }

    pub fn with_worker(
        worker: impl Into<String>,
        class: impl Into<String>,
        ops: Vec<DoOp>,
    ) -> Self {
        Self {
            worker: Some(WorkerName(worker.into())),
            class: class.into(),
            ops: if ops.is_empty() {
                vec![DoOp::Call, DoOp::Cast]
            } else {
                ops
            },
        }
    }

    pub fn effective_ops(&self) -> &[DoOp] {
        if self.ops.is_empty() {
            &[DoOp::Call, DoOp::Cast]
        } else {
            &self.ops
        }
    }

    pub fn matches(
        &self,
        self_worker: Option<&WorkerName>,
        target_worker: &WorkerName,
        target_class: &str,
        op: DoOp,
    ) -> bool {
        if !self.effective_ops().contains(&op) {
            return false;
        }
        let class_ok = self.class == "*" || self.class == target_class;
        if !class_ok {
            return false;
        }
        match &self.worker {
            Some(w) => w.0 == "*" || w == target_worker,
            None => match self_worker {
                Some(sw) => sw == target_worker,
                None => true,
            },
        }
    }
}

#[cfg(feature = "serde")]
impl serde::Serialize for DoCapability {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        #[derive(serde::Serialize)]
        struct Helper<'a> {
            #[serde(skip_serializing_if = "Option::is_none")]
            worker: &'a Option<WorkerName>,
            class: &'a str,
            ops: &'a [DoOp],
        }
        Helper {
            worker: &self.worker,
            class: &self.class,
            ops: self.effective_ops(),
        }
        .serialize(serializer)
    }
}

#[cfg(feature = "serde")]
impl<'de> serde::Deserialize<'de> for DoCapability {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        use serde::de::{self, MapAccess, Visitor};
        use std::fmt;

        struct DoCapVisitor;

        impl<'de> Visitor<'de> for DoCapVisitor {
            type Value = DoCapability;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a DO class string (\"class\" or \"worker/class\") or object { class, worker?, ops? }")
            }

            fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
                if let Some((w, c)) = v.split_once('/') {
                    Ok(DoCapability {
                        worker: Some(WorkerName(w.to_string())),
                        class: c.to_string(),
                        ops: vec![DoOp::Call, DoOp::Cast],
                    })
                } else {
                    Ok(DoCapability {
                        worker: None,
                        class: v.to_string(),
                        ops: vec![DoOp::Call, DoOp::Cast],
                    })
                }
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut worker: Option<WorkerName> = None;
                let mut class: Option<String> = None;
                let mut ops: Option<Vec<DoOp>> = None;
                while let Some(key) = map.next_key::<String>()? {
                    match key.as_str() {
                        "worker" => worker = map.next_value()?,
                        "class" => class = Some(map.next_value()?),
                        "ops" => ops = Some(map.next_value()?),
                        _ => {
                            let _: serde::de::IgnoredAny = map.next_value()?;
                        }
                    }
                }
                let class = class.ok_or_else(|| de::Error::missing_field("class"))?;
                let mut ops = ops.unwrap_or_else(|| vec![DoOp::Call, DoOp::Cast]);
                if ops.is_empty() {
                    ops = vec![DoOp::Call, DoOp::Cast];
                }
                Ok(DoCapability { worker, class, ops })
            }
        }

        deserializer.deserialize_any(DoCapVisitor)
    }
}

/// Explicit deny-by-default capability set declared on a Service, Job, Worker, DO, or Workflow.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Capabilities {
    #[cfg_attr(feature = "serde", serde(default))]
    pub secrets: Vec<SecretName>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub databases: Vec<DbName>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub dos: Vec<DoCapability>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub services: Vec<ServiceName>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub cas: Vec<CasOp>,
    /// Lease name patterns (`"billing/*"` prefix glob or exact `"my-lock"`).
    #[cfg_attr(feature = "serde", serde(default))]
    pub leases: Vec<String>,
    /// Outbound HTTP/HTTPS host patterns (`"api.example.com"`, `"*.example.com"`, or `"*"`).
    #[cfg_attr(feature = "serde", serde(default))]
    pub egress: Vec<String>,
}

impl Capabilities {
    pub fn allows_secret(&self, name: &SecretName) -> bool {
        self.secrets.iter().any(|s| s == name)
    }

    pub fn allows_database(&self, db: &DbName) -> bool {
        self.databases.iter().any(|d| d == db)
    }

    pub fn allows_do(
        &self,
        self_worker: Option<&WorkerName>,
        target_worker: &WorkerName,
        target_class: &str,
        op: DoOp,
    ) -> bool {
        self.dos
            .iter()
            .any(|cap| cap.matches(self_worker, target_worker, target_class, op))
    }

    pub fn allows_service(&self, svc: &ServiceName) -> bool {
        self.services.iter().any(|s| s == svc)
    }

    pub fn allows_cas(&self, op: CasOp) -> bool {
        self.cas.contains(&op)
    }

    pub fn allows_lease(&self, lease_name: &str) -> bool {
        self.leases.iter().any(|pat| {
            if pat == "*" {
                true
            } else if let Some(prefix) = pat.strip_suffix('*') {
                lease_name.starts_with(prefix)
            } else {
                pat == lease_name
            }
        })
    }

    pub fn allows_egress_host(&self, host: &str) -> bool {
        let host_lc = host.to_ascii_lowercase();
        self.egress.iter().any(|pat| {
            let pat_lc = pat.to_ascii_lowercase();
            if pat_lc == "*" {
                true
            } else if let Some(suffix) = pat_lc.strip_prefix("*.") {
                host_lc == suffix
                    || (host_lc.len() > suffix.len()
                        && host_lc.ends_with(suffix)
                        && host_lc.as_bytes()[host_lc.len() - suffix.len() - 1] == b'.')
            } else {
                host_lc == pat_lc
            }
        })
    }

    /// Enforce either internal service capability (`<svc>.alakir`) or outbound egress host
    /// allowlist for an HTTP/HTTPS URL.
    pub fn allows_http_url(&self, url: &str) -> Result<(), String> {
        let host = extract_url_host(url)
            .ok_or_else(|| format!("capability denied: invalid URL host in '{url}'"))?;
        let host_lc = host.to_ascii_lowercase();
        if host_lc == "alakir.internal" {
            return Err(
                "capability denied: host 'alakir.internal' is reserved for built-in system workers"
                    .to_string(),
            );
        }
        if let Some(svc_name) = host_lc.strip_suffix(".alakir") {
            let svc = ServiceName(svc_name.to_string());
            if self.allows_service(&svc) {
                Ok(())
            } else {
                Err(format!(
                    "capability denied: service '{}' not declared in capabilities.services",
                    svc.0
                ))
            }
        } else if self.allows_egress_host(&host_lc) {
            Ok(())
        } else {
            Err(format!(
                "capability denied: egress host '{host_lc}' not declared in capabilities.egress"
            ))
        }
    }
}

/// Extract lowercase hostname (stripping scheme, userinfo, port, path, and IPv6 brackets)
/// without external URL crate dependencies so `alakir-core` stays zero-dep.
pub fn extract_url_host(url: &str) -> Option<String> {
    let rest = url
        .strip_prefix("https://")
        .or_else(|| url.strip_prefix("http://"))?;
    let authority = rest.split(['/', '?', '#']).next()?;
    if authority.is_empty() {
        return None;
    }
    let hostport = authority.rsplit('@').next()?;
    if hostport.starts_with('[') {
        let end = hostport.find(']')?;
        let inner = &hostport[1..end];
        return (!inner.is_empty()).then(|| inner.to_ascii_lowercase());
    }
    let host = hostport.split(':').next()?;
    (!host.is_empty()).then(|| host.to_ascii_lowercase())
}

/// Snapshot of known cluster + pending bundle resources used for fail-closed deploy validation.
#[derive(Debug, Clone, Default)]
pub struct KnownResources {
    pub secrets: BTreeSet<SecretName>,
    pub databases: BTreeSet<DbName>,
    pub services: BTreeSet<ServiceName>,
    /// Map of `worker_name -> exported DO/Workflow class names`.
    pub worker_classes: BTreeMap<WorkerName, BTreeSet<String>>,
}

impl KnownResources {
    pub fn from_state(state: &ClusterState) -> Self {
        let mut kr = Self::default();
        kr.secrets.extend(state.secrets.keys().cloned());
        kr.databases.extend(state.databases.keys().cloned());
        kr.services.extend(state.services.keys().cloned());
        for (wname, w) in &state.workers {
            let classes = w
                .spec
                .do_classes
                .iter()
                .map(|c| c.name.clone())
                .collect::<BTreeSet<_>>();
            kr.worker_classes.insert(wname.clone(), classes);
        }
        // Built-in native `_ci` Durable Objects (`Index`, `Repo`, `Run`).
        kr.worker_classes.insert(
            WorkerName(crate::ci::CI_WORKER.to_string()),
            [
                crate::ci::CI_CLASS_INDEX.to_string(),
                crate::ci::CI_CLASS_REPO.to_string(),
                crate::ci::CI_CLASS_RUN.to_string(),
            ]
            .into_iter()
            .collect(),
        );
        kr
    }

    pub fn add_database(&mut self, db: DbName) {
        self.secrets.insert(crate::types::db_url_secret_name(&db));
        self.secrets
            .insert(crate::types::db_password_secret_name(&db));
        self.secrets.insert(SecretName(format!("pg-{}-url", db.0)));
        self.databases.insert(db);
    }

    pub fn add_service(&mut self, svc: ServiceName) {
        self.services.insert(svc);
    }

    pub fn add_worker(&mut self, spec: &WorkerSpec) {
        let classes = spec
            .do_classes
            .iter()
            .map(|c| c.name.clone())
            .collect::<BTreeSet<_>>();
        self.worker_classes.insert(spec.name.clone(), classes);
    }

    fn has_do_target(&self, self_worker: Option<&WorkerName>, cap: &DoCapability) -> bool {
        if cap.class == "*" {
            return match &cap.worker {
                Some(w) => w.0 == "*" || self.worker_classes.contains_key(w),
                None => true,
            };
        }
        match &cap.worker {
            Some(w) if w.0 == "*" => self
                .worker_classes
                .values()
                .any(|classes| classes.contains(&cap.class)),
            Some(w) => self
                .worker_classes
                .get(w)
                .is_some_and(|classes| classes.contains(&cap.class)),
            None => {
                if let Some(sw) = self_worker
                    && self
                        .worker_classes
                        .get(sw)
                        .is_some_and(|classes| classes.contains(&cap.class))
                {
                    return true;
                }
                self.worker_classes
                    .values()
                    .any(|classes| classes.contains(&cap.class))
            }
        }
    }
}

/// Validate a workload's declared `Capabilities` fail-closed against `known` cluster resources.
pub fn validate_capabilities(
    workload_label: &str,
    self_worker: Option<&WorkerName>,
    caps: &Capabilities,
    bound_secrets: impl IntoIterator<Item = SecretName>,
    bound_dbs: impl IntoIterator<Item = DbName>,
    known: &KnownResources,
) -> Vec<String> {
    let mut errs = Vec::new();
    for s in &caps.secrets {
        if !known.secrets.contains(s) {
            errs.push(format!(
                "{workload_label}: capability references missing secret '{}'",
                s.0
            ));
        }
    }
    for db in &caps.databases {
        if !known.databases.contains(db) {
            errs.push(format!(
                "{workload_label}: capability references missing database '{}'",
                db.0
            ));
        }
    }
    for svc in &caps.services {
        if !known.services.contains(svc) {
            errs.push(format!(
                "{workload_label}: capability references missing service '{}'",
                svc.0
            ));
        }
    }
    for do_cap in &caps.dos {
        if !known.has_do_target(self_worker, do_cap) {
            let target = match &do_cap.worker {
                Some(w) => format!("{}/{}", w.0, do_cap.class),
                None => do_cap.class.clone(),
            };
            errs.push(format!(
                "{workload_label}: capability references missing DO/Workflow class '{target}'"
            ));
        }
    }
    // Cross-check bound `secrets`/`secret_env` & `databases` against declared capabilities.
    for sec in bound_secrets {
        if !caps.allows_secret(&sec) {
            errs.push(format!(
                "{workload_label}: binds secret '{}' not declared in capabilities.secrets",
                sec.0
            ));
        }
    }
    for db in bound_dbs {
        if !caps.allows_database(&db) {
            errs.push(format!(
                "{workload_label}: binds database '{}' not declared in capabilities.databases",
                db.0
            ));
        }
    }
    errs
}

pub fn validate_service_capabilities(spec: &ServiceSpec, known: &KnownResources) -> Vec<String> {
    let Some(caps) = &spec.capabilities else {
        return Vec::new();
    };
    let bound_secrets: Vec<SecretName> = spec
        .secrets
        .iter()
        .chain(spec.secret_env.values())
        .cloned()
        .collect();
    validate_capabilities(
        &format!("service:{}", spec.name.0),
        None,
        caps,
        bound_secrets,
        spec.databases.clone(),
        known,
    )
}

pub fn validate_job_capabilities(spec: &JobSpec, known: &KnownResources) -> Vec<String> {
    let Some(caps) = &spec.capabilities else {
        return Vec::new();
    };
    let bound_secrets: Vec<SecretName> = spec
        .secrets
        .iter()
        .chain(spec.secret_env.values())
        .cloned()
        .collect();
    validate_capabilities(
        &format!("job:{}", spec.name),
        None,
        caps,
        bound_secrets,
        spec.databases.clone(),
        known,
    )
}

pub fn validate_worker_capabilities(spec: &WorkerSpec, known: &KnownResources) -> Vec<String> {
    let Some(caps) = &spec.capabilities else {
        return Vec::new();
    };
    let bound_secrets: Vec<SecretName> = spec
        .required_secrets
        .iter()
        .chain(spec.secret_env.values())
        .cloned()
        .collect();
    validate_capabilities(
        &format!("worker:{}", spec.name.0),
        Some(&spec.name),
        caps,
        bound_secrets,
        spec.databases.clone(),
        known,
    )
}

/// Kind of vertex in the live cluster Capability Graph.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "snake_case"))]
pub enum GraphNodeKind {
    Service,
    JobDef,
    Worker,
    DoClass,
    Workflow,
    Database,
    Secret,
    Cas,
    LeasePrefix,
    EgressHost,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct GraphNode {
    pub id: String,
    pub kind: GraphNodeKind,
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct GraphEdge {
    pub from: String,
    pub to: String,
    pub capability: String,
}

/// Directed live Capability Graph ("who can access what") derived purely from `ClusterState`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct CapabilityGraph {
    pub nodes: Vec<GraphNode>,
    pub edges: Vec<GraphEdge>,
}

impl CapabilityGraph {
    pub fn from_state(state: &ClusterState) -> Self {
        let mut nodes: BTreeMap<String, GraphNode> = BTreeMap::new();
        let mut edges: BTreeSet<GraphEdge> = BTreeSet::new();

        for db in state.databases.keys() {
            let id = format!("db:{}", db.0);
            nodes.entry(id.clone()).or_insert(GraphNode {
                id,
                kind: GraphNodeKind::Database,
                label: db.0.clone(),
            });
        }
        for sec in state.secrets.keys() {
            let id = format!("secret:{}", sec.0);
            nodes.entry(id.clone()).or_insert(GraphNode {
                id,
                kind: GraphNodeKind::Secret,
                label: sec.0.clone(),
            });
        }
        for svc in state.services.values() {
            let from = format!("service:{}", svc.name.0);
            nodes.entry(from.clone()).or_insert(GraphNode {
                id: from.clone(),
                kind: GraphNodeKind::Service,
                label: svc.name.0.clone(),
            });
            record_workload_edges(
                &from,
                None,
                svc.spec.capabilities.as_ref(),
                svc.spec
                    .secrets
                    .iter()
                    .chain(svc.spec.secret_env.values())
                    .cloned(),
                svc.spec.databases.iter().cloned(),
                state,
                &mut nodes,
                &mut edges,
            );
        }
        for job in state.job_defs.values() {
            let from = format!("job:{}", job.name);
            nodes.entry(from.clone()).or_insert(GraphNode {
                id: from.clone(),
                kind: GraphNodeKind::JobDef,
                label: job.name.clone(),
            });
            record_workload_edges(
                &from,
                None,
                job.spec.capabilities.as_ref(),
                job.spec
                    .secrets
                    .iter()
                    .chain(job.spec.secret_env.values())
                    .cloned(),
                job.spec.databases.iter().cloned(),
                state,
                &mut nodes,
                &mut edges,
            );
        }
        for worker in state.workers.values() {
            let from = format!("worker:{}", worker.name.0);
            nodes.entry(from.clone()).or_insert(GraphNode {
                id: from.clone(),
                kind: GraphNodeKind::Worker,
                label: worker.name.0.clone(),
            });
            for cls in &worker.spec.do_classes {
                let kind = if cls.workflow {
                    GraphNodeKind::Workflow
                } else {
                    GraphNodeKind::DoClass
                };
                let cls_id = format!("do:{}/{}", worker.name.0, cls.name);
                nodes.entry(cls_id.clone()).or_insert(GraphNode {
                    id: cls_id.clone(),
                    kind,
                    label: format!("{}/{}", worker.name.0, cls.name),
                });
                edges.insert(GraphEdge {
                    from: from.clone(),
                    to: cls_id,
                    capability: "exports".to_string(),
                });
            }
            record_workload_edges(
                &from,
                Some(&worker.name),
                worker.spec.capabilities.as_ref(),
                worker
                    .spec
                    .required_secrets
                    .iter()
                    .chain(worker.spec.secret_env.values())
                    .cloned(),
                worker.spec.databases.iter().cloned(),
                state,
                &mut nodes,
                &mut edges,
            );
        }

        Self {
            nodes: nodes.into_values().collect(),
            edges: edges.into_iter().collect(),
        }
    }

    pub fn to_dot(&self) -> String {
        let mut out = String::from("digraph alakir_capabilities {\n  rankdir=LR;\n");
        for n in &self.nodes {
            out.push_str(&format!(
                "  \"{}\" [label=\"{} ({:?})\"];\n",
                n.id, n.label, n.kind
            ));
        }
        for e in &self.edges {
            out.push_str(&format!(
                "  \"{}\" -> \"{}\" [label=\"{}\"];\n",
                e.from, e.to, e.capability
            ));
        }
        out.push_str("}\n");
        out
    }
}

#[allow(clippy::too_many_arguments)]
fn record_workload_edges(
    from: &str,
    self_worker: Option<&WorkerName>,
    caps: Option<&Capabilities>,
    fallback_secrets: impl IntoIterator<Item = SecretName>,
    fallback_dbs: impl IntoIterator<Item = DbName>,
    state: &ClusterState,
    nodes: &mut BTreeMap<String, GraphNode>,
    edges: &mut BTreeSet<GraphEdge>,
) {
    let mut ensure_node = |id: String, kind: GraphNodeKind, label: String| {
        nodes
            .entry(id.clone())
            .or_insert(GraphNode { id, kind, label });
    };

    if let Some(c) = caps {
        for sec in &c.secrets {
            let to = format!("secret:{}", sec.0);
            ensure_node(to.clone(), GraphNodeKind::Secret, sec.0.clone());
            edges.insert(GraphEdge {
                from: from.to_string(),
                to,
                capability: "secret".to_string(),
            });
        }
        for db in &c.databases {
            let to = format!("db:{}", db.0);
            ensure_node(to.clone(), GraphNodeKind::Database, db.0.clone());
            edges.insert(GraphEdge {
                from: from.to_string(),
                to,
                capability: "database".to_string(),
            });
        }
        for svc in &c.services {
            let to = format!("service:{}", svc.0);
            ensure_node(to.clone(), GraphNodeKind::Service, svc.0.clone());
            edges.insert(GraphEdge {
                from: from.to_string(),
                to,
                capability: "service".to_string(),
            });
        }
        for do_cap in &c.dos {
            let resolved_worker = do_cap.worker.as_ref().cloned().or_else(|| {
                if let Some(sw) = self_worker
                    && state
                        .workers
                        .get(sw)
                        .is_some_and(|w| w.spec.do_classes.iter().any(|c| c.name == do_cap.class))
                {
                    return Some(sw.clone());
                }
                state.workers.values().find_map(|w| {
                    w.spec
                        .do_classes
                        .iter()
                        .any(|c| c.name == do_cap.class)
                        .then(|| w.name.clone())
                })
            });
            let (to, label) = match resolved_worker {
                Some(w) => (
                    format!("do:{}/{}", w.0, do_cap.class),
                    format!("{}/{}", w.0, do_cap.class),
                ),
                None => (format!("do:{}", do_cap.class), do_cap.class.clone()),
            };
            ensure_node(to.clone(), GraphNodeKind::DoClass, label);
            for op in do_cap.effective_ops() {
                let cap_label = match op {
                    DoOp::Call => "do:call",
                    DoOp::Cast => "do:cast",
                };
                edges.insert(GraphEdge {
                    from: from.to_string(),
                    to: to.clone(),
                    capability: cap_label.to_string(),
                });
            }
        }
        for op in &c.cas {
            let to = "cas:cluster".to_string();
            ensure_node(to.clone(), GraphNodeKind::Cas, "cas".to_string());
            edges.insert(GraphEdge {
                from: from.to_string(),
                to,
                capability: match op {
                    CasOp::Read => "cas:read".to_string(),
                    CasOp::Write => "cas:write".to_string(),
                },
            });
        }
        for pat in &c.leases {
            let to = format!("lease:{pat}");
            ensure_node(to.clone(), GraphNodeKind::LeasePrefix, pat.clone());
            edges.insert(GraphEdge {
                from: from.to_string(),
                to,
                capability: "lease".to_string(),
            });
        }
        for host in &c.egress {
            let to = format!("egress:{host}");
            ensure_node(to.clone(), GraphNodeKind::EgressHost, host.clone());
            edges.insert(GraphEdge {
                from: from.to_string(),
                to,
                capability: "egress".to_string(),
            });
        }
    } else {
        for sec in fallback_secrets {
            let to = format!("secret:{}", sec.0);
            ensure_node(to.clone(), GraphNodeKind::Secret, sec.0.clone());
            edges.insert(GraphEdge {
                from: from.to_string(),
                to,
                capability: "secret".to_string(),
            });
        }
        for db in fallback_dbs {
            let to = format!("db:{}", db.0);
            ensure_node(to.clone(), GraphNodeKind::Database, db.0.clone());
            edges.insert(GraphEdge {
                from: from.to_string(),
                to,
                capability: "database".to_string(),
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn alakir_internal_is_always_denied_for_user_capabilities() {
        assert_eq!(
            extract_url_host("http://alakir.internal@evil.com/steal").as_deref(),
            Some("evil.com")
        );
        let wildcard = Capabilities {
            egress: vec!["*".into(), "alakir.internal".into()],
            ..Default::default()
        };
        assert!(
            wildcard
                .allows_http_url("http://alakir.internal/v1/secrets")
                .is_err()
        );
        assert!(
            wildcard
                .allows_http_url("https://alakir.internal/v1/jobs")
                .is_err()
        );
        assert!(
            wildcard
                .allows_http_url("https://api.github.com/repos")
                .is_ok()
        );
    }
}
