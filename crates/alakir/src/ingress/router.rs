use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicUsize, Ordering};

use alakir_core::diff::{Backend, derive_routes};
use alakir_core::state::ClusterState;
use alakir_core::types::{AllocId, Domain, NodeId, WgIp, WorkerName};

/// Reserved Raft CAS-KV key exposing Alakir's own control plane (`/ui`, `/v1/*`,
/// `/v1/ci/webhooks/github`, `/nix-cache/*`) over automatic ACME HTTPS ingress.
/// Accepts one hostname or a comma/whitespace-separated list (e.g. `ci.alakir.sh`).
pub const KV_CONTROL_HOST: &str = "system/control_host";

/// Parse configured control-plane ingress hostnames from `ClusterState.kv["system/control_host"]`.
pub fn control_hosts_from_state(state: &ClusterState) -> Vec<String> {
    let Some(entry) = state.kv.get(KV_CONTROL_HOST) else {
        return Vec::new();
    };
    let Ok(raw) = std::str::from_utf8(&entry.value) else {
        return Vec::new();
    };
    let mut hosts = BTreeSet::new();
    for part in raw.split(|c: char| c == ',' || c.is_whitespace()) {
        let h = normalize_host(part);
        if !h.is_empty() && h.contains('.') {
            hosts.insert(h);
        }
    }
    hosts.into_iter().collect()
}

#[derive(Debug)]
struct HostRoute {
    path_prefix: String,
    backends: Vec<Backend>,
}

#[derive(Debug, Clone)]
struct WorkerHostRoute {
    path_prefix: String,
    worker: WorkerName,
    do_class: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MatchedWorkerRoute {
    Stateless {
        worker: WorkerName,
    },
    Do {
        worker: WorkerName,
        class: String,
        id: String,
        sub_path: String,
    },
}

/// Immutable routing + ACME challenge snapshot swapped atomically on every `StateUpdated`.
#[derive(Debug, Default)]
pub struct IngressSnapshot {
    routes_by_host: BTreeMap<String, Vec<HostRoute>>,
    worker_routes_by_host: BTreeMap<String, Vec<WorkerHostRoute>>,
    control_hosts: BTreeSet<String>,
    pub acme_challenges: BTreeMap<String, String>,
    rr: AtomicUsize,
}

impl IngressSnapshot {
    pub fn from_state(state: &ClusterState) -> Self {
        Self::from_state_with_control_port(state, None)
    }

    pub fn from_state_with_control_port(state: &ClusterState, control_port: Option<u16>) -> Self {
        let table = derive_routes(state);
        let mut routes_by_host: BTreeMap<String, Vec<HostRoute>> = BTreeMap::new();
        for ((domain, path_prefix), backends) in table.routes {
            if backends.is_empty() {
                continue;
            }
            routes_by_host
                .entry(domain.0.to_ascii_lowercase())
                .or_default()
                .push(HostRoute {
                    path_prefix,
                    backends,
                });
        }
        let mut control_hosts = BTreeSet::new();
        if let Some(port) = control_port {
            for host in control_hosts_from_state(state) {
                control_hosts.insert(host.clone());
                routes_by_host.entry(host).or_default().push(HostRoute {
                    path_prefix: "/".to_string(),
                    backends: vec![Backend {
                        alloc_id: AllocId(0),
                        node_id: NodeId(0),
                        wg_ip: WgIp([127, 0, 0, 1]),
                        port,
                    }],
                });
            }
        }
        // Sort longest path prefix first so the first match is always the most specific route.
        for list in routes_by_host.values_mut() {
            list.sort_by(|a, b| {
                b.path_prefix
                    .len()
                    .cmp(&a.path_prefix.len())
                    .then_with(|| a.path_prefix.cmp(&b.path_prefix))
            });
        }

        let mut worker_routes_by_host: BTreeMap<String, Vec<WorkerHostRoute>> = BTreeMap::new();
        for worker in state.workers.values() {
            for r in &worker.spec.routes {
                worker_routes_by_host
                    .entry(r.host.0.to_ascii_lowercase())
                    .or_default()
                    .push(WorkerHostRoute {
                        path_prefix: r.path_prefix.clone(),
                        worker: worker.name.clone(),
                        do_class: r.do_class.clone(),
                    });
            }
        }
        for list in worker_routes_by_host.values_mut() {
            list.sort_by(|a, b| {
                b.path_prefix
                    .len()
                    .cmp(&a.path_prefix.len())
                    .then_with(|| a.path_prefix.cmp(&b.path_prefix))
            });
        }

        Self {
            routes_by_host,
            worker_routes_by_host,
            control_hosts,
            acme_challenges: state.acme_challenges.clone(),
            rr: AtomicUsize::new(0),
        }
    }

    pub fn is_control_host(&self, host_header: &str) -> bool {
        self.control_hosts.contains(&normalize_host(host_header))
    }

    /// Longest-prefix match on `(Host, path)` for deployed Elm-Wasm Workers & DO classes.
    pub fn match_worker(&self, host_header: &str, path: &str) -> Option<MatchedWorkerRoute> {
        let host = normalize_host(host_header);
        let candidates = self.worker_routes_by_host.get(&host)?;
        let route = candidates
            .iter()
            .find(|r| path_matches(&r.path_prefix, path))?;
        match &route.do_class {
            None => Some(MatchedWorkerRoute::Stateless {
                worker: route.worker.clone(),
            }),
            Some(class) => {
                let prefix = route.path_prefix.trim_end_matches('/');
                let rest = if prefix.is_empty() {
                    path.trim_start_matches('/')
                } else {
                    path.strip_prefix(prefix)
                        .unwrap_or("")
                        .trim_start_matches('/')
                };
                if rest.is_empty() {
                    return None;
                }
                let (id, sub) = match rest.split_once('/') {
                    Some((id, tail)) => (id.to_string(), format!("/{tail}")),
                    None => (rest.to_string(), "/".to_string()),
                };
                if id.is_empty() {
                    return None;
                }
                Some(MatchedWorkerRoute::Do {
                    worker: route.worker.clone(),
                    class: class.clone(),
                    id,
                    sub_path: sub,
                })
            }
        }
    }

    /// Longest-prefix match on `(Host, path)` with lock-free round-robin backend selection.
    pub fn match_backend(&self, host_header: &str, path: &str) -> Option<&Backend> {
        let host = normalize_host(host_header);
        let candidates = self.routes_by_host.get(&host)?;
        let route = candidates
            .iter()
            .find(|r| path_matches(&r.path_prefix, path))?;
        let idx = self.rr.fetch_add(1, Ordering::Relaxed) % route.backends.len();
        route.backends.get(idx)
    }

    pub fn acme_challenge(&self, token: &str) -> Option<&str> {
        self.acme_challenges.get(token).map(String::as_str)
    }

    /// Every exact Host routed by this snapshot (Services and Workers).
    ///
    /// Hosts are stored lowercased; callers must not treat them as patterns.
    pub fn route_hosts(&self) -> BTreeSet<String> {
        self.routes_by_host
            .keys()
            .chain(self.worker_routes_by_host.keys())
            .cloned()
            .collect()
    }
}

/// Pure function: returns every domain referenced in active service routes that has no cert
/// or whose cert expires within `renew_before_ms`.
pub fn domains_needing_cert(
    state: &ClusterState,
    now_ms: u64,
    renew_before_ms: u64,
) -> Vec<Domain> {
    let mut domains = BTreeSet::new();
    for svc in state.services.values() {
        for route in &svc.spec.routes {
            if !route.host.0.is_empty() {
                domains.insert(Domain(route.host.0.to_ascii_lowercase()));
            }
        }
    }
    for worker in state.workers.values() {
        for route in &worker.spec.routes {
            if !route.host.0.is_empty() {
                domains.insert(Domain(route.host.0.to_ascii_lowercase()));
            }
        }
    }
    for host in control_hosts_from_state(state) {
        domains.insert(Domain(host));
    }

    let cutoff = now_ms.saturating_add(renew_before_ms);
    domains
        .into_iter()
        .filter(|d| {
            state
                .certs
                .get(d)
                .is_none_or(|cert| cert.expires_at_ms <= cutoff)
        })
        .collect()
}

pub fn normalize_host(raw: &str) -> String {
    let trimmed = raw.trim();
    // Strip optional `:port` (handle IPv6 bracketed hosts too).
    let host = if trimmed.starts_with('[') {
        trimmed
            .rsplit_once("]:")
            .map_or(trimmed, |(h, _)| h)
            .trim_start_matches('[')
            .trim_end_matches(']')
    } else {
        trimmed.split_once(':').map_or(trimmed, |(h, _)| h)
    };
    host.to_ascii_lowercase()
}

fn path_matches(prefix: &str, path: &str) -> bool {
    if prefix == "/" || prefix.is_empty() {
        return true;
    }
    let clean_prefix = prefix.trim_end_matches('/');
    if path == clean_prefix {
        return true;
    }
    path.strip_prefix(clean_prefix)
        .is_some_and(|rest| rest.starts_with('/'))
}

#[cfg(test)]
mod tests {
    use super::*;
    use alakir_core::types::KvEntry;

    #[test]
    fn control_host_kv_routes_to_local_api_and_requests_acme_cert() {
        let mut st = ClusterState::default();
        st.kv.insert(
            KV_CONTROL_HOST.to_string(),
            KvEntry {
                value: b"ci.alakir.sh, api.alakir.sh".to_vec(),
                version: 1,
                updated_at_ms: 1,
            },
        );
        let needed = domains_needing_cert(&st, 100, 1000);
        assert!(needed.contains(&Domain("ci.alakir.sh".into())));
        assert!(needed.contains(&Domain("api.alakir.sh".into())));

        let snap = IngressSnapshot::from_state_with_control_port(&st, Some(7400));
        assert!(snap.is_control_host("CI.ALAKIR.SH:443"));
        assert!(!snap.is_control_host("other.example.com"));
        let backend = snap
            .match_backend("ci.alakir.sh", "/v1/ci/webhooks/github")
            .expect("control host route");
        assert_eq!(backend.wg_ip, WgIp([127, 0, 0, 1]));
        assert_eq!(backend.port, 7400);
    }
}
