use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicUsize, Ordering};

use alakir_core::diff::{Backend, derive_routes};
use alakir_core::state::ClusterState;
use alakir_core::types::{Domain, WorkerName};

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
    pub acme_challenges: BTreeMap<String, String>,
    rr: AtomicUsize,
}

impl IngressSnapshot {
    pub fn from_state(state: &ClusterState) -> Self {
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
            acme_challenges: state.acme_challenges.clone(),
            rr: AtomicUsize::new(0),
        }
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
