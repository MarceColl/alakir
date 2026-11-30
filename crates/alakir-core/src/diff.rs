use std::collections::{BTreeMap, BTreeSet};

use crate::pg::{PG_VIP_PORT, active_primary, pg_service_name};
use crate::state::ClusterState;
use crate::types::{
    Alloc, AllocDesired, AllocId, AllocKind, AllocObserved, Domain, NodeId, NodeStatus,
    ServiceName, WgIp,
};

/// Stateless actions for the local systemd + Nix adapter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UnitAction {
    PullAndStart(Box<Alloc>),
    StopAndClean(AllocId),
}

/// Pure node diff for systemd units.
///
/// - `desired == Run` and not running locally -> `PullAndStart`
/// - `desired == Drain` -> no-op (keep running while ingress drains traffic)
/// - `desired == Stop` or unknown to `ClusterState` -> `StopAndClean`
pub fn diff_units(
    state: &ClusterState,
    my_node_id: NodeId,
    local_units: &BTreeSet<AllocId>,
) -> Vec<UnitAction> {
    let mut actions = Vec::new();

    for alloc in state.allocs.values().filter(|a| a.node_id == my_node_id) {
        match alloc.desired {
            AllocDesired::Run => {
                if !local_units.contains(&alloc.id) {
                    actions.push(UnitAction::PullAndStart(Box::new(alloc.clone())));
                }
            }
            AllocDesired::Drain { .. } => {}
            AllocDesired::Stop => {
                if local_units.contains(&alloc.id) {
                    actions.push(UnitAction::StopAndClean(alloc.id));
                }
            }
        }
    }

    for &local_id in local_units {
        let still_owned = state
            .allocs
            .get(&local_id)
            .is_some_and(|a| a.node_id == my_node_id);
        if !still_owned {
            actions.push(UnitAction::StopAndClean(local_id));
        }
    }

    actions
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WgPeer {
    pub pubkey: String,
    pub wg_ip: WgIp,
    pub endpoint: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WgAction {
    UpsertPeer(WgPeer),
    RemovePeer(String),
}

/// Convert a peer's `control_addr` (e.g. `198.51.100.1:7401`) into its WireGuard UDP endpoint.
pub fn wg_endpoint_from_control(control_addr: &str, wg_port: u16) -> String {
    let host = control_addr
        .rsplit_once(':')
        .map_or(control_addr, |(h, _)| h);
    format!("{host}:{wg_port}")
}

/// Pure node diff for the local WireGuard `alakir0` interface.
pub fn diff_wg(
    state: &ClusterState,
    my_node_id: NodeId,
    wg_port: u16,
    local_peers: &BTreeMap<String, WgPeer>,
) -> Vec<WgAction> {
    let mut desired: BTreeMap<String, WgPeer> = BTreeMap::new();
    for (&id, node) in &state.nodes {
        if id == my_node_id {
            continue;
        }
        desired.insert(
            node.wg_pubkey.clone(),
            WgPeer {
                pubkey: node.wg_pubkey.clone(),
                wg_ip: node.wg_ip,
                endpoint: wg_endpoint_from_control(&node.control_addr, wg_port),
            },
        );
    }

    let mut actions = Vec::new();
    for (pubkey, peer) in &desired {
        if local_peers.get(pubkey) != Some(peer) {
            actions.push(WgAction::UpsertPeer(peer.clone()));
        }
    }
    for pubkey in local_peers.keys() {
        if !desired.contains_key(pubkey) {
            actions.push(WgAction::RemovePeer(pubkey.clone()));
        }
    }
    actions
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Backend {
    pub alloc_id: AllocId,
    pub node_id: NodeId,
    pub wg_ip: WgIp,
    pub port: u16,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RoutingTable {
    pub routes: BTreeMap<(Domain, String), Vec<Backend>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ServiceEndpoint {
    pub name: ServiceName,
    pub vip: WgIp,
    pub port: u16,
    pub backends: Vec<Backend>,
}

/// Deterministic internal VIP in `10.101.1.1` .. `10.101.254.254` derived purely from service name.
/// Identical across every node with zero Raft coordination.
pub fn service_vip(name: &ServiceName) -> WgIp {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in name.0.as_bytes() {
        hash ^= b as u64;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    let idx = (hash % (254 * 254)) as u32;
    let c = ((idx / 254) + 1) as u8;
    let d = ((idx % 254) + 1) as u8;
    WgIp([10, 101, c, d])
}

fn routable_backend(state: &ClusterState, alloc: &Alloc) -> Option<Backend> {
    if alloc.kind != AllocKind::Service
        || alloc.desired != AllocDesired::Run
        || alloc.observed != AllocObserved::Healthy
    {
        return None;
    }
    let node = state.nodes.get(&alloc.node_id)?;
    if node.status == NodeStatus::Down {
        return None;
    }
    Some(Backend {
        alloc_id: alloc.id,
        node_id: alloc.node_id,
        wg_ip: node.wg_ip,
        port: alloc.port,
    })
}

/// Pure ingress routing table derived from `ClusterState`.
///
/// Only includes allocations where `desired == Run && observed == Healthy && node.status != Down`.
/// Allowing `Draining` nodes keeps existing healthy allocs routable until their replacements
/// on `Ready` nodes become healthy and `reconcile` flips the old allocs to `AllocDesired::Drain`.
pub fn derive_routes(state: &ClusterState) -> RoutingTable {
    let mut routes: BTreeMap<(Domain, String), Vec<Backend>> = BTreeMap::new();

    for alloc in state.allocs.values() {
        let Some(backend) = routable_backend(state, alloc) else {
            continue;
        };
        for route in &alloc.spec.routes {
            routes
                .entry((route.host.clone(), route.path_prefix.clone()))
                .or_default()
                .push(backend.clone());
        }
    }

    RoutingTable { routes }
}

/// Pure internal service discovery map (`<service>.alakir` -> deterministic VIP + healthy backends).
pub fn derive_service_map(state: &ClusterState) -> BTreeMap<ServiceName, ServiceEndpoint> {
    let mut map: BTreeMap<ServiceName, ServiceEndpoint> = state
        .services
        .values()
        .map(|svc| {
            (
                svc.name.clone(),
                ServiceEndpoint {
                    name: svc.name.clone(),
                    vip: service_vip(&svc.name),
                    port: svc.spec.effective_internal_port(),
                    backends: Vec::new(),
                },
            )
        })
        .collect();

    for alloc in state.allocs.values() {
        let Some(backend) = routable_backend(state, alloc) else {
            continue;
        };
        if let Some(ep) = map.get_mut(&alloc.service) {
            ep.backends.push(backend);
        }
    }

    // Managed Postgres databases: `pg-<name>.alakir:5432` routes EXCLUSIVELY to the single
    // healthy active holder of `Lease("pg/<name>/primary")` (zero split-brain routing!).
    for db in state.databases.values() {
        let svc_name = pg_service_name(&db.spec.name);
        let mut backends = Vec::new();
        if let Some((primary_id, _fence_token)) = active_primary(state, db)
            && let Some(node) = state.nodes.get(&primary_id)
        {
            backends.push(Backend {
                alloc_id: AllocId(0),
                node_id: primary_id,
                wg_ip: node.wg_ip,
                port: db.spec.pg_port,
            });
        }
        map.insert(
            svc_name.clone(),
            ServiceEndpoint {
                name: svc_name,
                vip: service_vip(&pg_service_name(&db.spec.name)),
                port: PG_VIP_PORT,
                backends,
            },
        );
    }

    map
}
