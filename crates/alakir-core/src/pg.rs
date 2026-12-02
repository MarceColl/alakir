//! Pure helpers for Managed Postgres (Mini-Neon) leases, VIP discovery, and active compute routing.

use crate::state::ClusterState;
use crate::types::{BranchName, Database, DbName, NodeId, NodeStatus, ServiceName};

pub const PG_VIP_PORT: u16 = 5432;

pub fn pg_lease_name(name: &DbName) -> String {
    format!("pg/{}/primary", name.0)
}

pub fn pg_branch_lease_name(name: &DbName, branch: &BranchName) -> String {
    format!("pg/{}/{}/primary", name.0, branch.0)
}

pub fn pg_service_name(name: &DbName) -> ServiceName {
    ServiceName(format!("pg-{}", name.0))
}

pub fn pg_holder_id(node_id: NodeId) -> String {
    format!("node-{}", node_id.0)
}

pub fn parse_pg_holder(holder: &str) -> Option<NodeId> {
    holder
        .strip_prefix("node-")
        .and_then(|s| s.parse::<u64>().ok())
        .map(NodeId)
}

/// Return the routable primary `(node_id, fence_token)` for `db`'s `"main"` branch, if any.
///
/// Prefers the active holder of `Lease("pg/<db>/main/primary")`, falling back to the first
/// `Ready` member node so scale-to-zero wake-on-connect works seamlessly over `.alakir` VIPs.
pub fn active_primary(state: &ClusterState, db: &Database) -> Option<(NodeId, u64)> {
    let main = BranchName::main();
    if let Some(lease) = state
        .leases
        .get(&pg_branch_lease_name(&db.spec.name, &main))
        && let Some(holder_id) = parse_pg_holder(&lease.holder)
        && let Some(node) = state.nodes.get(&holder_id)
        && node.status != NodeStatus::Down
    {
        return Some((holder_id, lease.fence_token));
    }
    if let Some(br) = db.branches.get(&main)
        && let Some(cid) = br.active_compute
        && let Some(node) = state.nodes.get(&cid)
        && node.status != NodeStatus::Down
    {
        return Some((cid, br.last_fence_token));
    }
    for &m in &db.members {
        if let Some(node) = state.nodes.get(&m)
            && node.status != NodeStatus::Down
        {
            return Some((m, 0));
        }
    }
    None
}
