//! Pure, deterministic Managed Postgres HA state machine (Level 1).
//!
//! Built directly on top of Alakir's Chubby Leases (strictly monotonic fencing tokens)
//! and `.alakir` L4 VIPs:
//! - At most one primary holds `Lease("pg/<db>/primary")` and is routable on `pg-<db>.alakir:5432`.
//! - Primaries self-fence strictly before lease expiry using a local monotonic deadline.
//! - On lease expiry, the surviving standby with the highest replicated WAL LSN promotes first.
//! - Healed former primaries detect `lease.fence_token > local_fence_token` and rewind to follow.

use std::cmp::Reverse;

use crate::state::ClusterState;
use crate::types::{Database, DbName, NodeId, NodeStatus, PgRole, ServiceName};

pub const PG_VIP_PORT: u16 = 5432;
const STANDBY_BACKOFF_STEP_MS: u64 = 500;

pub fn pg_lease_name(name: &DbName) -> String {
    format!("pg/{}/primary", name.0)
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

pub fn pg_app_name(node_id: NodeId) -> String {
    format!("alakir_n{}", node_id.0)
}

/// Format Postgres `synchronous_standby_names` for RPO=0 sync commits when `replicas >= 2`.
pub fn format_sync_standby_names(standbys: &[String]) -> String {
    if standbys.is_empty() {
        return String::new();
    }
    let quoted: Vec<String> = standbys.iter().map(|s| format!("\"{s}\"")).collect();
    format!("ANY 1 ({})", quoted.join(", "))
}

/// Return the single routable primary `(node_id, fence_token)` for `db`, if any.
///
/// Enforces single-primary safety by construction: `pg-<db>.alakir:5432` routes exclusively
/// to the active holder of `Lease("pg/<db>/primary")` whose reported `PgMemberState` confirms
/// `role == Primary && healthy && fence_token == lease.fence_token`.
pub fn active_primary(state: &ClusterState, db: &Database) -> Option<(NodeId, u64)> {
    let lease = state.leases.get(&pg_lease_name(&db.spec.name))?;
    let holder_id = parse_pg_holder(&lease.holder)?;
    if !db.members.contains(&holder_id) {
        return None;
    }
    let node = state.nodes.get(&holder_id)?;
    if node.status == NodeStatus::Down {
        return None;
    }
    let ms = db.member_states.get(&holder_id)?;
    if ms.role == PgRole::Primary && ms.healthy && ms.fence_token == lease.fence_token {
        Some((holder_id, lease.fence_token))
    } else {
        None
    }
}

/// Ephemeral local state tracked by a node's Postgres controller for one database.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PgLocalState {
    pub initialized: bool,
    pub running: bool,
    pub in_recovery: bool,
    pub wal_lsn: u64,
    pub timeline: u64,
    /// Fencing token under which this node last served as Primary (`0` if never Primary).
    pub local_fence_token: u64,
    /// Local monotonic self-fencing deadline (`T_send + lease_ttl_ms - fence_margin_ms`).
    pub local_deadline_ms: u64,
    /// Highest primary fence token this node has already rewound/synced up to.
    pub synced_fence_token: u64,
}

/// Deterministic action decided by `decide_pg_action` for a single node & database.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PgDecision {
    /// Node is not a member of this database; stop local Postgres if running.
    Stop,
    /// Immediately demote/stop local Primary (monotonic deadline expired or superseded by higher token).
    DemoteImmediate,
    /// Keep serving Primary and renew `Lease("pg/<db>/primary")` with `fence_token`.
    RenewLease {
        fence_token: u64,
        sync_standbys: Vec<String>,
    },
    /// Keep serving Primary (lease fresh).
    RunPrimary {
        fence_token: u64,
        sync_standbys: Vec<String>,
    },
    /// Former primary with stale `local_fence_token < target_fence_token` must run `pg_rewind`
    /// (falling back to `pg_basebackup`) before rejoining as standby.
    RewindAndFollow {
        primary_id: NodeId,
        target_fence_token: u64,
    },
    /// Follow `primary_id` as a hot streaming standby (bootstrapping via `pg_basebackup` if needed).
    RunStandby {
        primary_id: NodeId,
        target_fence_token: u64,
    },
    /// Lease is absent or expired and this node is eligible by LSN rank -> acquire lease & promote.
    AcquireAndPromote,
    /// Higher-LSN standby has priority; wait briefly before fallback acquisition.
    WaitForPromotion { retry_after_ms: u64 },
}

/// Pure HA decision function executed on every tick by each node's Postgres controller.
pub fn decide_pg_action(
    state: &ClusterState,
    db: &Database,
    my_id: NodeId,
    local: &PgLocalState,
    now_ms: u64,
) -> PgDecision {
    if !db.members.contains(&my_id) {
        return PgDecision::Stop;
    }

    let lease = state.leases.get(&pg_lease_name(&db.spec.name));
    let sync_standbys: Vec<String> = if db.spec.sync_replication && db.members.len() >= 2 {
        db.members
            .iter()
            .copied()
            .filter(|&id| id != my_id)
            .map(pg_app_name)
            .collect()
    } else {
        Vec::new()
    };

    // 1. Currently serving as local Primary -> enforce strict self-fencing!
    if local.running && !local.in_recovery {
        let local_deadline_valid = local.local_fence_token > 0
            && local.local_deadline_ms > 0
            && now_ms < local.local_deadline_ms;
        let superseded = lease.is_some_and(|l| {
            l.fence_token > local.local_fence_token
                || (l.fence_token == local.local_fence_token
                    && parse_pg_holder(&l.holder) != Some(my_id))
        });
        if !local_deadline_valid || superseded {
            return PgDecision::DemoteImmediate;
        }
        let renew_lead = (db.spec.lease_ttl_ms / 2).max(500);
        if local.local_deadline_ms.saturating_sub(now_ms) <= renew_lead {
            return PgDecision::RenewLease {
                fence_token: local.local_fence_token,
                sync_standbys,
            };
        }
        return PgDecision::RunPrimary {
            fence_token: local.local_fence_token,
            sync_standbys,
        };
    }

    // 2. Not currently Primary: if an active unexpired lease exists, follow that primary!
    if let Some(l) = lease
        && !l.is_expired(now_ms)
        && let Some(primary_id) = parse_pg_holder(&l.holder)
        && db.members.contains(&primary_id)
    {
        if primary_id == my_id {
            // We crashed/stopped while holding an unexpired lease; wait for expiry or release
            // so a fresh monotonic fence_token is allocated on next promotion.
            return PgDecision::WaitForPromotion {
                retry_after_ms: l.expires_at_ms.saturating_sub(now_ms).clamp(50, 250),
            };
        }
        if local.initialized
            && local.local_fence_token > 0
            && local.local_fence_token < l.fence_token
            && local.synced_fence_token < l.fence_token
        {
            return PgDecision::RewindAndFollow {
                primary_id,
                target_fence_token: l.fence_token,
            };
        }
        return PgDecision::RunStandby {
            primary_id,
            target_fence_token: l.fence_token,
        };
    }

    // 3. No lease or lease expired -> LSN-ordered promotion!
    // Never promote an uninitialized node once the database has ever been bootstrapped!
    let cluster_has_data = db.bootstrapped
        || lease.is_some()
        || db.member_states.values().any(|ms| ms.wal_lsn > 0 || ms.timeline > 0);
    if cluster_has_data && !local.initialized {
        return PgDecision::WaitForPromotion {
            retry_after_ms: STANDBY_BACKOFF_STEP_MS,
        };
    }

    let expired_holder = lease.and_then(|l| parse_pg_holder(&l.holder));
    let rank = candidate_rank(state, db, my_id, local, expired_holder, now_ms);
    let expired_for_ms = lease.map_or(0, |l| now_ms.saturating_sub(l.expires_at_ms));
    let wait_ms = (rank as u64).saturating_mul(STANDBY_BACKOFF_STEP_MS);
    if expired_for_ms >= wait_ms {
        PgDecision::AcquireAndPromote
    } else {
        PgDecision::WaitForPromotion {
            retry_after_ms: wait_ms - expired_for_ms,
        }
    }
}

/// Compute this node's promotion priority rank (0 = highest WAL LSN among live standbys).
pub fn candidate_rank(
    state: &ClusterState,
    db: &Database,
    my_id: NodeId,
    local: &PgLocalState,
    expired_holder: Option<NodeId>,
    now_ms: u64,
) -> usize {
    let freshness_window = db.spec.lease_ttl_ms.saturating_mul(2).max(2_000);
    let mut ranked: Vec<(bool, u64, u64, Reverse<u64>, NodeId)> = Vec::new();
    for &id in &db.members {
        if id != my_id && state.node_is_down(id) {
            continue;
        }
        let is_not_expired_holder = Some(id) != expired_holder;
        let (lsn, tl) = if id == my_id {
            let rep = db.member_states.get(&id);
            (
                local.wal_lsn.max(rep.map_or(0, |m| m.wal_lsn)),
                local.timeline.max(rep.map_or(0, |m| m.timeline)),
            )
        } else if let Some(ms) = db.member_states.get(&id)
            && ms.healthy
            && now_ms.saturating_sub(ms.updated_at_ms) <= freshness_window
        {
            (ms.wal_lsn, ms.timeline)
        } else {
            (0, 0)
        };
        ranked.push((is_not_expired_holder, lsn, tl, Reverse(id.0), id));
    }
    ranked.sort_by(|a, b| {
        b.0.cmp(&a.0)
            .then_with(|| b.1.cmp(&a.1))
            .then_with(|| b.2.cmp(&a.2))
            .then_with(|| b.3.cmp(&a.3))
    });
    ranked
        .iter()
        .position(|(_, _, _, _, id)| *id == my_id)
        .unwrap_or(ranked.len())
}

/// Parse a Postgres hex LSN string (`"0/16B3748"`) into a monotonic `u64` byte offset.
pub fn parse_pg_lsn(s: &str) -> Option<u64> {
    let (hi_str, lo_str) = s.trim().split_once('/')?;
    let hi = u32::from_str_radix(hi_str, 16).ok()? as u64;
    let lo = u32::from_str_radix(lo_str, 16).ok()? as u64;
    Some((hi << 32) | lo)
}
