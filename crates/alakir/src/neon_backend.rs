//! Bridges `NeonCompute` (stateless page-cached SQL + `pgwire`) with the Alakir daemon's
//! Multi-Raft Safekeeper, S3 LSM PageServer, and Chubby Lease state — completely non-blocking.

use std::collections::BTreeMap;
use std::io;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use alakir_core::safekeeper::{CommittedWalEntry, Lsn, PageId, WalEntry};
use alakir_core::state::{ClusterState, Command};
use alakir_core::types::{BranchName, DbName, NodeId, PgComputeState};
use base64::Engine as _;
use tokio::sync::{mpsc, oneshot, watch};

use crate::api::{ApiClient, PageFetchRequest, PageFetchResponse};
use crate::neon::{NeonBranchStatus, SafekeeperAppendResult, SharedNeonStorage};
use crate::neon_compute::NeonComputeBackend;
use crate::runtime::BoxFuture;

/// Lock-free snapshot of ClusterState fields needed by stateless Neon compute tasks.
#[derive(Debug, Clone)]
pub struct NeonClusterSnapshot {
    pub node_id: NodeId,
    pub api_token: Option<String>,
    /// Peer HTTP API addresses keyed by NodeId (from `_api_addr` node label).
    pub api_addrs: BTreeMap<NodeId, String>,
    /// Active unexpired branch leases `(db, branch) -> (fence_token, holder_id, expires_at_ms)`.
    pub branch_leases: BTreeMap<(DbName, BranchName), (u64, String, u64)>,
    /// Current branch compute states & reported committed LSNs.
    pub branch_states: BTreeMap<(DbName, BranchName), (PgComputeState, Lsn)>,
}

impl NeonClusterSnapshot {
    pub fn from_state(node_id: NodeId, api_token: Option<String>, state: &ClusterState) -> Self {
        let mut api_addrs = BTreeMap::new();
        for node in state.nodes.values() {
            if let Some(addr) = node.labels.get("_api_addr") {
                api_addrs.insert(node.id, addr.clone());
            }
        }
        let mut branch_leases = BTreeMap::new();
        let mut branch_states = BTreeMap::new();
        for db in state.databases.values() {
            for (br_name, br) in &db.branches {
                branch_states.insert(
                    (db.spec.name.clone(), br_name.clone()),
                    (br.compute_state, br.committed_lsn),
                );
                let lname = neon_branch_lease_name(&db.spec.name, br_name);
                if let Some(l) = state.leases.get(&lname) {
                    branch_leases.insert(
                        (db.spec.name.clone(), br_name.clone()),
                        (l.fence_token, l.holder.clone(), l.expires_at_ms),
                    );
                }
            }
        }
        Self {
            node_id,
            api_token,
            api_addrs,
            branch_leases,
            branch_states,
        }
    }
}

pub fn neon_branch_lease_name(db: &DbName, branch: &BranchName) -> String {
    format!("pg/{}/{}/primary", db.0, branch.0)
}

/// Async requests sent from `DaemonNeonBackend` to the main daemon Raft/Safekeeper loop.
pub enum NeonDaemonReq {
    SubmitCommand(Box<Command>),
    ProposeWal {
        db: DbName,
        branch: BranchName,
        entry: WalEntry,
        reply: oneshot::Sender<SafekeeperAppendResult>,
    },
    /// Linearizable Raft `ReadIndex` status query on the local Safekeeper leader.
    ReadStatus {
        db: DbName,
        branch: BranchName,
        reply: oneshot::Sender<Result<NeonBranchStatus, (Option<NodeId>, String)>>,
    },
}

pub struct DaemonNeonBackend {
    storage: SharedNeonStorage,
    state_rx: watch::Receiver<Arc<NeonClusterSnapshot>>,
    req_tx: mpsc::Sender<NeonDaemonReq>,
}

impl DaemonNeonBackend {
    pub fn new(
        storage: SharedNeonStorage,
        state_rx: watch::Receiver<Arc<NeonClusterSnapshot>>,
        req_tx: mpsc::Sender<NeonDaemonReq>,
    ) -> Self {
        Self {
            storage,
            state_rx,
            req_tx,
        }
    }

    fn now_ms() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64
    }

    async fn wait_for_active_lease(&self, db: &DbName, branch: &BranchName) -> io::Result<u64> {
        let key = (db.clone(), branch.clone());
        let deadline = tokio::time::Instant::now() + Duration::from_secs(6);
        let mut wake_sent = false;
        loop {
            let snap = self.state_rx.borrow().clone();
            let now = Self::now_ms();
            let comp_state = snap
                .branch_states
                .get(&key)
                .map(|(s, _)| *s)
                .unwrap_or(PgComputeState::Active);
            if matches!(
                comp_state,
                PgComputeState::Suspended | PgComputeState::Suspending
            ) && !wake_sent
            {
                wake_sent = true;
                let _ = self
                    .req_tx
                    .send(NeonDaemonReq::SubmitCommand(Box::new(
                        Command::SetDbComputeState {
                            db: db.clone(),
                            branch: branch.clone(),
                            state: PgComputeState::Waking,
                            now_ms: now,
                        },
                    )))
                    .await;
            }
            if comp_state == PgComputeState::Active
                && let Some(&(tok, _, exp)) = snap.branch_leases.get(&key)
                && tok > 0
                && now < exp
            {
                return Ok(tok);
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!(
                        "timed out waiting for active compute lease on {}/{}",
                        db.0, branch.0
                    ),
                ));
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    }

    async fn peer_api_client(&self, node_id: NodeId) -> Option<ApiClient> {
        let snap = self.state_rx.borrow().clone();
        let addr = snap.api_addrs.get(&node_id)?.clone();
        Some(ApiClient::new(addr).with_token(snap.api_token.clone()))
    }
}

impl NeonComputeBackend for DaemonNeonBackend {
    fn ensure_awake<'a>(
        &'a self,
        db: &'a DbName,
        branch: &'a BranchName,
    ) -> BoxFuture<'a, io::Result<()>> {
        Box::pin(async move {
            let _ = self.wait_for_active_lease(db, branch).await?;
            Ok(())
        })
    }

    fn fence_token<'a>(
        &'a self,
        db: &'a DbName,
        branch: &'a BranchName,
    ) -> BoxFuture<'a, io::Result<u64>> {
        Box::pin(async move { self.wait_for_active_lease(db, branch).await })
    }

    fn committed_lsn<'a>(
        &'a self,
        db: &'a DbName,
        branch: &'a BranchName,
    ) -> BoxFuture<'a, io::Result<Lsn>> {
        Box::pin(async move {
            // Strictly linearizable Raft `ReadIndex` barrier (Ongaro §8), failing closed if no
            // quorum-confirmed Safekeeper leader is reachable (never serving stale partitioned reads!).
            let deadline = tokio::time::Instant::now() + Duration::from_millis(1800);
            let path = format!(
                "/v1/databases/{}/branches/{}/lsn?linearizable=1",
                db.0, branch.0
            );
            let my_id = self.state_rx.borrow().node_id;

            loop {
                let (reply_tx, reply_rx) = oneshot::channel();
                if self
                    .req_tx
                    .send(NeonDaemonReq::ReadStatus {
                        db: db.clone(),
                        branch: branch.clone(),
                        reply: reply_tx,
                    })
                    .await
                    .is_err()
                {
                    return Err(io::Error::other("daemon shutting down"));
                }
                let leader_hint =
                    match tokio::time::timeout(Duration::from_millis(450), reply_rx).await {
                        Ok(Ok(Ok(status))) => return Ok(status.committed_lsn),
                        Ok(Ok(Err((hint, _)))) => hint,
                        _ => None,
                    };

                // Not local leader (or local ReadIndex timed out because we're a partitioned
                // deposed leader): query the Safekeeper leader (and fallback peers) with
                // `?linearizable=1`!
                let snap = self.state_rx.borrow().clone();
                let mut candidates: Vec<NodeId> = Vec::new();
                if let Some(lid) = leader_hint
                    && lid != my_id
                {
                    candidates.push(lid);
                }
                for &pid in snap.api_addrs.keys() {
                    if pid != my_id && !candidates.contains(&pid) {
                        candidates.push(pid);
                    }
                }
                for pid in candidates {
                    if let Some(client) = self.peer_api_client(pid).await
                        && let Ok(Ok(remote)) = tokio::time::timeout(
                            Duration::from_millis(450),
                            client.get::<NeonBranchStatus>(&path),
                        )
                        .await
                    {
                        return Ok(remote.committed_lsn);
                    }
                }

                if tokio::time::Instant::now() >= deadline {
                    return Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        format!(
                            "no reachable linearizable safekeeper leader for {}/{}",
                            db.0, branch.0
                        ),
                    ));
                }
                tokio::time::sleep(Duration::from_millis(40)).await;
            }
        })
    }

    fn get_page<'a>(
        &'a self,
        db: &'a DbName,
        branch: &'a BranchName,
        page_id: PageId,
        lsn: Option<Lsn>,
    ) -> BoxFuture<'a, io::Result<(Lsn, Vec<u8>)>> {
        Box::pin(async move {
            // Fast path: serve locally from our S3-backed LSM PageServer + local Safekeeper tail.
            let local_res = {
                let mut guard = self.storage.lock().await;
                guard.get_page_at_lsn(db, branch, page_id, lsn).await
            };
            if let Ok(pair) = local_res {
                return Ok(pair);
            }
            // Fallback (e.g. brand-new stateless node or S3-partitioned follower whose local
            // PageServer hasn't caught up to `lsn` yet): fetch the exact page via HTTP `GetPage@LSN`
            // from the Safekeeper leader (or any caught-up peer)!
            let my_id = self.state_rx.borrow().node_id;
            let leader_id = {
                let guard = self.storage.lock().await;
                guard.safekeeper_leader(db, branch)
            };
            let snap = self.state_rx.borrow().clone();
            let mut candidates: Vec<NodeId> = Vec::new();
            if let Some(lid) = leader_id
                && lid != my_id
            {
                candidates.push(lid);
            }
            for &pid in snap.api_addrs.keys() {
                if pid != my_id && !candidates.contains(&pid) {
                    candidates.push(pid);
                }
            }
            let path = format!("/v1/databases/{}/branches/{}/page", db.0, branch.0);
            let req = PageFetchRequest {
                rel: page_id.rel,
                blkno: page_id.blkno,
                lsn,
            };
            let mut last_gc_err: Option<io::Error> = None;
            for pid in candidates {
                if let Some(client) = self.peer_api_client(pid).await {
                    match tokio::time::timeout(
                        Duration::from_millis(600),
                        client.post::<PageFetchRequest, PageFetchResponse>(&path, &req),
                    )
                    .await
                    {
                        Ok(Ok(resp)) => {
                            if let Ok(bytes) =
                                base64::engine::general_purpose::STANDARD.decode(&resp.page_b64)
                            {
                                return Ok((resp.lsn, bytes));
                            }
                        }
                        Ok(Err(e)) if e.to_string().contains("lsn_gc:") => {
                            last_gc_err =
                                Some(io::Error::new(io::ErrorKind::InvalidData, e.to_string()));
                        }
                        _ => {}
                    }
                }
            }
            if let Some(gc_err) = last_gc_err {
                return Err(gc_err);
            }
            local_res
        })
    }

    fn append_wal<'a>(
        &'a self,
        db: &'a DbName,
        branch: &'a BranchName,
        entry: WalEntry,
    ) -> BoxFuture<'a, Result<CommittedWalEntry, String>> {
        Box::pin(async move {
            let extra_secs = (entry.records.len() as u64 / 256).min(14);
            let deadline = tokio::time::Instant::now() + Duration::from_secs(6 + extra_secs);
            loop {
                let (reply_tx, reply_rx) = oneshot::channel();
                if self
                    .req_tx
                    .send(NeonDaemonReq::ProposeWal {
                        db: db.clone(),
                        branch: branch.clone(),
                        entry: entry.clone(),
                        reply: reply_tx,
                    })
                    .await
                    .is_err()
                {
                    return Err("daemon shutting down".into());
                }
                match reply_rx.await {
                    Ok(SafekeeperAppendResult::Committed(c)) => return Ok(c),
                    Ok(SafekeeperAppendResult::Fenced {
                        attempted_token,
                        current_token,
                    }) => {
                        return Err(format!(
                            "fenced: stale compute token {attempted_token} < safekeeper token {current_token}"
                        ));
                    }
                    Ok(SafekeeperAppendResult::LsnConflict {
                        expected_lsn,
                        current_lsn,
                    }) => {
                        return Err(format!(
                            "lsn_conflict: expected {expected_lsn}, current {current_lsn}"
                        ));
                    }
                    Ok(SafekeeperAppendResult::NotLeader { leader_id }) => {
                        // Transparently forward fenced WAL batch to the Safekeeper Raft leader!
                        if let Some(lid) = leader_id
                            && lid != self.state_rx.borrow().node_id
                            && let Some(client) = self.peer_api_client(lid).await
                        {
                            let path = format!("/v1/databases/{}/branches/{}/wal", db.0, branch.0);
                            match client
                                .post::<WalEntry, CommittedWalEntry>(&path, &entry)
                                .await
                            {
                                Ok(committed) => return Ok(committed),
                                Err(e)
                                    if e.to_string().contains("fenced:")
                                        || e.to_string().contains("lsn_conflict:") =>
                                {
                                    return Err(e.to_string());
                                }
                                Err(_) => {}
                            }
                        }
                    }
                    Ok(SafekeeperAppendResult::Error(e)) => {
                        // Pure stateless compute node (not a Safekeeper storage voter for this DB):
                        // transparently forward fenced WAL batch across cluster peers until the
                        // Safekeeper Raft leader commits it!
                        if e.contains("safekeeper group not found") {
                            let snap = self.state_rx.borrow().clone();
                            let my_id = snap.node_id;
                            let path = format!("/v1/databases/{}/branches/{}/wal", db.0, branch.0);
                            for &pid in snap.api_addrs.keys() {
                                if pid == my_id {
                                    continue;
                                }
                                if let Some(client) = self.peer_api_client(pid).await {
                                    match client
                                        .post::<WalEntry, CommittedWalEntry>(&path, &entry)
                                        .await
                                    {
                                        Ok(committed) => return Ok(committed),
                                        Err(fe)
                                            if fe.to_string().contains("fenced:")
                                                || fe.to_string().contains("lsn_conflict:") =>
                                        {
                                            return Err(fe.to_string());
                                        }
                                        Err(_) => {}
                                    }
                                }
                            }
                        }
                        if tokio::time::Instant::now() >= deadline {
                            return Err(e);
                        }
                    }
                    Err(_) => return Err("safekeeper proposal canceled".into()),
                }
                if tokio::time::Instant::now() >= deadline {
                    return Err("timed out waiting for safekeeper quorum commit".into());
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
    }
}
