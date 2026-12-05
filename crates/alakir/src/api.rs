use std::collections::BTreeMap;
use std::io;

use alakir_core::capabilities::Capabilities;
use alakir_core::diff::{Backend, ServiceEndpoint};
use alakir_core::do_shard::{ObjectKey, StepCommit};
use alakir_core::state::ClusterState;
use alakir_core::types::{
    AllocId, CasDigest, ConcurrencyPolicy, Database, DbName, DoClassSpec, DoShardSpec, Domain,
    JobSpec, NodeId, NodeRole, PgSpec, Resources, SecretName, ServiceName, ServiceSpec, ShardId,
    WgIp, WorkerName, WorkerRoute, WorkerSpec,
};
use alakir_sdk::{HttpRequest as SdkHttpRequest, HttpResponse as SdkHttpResponse};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::http::http_request_with_auth;
use crate::pg_archive::S3CostSnapshot;
use crate::runtime::{HostMetrics, UnitMetrics};
use crate::tls::NodeCert;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RouteView {
    pub host: Domain,
    pub path_prefix: String,
    pub backends: Vec<Backend>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StateResponse {
    pub node_id: NodeId,
    pub is_leader: bool,
    /// True when this node is Leader, has committed an entry in its current term (Ongaro §5.4.2/§8),
    /// and has applied all entries through `commit_index`.
    #[serde(default)]
    pub leader_ready: bool,
    pub leader_id: Option<NodeId>,
    pub term: u64,
    pub applied_index: u64,
    #[serde(default)]
    pub durable_applied_index: u64,
    #[serde(default)]
    pub voters: Vec<NodeId>,
    #[serde(default)]
    pub learners: Vec<NodeId>,
    pub state: ClusterState,
    pub routes: Vec<RouteView>,
    #[serde(default)]
    pub service_endpoints: BTreeMap<ServiceName, ServiceEndpoint>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RollbackRequest {
    pub name: ServiceName,
    pub target_generation: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SetSecretRequest {
    pub value: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpsertCronRequest {
    pub schedule: String,
    pub job: JobSpec,
    #[serde(default)]
    pub concurrency: ConcurrencyPolicy,
    #[serde(default)]
    pub paused: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KvCasRequest {
    #[serde(default)]
    pub expected_version: Option<u64>,
    pub value: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LeaseAcquireRequest {
    pub name: String,
    pub holder: String,
    pub ttl_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LeaseRenewRequest {
    pub name: String,
    pub holder: String,
    pub fence_token: u64,
    pub ttl_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LeaseReleaseRequest {
    pub name: String,
    pub holder: String,
    pub fence_token: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DatabaseView {
    pub database: Database,
    pub vip: WgIp,
    pub port: u16,
    pub active_primary: Option<NodeId>,
    pub fence_token: u64,
    pub lease_expires_at_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DatabaseUrlResponse {
    pub name: DbName,
    pub url: String,
    pub vip: WgIp,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateBranchRequest {
    pub name: String,
    #[serde(default = "default_main_branch")]
    pub parent: String,
    #[serde(default)]
    pub fork_lsn: Option<u64>,
}

fn default_main_branch() -> String {
    "main".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SqlQueryRequest {
    pub sql: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PageFetchRequest {
    pub rel: u32,
    pub blkno: u32,
    #[serde(default)]
    pub lsn: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PageFetchResponse {
    pub lsn: u64,
    pub page_b64: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct GcRequest {
    #[serde(default)]
    pub pitr_horizons: BTreeMap<String, u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GcResponse {
    pub deleted_layers: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BranchView {
    pub meta: alakir_core::types::PgBranch,
    pub storage: Option<crate::neon::NeonBranchStatus>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogsResponse {
    pub service: ServiceName,
    pub logs: BTreeMap<AllocId, String>,
}

/// Live usage and capacity snapshot for a single bounded LRU cache on a node.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CacheUsage {
    pub used: u64,
    pub capacity: u64,
    pub usage_pct: f64,
    pub entries: usize,
    pub unit: String,
}

impl CacheUsage {
    pub fn new(used: u64, capacity: u64, entries: usize, unit: impl Into<String>) -> Self {
        let usage_pct = if capacity == 0 {
            0.0
        } else {
            ((used as f64 / capacity as f64) * 100.0 * 10.0).round() / 10.0
        };
        Self {
            used,
            capacity,
            usage_pct,
            entries,
            unit: unit.into(),
        }
    }
}

/// Aggregated cache usage across CAS disk LRU, Mini-Neon compute/PageServer, and DO shards.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct NodeCacheMetrics {
    pub cas_disk: CacheUsage,
    pub neon_page_cache: CacheUsage,
    pub neon_layer_cache: CacheUsage,
    pub do_layer_cache: CacheUsage,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MetricsResponse {
    pub node_id: NodeId,
    pub timestamp_ms: u64,
    pub host: HostMetrics,
    pub allocs: BTreeMap<AllocId, UnitMetrics>,
    #[serde(default)]
    pub caches: NodeCacheMetrics,
    #[serde(default)]
    pub s3_cost: S3CostSnapshot,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterS3CostResponse {
    pub timestamp_ms: u64,
    pub cluster_total: S3CostSnapshot,
    pub nodes: BTreeMap<NodeId, S3CostSnapshot>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JoinRequest {
    pub token: String,
    pub role: NodeRole,
    pub peer_addr: String,
    pub wg_pubkey: String,
    pub capacity: Resources,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JoinResponse {
    pub node_id: NodeId,
    pub ca_pem: String,
    pub ca_key: Option<String>,
    pub join_token: Option<String>,
    #[serde(default)]
    pub api_token: Option<String>,
    pub secrets_key_b64: String,
    pub node_cert: NodeCert,
    pub voters: Vec<NodeId>,
    pub learners: Vec<NodeId>,
    pub peer_addrs: BTreeMap<NodeId, String>,
}

/// Typed HTTP/JSON client for the Alakir node control API.
#[derive(Debug, Clone)]
pub struct ApiClient {
    addr: String,
    token: Option<String>,
}

impl ApiClient {
    pub fn new(addr: impl Into<String>) -> Self {
        Self {
            addr: addr.into(),
            token: None,
        }
    }

    pub fn with_token(mut self, token: Option<String>) -> Self {
        self.token = token;
        self
    }

    pub async fn get_raw(&self, path: &str) -> io::Result<Vec<u8>> {
        self.call("GET", path, None).await
    }

    pub async fn get<R: DeserializeOwned>(&self, path: &str) -> io::Result<R> {
        let bytes = self.call("GET", path, None).await?;
        serde_json::from_slice(&bytes).map_err(io::Error::other)
    }

    pub async fn post<B: Serialize, R: DeserializeOwned>(
        &self,
        path: &str,
        body: &B,
    ) -> io::Result<R> {
        let payload = serde_json::to_vec(body).map_err(io::Error::other)?;
        let bytes = self.call("POST", path, Some(&payload)).await?;
        serde_json::from_slice(&bytes).map_err(io::Error::other)
    }

    pub async fn post_json<B: Serialize>(&self, path: &str, body: &B) -> io::Result<()> {
        let payload = serde_json::to_vec(body).map_err(io::Error::other)?;
        let _ = self.call("POST", path, Some(&payload)).await?;
        Ok(())
    }

    pub async fn post_empty(&self, path: &str) -> io::Result<()> {
        let _ = self.call("POST", path, None).await?;
        Ok(())
    }

    pub async fn put<B: Serialize>(&self, path: &str, body: &B) -> io::Result<()> {
        let payload = serde_json::to_vec(body).map_err(io::Error::other)?;
        let _ = self.call("PUT", path, Some(&payload)).await?;
        Ok(())
    }

    pub async fn put_res<B: Serialize, R: DeserializeOwned>(
        &self,
        path: &str,
        body: &B,
    ) -> io::Result<R> {
        let payload = serde_json::to_vec(body).map_err(io::Error::other)?;
        let bytes = self.call("PUT", path, Some(&payload)).await?;
        serde_json::from_slice(&bytes).map_err(io::Error::other)
    }

    pub async fn delete(&self, path: &str) -> io::Result<()> {
        let _ = self.call("DELETE", path, None).await?;
        Ok(())
    }

    pub async fn post_raw_bytes(&self, path: &str, body: &[u8]) -> io::Result<Vec<u8>> {
        self.call("POST", path, Some(body)).await
    }

    pub async fn get_raw_bytes(&self, path: &str) -> io::Result<Vec<u8>> {
        self.call("GET", path, None).await
    }

    pub async fn head(&self, path: &str) -> io::Result<bool> {
        let resp =
            http_request_with_auth(&self.addr, "HEAD", path, None, self.token.as_deref()).await?;
        if (200..300).contains(&resp.status) {
            Ok(true)
        } else if resp.status == 404 {
            Ok(false)
        } else {
            Err(io::Error::other(format!(
                "HTTP {}: {}",
                resp.status,
                String::from_utf8_lossy(&resp.body)
            )))
        }
    }

    async fn call(&self, method: &str, path: &str, body: Option<&[u8]>) -> io::Result<Vec<u8>> {
        let resp =
            http_request_with_auth(&self.addr, method, path, body, self.token.as_deref()).await?;
        if (200..300).contains(&resp.status) {
            Ok(resp.body)
        } else {
            Err(io::Error::other(format!(
                "HTTP {}: {}",
                resp.status,
                String::from_utf8_lossy(&resp.body)
            )))
        }
    }
}

// ── Content-Addressable Store (CAS) API DTOs ──────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CasPutResponse {
    pub digest: CasDigest,
    pub len: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CasMissingRequest {
    pub digests: Vec<CasDigest>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CasMissingResponse {
    pub missing: Vec<CasDigest>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CasGcRequest {
    #[serde(default)]
    pub grace_window_ms: Option<u64>,
}

// ── Workers & Durable Objects API DTOs ────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeployWorkerRequest {
    pub name: WorkerName,
    /// Preferred: pre-uploaded S3 CAS digest of the Wasm module.
    #[serde(default)]
    pub wasm_digest: Option<CasDigest>,
    /// Byte length of the Wasm module when deploying by `wasm_digest`.
    #[serde(default)]
    pub wasm_len: Option<u64>,
    /// Legacy fallback: base64-encoded Wasm bytes (stored into CAS by the leader before Raft commit).
    #[serde(default)]
    pub wasm_b64: Option<String>,
    /// Optional CAS digest of the static assets manifest JSON.
    #[serde(default)]
    pub assets_digest: Option<CasDigest>,
    #[serde(default)]
    pub routes: Vec<WorkerRoute>,
    #[serde(default)]
    pub do_classes: Vec<DoClassSpec>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    #[serde(default)]
    pub secret_env: BTreeMap<String, SecretName>,
    #[serde(default)]
    pub required_secrets: Vec<SecretName>,
    #[serde(default)]
    pub databases: Vec<DbName>,
    #[serde(default)]
    pub max_fuel: Option<u64>,
    #[serde(default)]
    pub max_memory_mb: Option<u32>,
    #[serde(default)]
    pub reply_timeout_ms: Option<u64>,
    #[serde(default)]
    pub capabilities: Option<Capabilities>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerView {
    pub name: WorkerName,
    pub generation: u64,
    pub wasm_digest: CasDigest,
    pub wasm_len: u64,
    #[serde(default)]
    pub assets_digest: Option<CasDigest>,
    pub routes: Vec<WorkerRoute>,
    pub do_classes: Vec<DoClassSpec>,
    #[serde(default)]
    pub max_fuel: Option<u64>,
    #[serde(default)]
    pub max_memory_mb: Option<u32>,
    #[serde(default)]
    pub reply_timeout_ms: Option<u64>,
    #[serde(default)]
    pub capabilities: Option<Capabilities>,
    pub created_at_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkersListResponse {
    pub workers: Vec<WorkerView>,
    pub shards: Vec<DoShardSpec>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DoHttpCallRequest {
    pub request: SdkHttpRequest,
    #[serde(default)]
    pub timeout_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DoHttpCallResponse {
    pub lsn: u64,
    pub response: SdkHttpResponse,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DoCallRequest {
    #[serde(default)]
    pub from: Option<ObjectKey>,
    pub payload_b64: String,
    #[serde(default)]
    pub timeout_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DoCallResponse {
    pub lsn: u64,
    pub payload_b64: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerLogEntryView {
    pub ts_ms: u64,
    pub worker: WorkerName,
    pub class: String,
    pub object_id: Option<String>,
    pub level: alakir_sdk::LogLevel,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerLogsResponse {
    pub worker: WorkerName,
    pub entries: Vec<WorkerLogEntryView>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DoViewResponse {
    pub lsn: u64,
    pub response: Option<SdkHttpResponse>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DoStateResponse {
    pub lsn: u64,
    pub state_b64: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DoEnqueueRequest {
    pub key: ObjectKey,
    #[serde(default)]
    pub dedup: Option<(ObjectKey, u64)>,
    #[serde(default)]
    pub payload_b64: Option<String>,
    #[serde(default)]
    pub payload_cas: Option<CasDigest>,
    #[serde(default)]
    pub payload_len: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DoPutStateRequest {
    pub state_b64: String,
    #[serde(default)]
    pub expected_lsn: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DoForkRequest {
    pub dst_id: String,
    #[serde(default)]
    pub lsn: Option<u64>,
    #[serde(default)]
    pub override_state_b64: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DoForkResponse {
    pub src: ObjectKey,
    pub dst: ObjectKey,
    pub src_lsn: u64,
    pub dst_lsn: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DoEvictResponse {
    pub key: ObjectKey,
    pub evicted: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DoCompactResponse {
    pub shard_id: ShardId,
    pub flushed_objects: usize,
    pub compacted: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DoRawStepRequest {
    pub commit: StepCommit,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DoRawStepResponse {
    pub status: String,
    #[serde(default)]
    pub lsn: Option<u64>,
    #[serde(default)]
    pub current_token: Option<u64>,
    #[serde(default)]
    pub current_lsn: Option<u64>,
}

// ── Unified App Bundle Deploy & `alakir run` DTOs ─────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CronDeploySpec {
    pub name: String,
    pub schedule: String,
    pub job: JobSpec,
    #[serde(default)]
    pub concurrency: ConcurrencyPolicy,
    #[serde(default)]
    pub paused: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AppDeployRequest {
    #[serde(default)]
    pub databases: Vec<PgSpec>,
    #[serde(default)]
    pub services: Vec<ServiceSpec>,
    #[serde(default)]
    pub workers: Vec<WorkerSpec>,
    #[serde(default)]
    pub jobs: Vec<JobSpec>,
    #[serde(default)]
    pub crons: Vec<CronDeploySpec>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppDeployResponse {
    pub ok: bool,
    pub databases: usize,
    pub services: usize,
    pub workers: usize,
    pub jobs: usize,
    pub crons: usize,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RunJobByNameRequest {
    #[serde(default)]
    pub env: BTreeMap<String, String>,
}

/// Compact batch lookup request for `POST /v1/jobs/status` (avoids full `/v1/state` polls).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct JobStatusBatchRequest {
    #[serde(default)]
    pub ids: Vec<u64>,
}

/// Lightweight per-job status view returned by `POST /v1/jobs/status` & `GET /v1/jobs/<id>`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobStatusEntry {
    pub id: u64,
    pub status: alakir_core::types::JobStatus,
    pub node_id: Option<NodeId>,
    pub attempts: u32,
    pub finished_at_ms: Option<u64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct JobStatusBatchResponse {
    pub next_job_id: u64,
    pub jobs: BTreeMap<u64, JobStatusEntry>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RunWorkloadRequest {
    #[serde(default)]
    pub id: Option<String>,
    #[serde(default)]
    pub input: Option<String>,
    #[serde(default)]
    pub input_b64: Option<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    #[serde(default)]
    pub async_mode: bool,
    #[serde(default)]
    pub timeout_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunWorkloadResponse {
    pub kind: String,
    pub name: String,
    #[serde(default)]
    pub job_run_id: Option<u64>,
    #[serde(default)]
    pub worker: Option<String>,
    #[serde(default)]
    pub class: Option<String>,
    #[serde(default)]
    pub id: Option<String>,
    #[serde(default)]
    pub lsn: Option<u64>,
    #[serde(default)]
    pub output_utf8: Option<String>,
    #[serde(default)]
    pub output_b64: Option<String>,
}
