//! S3 & local-filesystem object store transport used by Mini-Neon PageServers,
//! Durable Object Shards, and Alakir's Content-Addressable Store (CAS).
//!
//! Supports:
//! - `file:///path/to/store` (atomic rename, zero external services)
//! - `s3://<bucket>/<prefix>` (zero-dep AWS SigV4 HTTP PUT/GET/HEAD/LIST/DELETE over `hyper` + `ring`)

use std::collections::BTreeMap;
use std::fs;
use std::io::{self, BufReader, Read, Seek, SeekFrom};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// AWS S3 Standard pricing (USD): Class A (`PUT`/`LIST`), Class B (`GET`/`HEAD`), Storage.
pub const AWS_S3_PUT_LIST_PER_1K_USD: f64 = 0.005;
pub const AWS_S3_GET_HEAD_PER_1K_USD: f64 = 0.0004;
pub const AWS_S3_STORAGE_PER_GB_MONTH_USD: f64 = 0.023;
const SECONDS_PER_MONTH: f64 = 30.0 * 86_400.0;

#[derive(Default)]
struct AtomicOpBucket {
    puts: AtomicU64,
    lists: AtomicU64,
    gets: AtomicU64,
    range_gets: AtomicU64,
    heads: AtomicU64,
    deletes: AtomicU64,
    bytes_put: AtomicU64,
    bytes_get: AtomicU64,
}

impl AtomicOpBucket {
    fn snapshot(&self) -> S3OpCounts {
        S3OpCounts {
            puts: self.puts.load(Ordering::Relaxed),
            lists: self.lists.load(Ordering::Relaxed),
            gets: self.gets.load(Ordering::Relaxed),
            range_gets: self.range_gets.load(Ordering::Relaxed),
            heads: self.heads.load(Ordering::Relaxed),
            deletes: self.deletes.load(Ordering::Relaxed),
            bytes_put: self.bytes_put.load(Ordering::Relaxed),
            bytes_get: self.bytes_get.load(Ordering::Relaxed),
        }
    }
}

struct GlobalS3Metrics {
    started_at: Instant,
    do_shards: AtomicOpBucket,
    postgres: AtomicOpBucket,
    cas: AtomicOpBucket,
    nix_cache: AtomicOpBucket,
    raft: AtomicOpBucket,
    other: AtomicOpBucket,
}

static S3_METRICS: OnceLock<GlobalS3Metrics> = OnceLock::new();

fn s3_metrics() -> &'static GlobalS3Metrics {
    S3_METRICS.get_or_init(|| GlobalS3Metrics {
        started_at: Instant::now(),
        do_shards: AtomicOpBucket::default(),
        postgres: AtomicOpBucket::default(),
        cas: AtomicOpBucket::default(),
        nix_cache: AtomicOpBucket::default(),
        raft: AtomicOpBucket::default(),
        other: AtomicOpBucket::default(),
    })
}

fn bucket_for_key(target: &ArchiveTarget, rel_key: &str) -> &'static AtomicOpBucket {
    let m = s3_metrics();
    if rel_key == "manifest.json" || rel_key.starts_with("packs/") {
        &m.do_shards
    } else if rel_key.starts_with("cas/") {
        &m.cas
    } else if rel_key.starts_with("nix-cache/") {
        &m.nix_cache
    } else if rel_key.starts_with("raft/") {
        &m.raft
    } else if rel_key.starts_with("delta/")
        || rel_key.starts_with("image/")
        || rel_key.starts_with("timelines/")
    {
        if target.uri.contains("/shard-") {
            &m.do_shards
        } else {
            &m.postgres
        }
    } else {
        &m.other
    }
}

/// Raw S3 operation & byte transfer counters.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct S3OpCounts {
    #[serde(default)]
    pub puts: u64,
    #[serde(default)]
    pub lists: u64,
    #[serde(default)]
    pub gets: u64,
    #[serde(default)]
    pub range_gets: u64,
    #[serde(default)]
    pub heads: u64,
    #[serde(default)]
    pub deletes: u64,
    #[serde(default)]
    pub bytes_put: u64,
    #[serde(default)]
    pub bytes_get: u64,
}

impl S3OpCounts {
    pub fn add_assign(&mut self, other: &Self) {
        self.puts = self.puts.saturating_add(other.puts);
        self.lists = self.lists.saturating_add(other.lists);
        self.gets = self.gets.saturating_add(other.gets);
        self.range_gets = self.range_gets.saturating_add(other.range_gets);
        self.heads = self.heads.saturating_add(other.heads);
        self.deletes = self.deletes.saturating_add(other.deletes);
        self.bytes_put = self.bytes_put.saturating_add(other.bytes_put);
        self.bytes_get = self.bytes_get.saturating_add(other.bytes_get);
    }

    pub fn class_a_ops(&self) -> u64 {
        self.puts.saturating_add(self.lists)
    }

    pub fn class_b_ops(&self) -> u64 {
        self.gets
            .saturating_add(self.range_gets)
            .saturating_add(self.heads)
    }

    /// Accumulated AWS S3 request cost in USD for these operation counts.
    pub fn request_cost_usd(&self) -> f64 {
        let a = (self.class_a_ops() as f64 / 1000.0) * AWS_S3_PUT_LIST_PER_1K_USD;
        let b = (self.class_b_ops() as f64 / 1000.0) * AWS_S3_GET_HEAD_PER_1K_USD;
        a + b
    }
}

/// AWS S3 pricing rates included alongside cost metrics so UIs and API consumers stay self-documenting.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct S3PricingRates {
    pub pricing_model: String,
    pub put_list_per_1k_usd: f64,
    pub get_head_per_1k_usd: f64,
    pub delete_per_1k_usd: f64,
    pub storage_per_gb_month_usd: f64,
}

impl Default for S3PricingRates {
    fn default() -> Self {
        Self {
            pricing_model: "aws-s3-standard".to_string(),
            put_list_per_1k_usd: AWS_S3_PUT_LIST_PER_1K_USD,
            get_head_per_1k_usd: AWS_S3_GET_HEAD_PER_1K_USD,
            delete_per_1k_usd: 0.0,
            storage_per_gb_month_usd: AWS_S3_STORAGE_PER_GB_MONTH_USD,
        }
    }
}

/// Live S3 operation & AWS S3 Standard cost breakdown for one node (or summed across a cluster).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct S3CostSnapshot {
    #[serde(default)]
    pub uptime_secs: u64,
    #[serde(default)]
    pub total: S3OpCounts,
    /// Per-subsystem breakdown (`do_shards`, `postgres`, `cas`, `other`).
    #[serde(default)]
    pub by_subsystem: BTreeMap<String, S3OpCounts>,
    /// Live known S3 storage bytes (DO packfiles led by this node + CAS).
    #[serde(default)]
    pub storage_bytes: u64,
    /// Accumulated AWS S3 request cost in USD since process start.
    #[serde(default)]
    pub request_cost_usd: f64,
    /// Projected 30-day AWS S3 request cost in USD at the observed run rate.
    #[serde(default)]
    pub projected_monthly_request_cost_usd: f64,
    /// Estimated monthly AWS S3 storage cost in USD (`storage_bytes / 1e9 * $0.023`).
    #[serde(default)]
    pub estimated_monthly_storage_cost_usd: f64,
    /// Combined projected monthly AWS S3 cost in USD (requests + storage).
    #[serde(default)]
    pub estimated_monthly_total_usd: f64,
    #[serde(default)]
    pub rates: S3PricingRates,
}

impl S3CostSnapshot {
    pub fn from_buckets(
        by_subsystem: BTreeMap<String, S3OpCounts>,
        storage_bytes: u64,
        uptime_secs: u64,
    ) -> Self {
        let mut total = S3OpCounts::default();
        for c in by_subsystem.values() {
            total.add_assign(c);
        }
        let request_cost_usd = total.request_cost_usd();
        let projected_monthly_request_cost_usd = if uptime_secs > 0 {
            request_cost_usd * (SECONDS_PER_MONTH / uptime_secs as f64)
        } else {
            0.0
        };
        let estimated_monthly_storage_cost_usd =
            (storage_bytes as f64 / 1_000_000_000.0) * AWS_S3_STORAGE_PER_GB_MONTH_USD;
        let estimated_monthly_total_usd =
            projected_monthly_request_cost_usd + estimated_monthly_storage_cost_usd;
        Self {
            uptime_secs,
            total,
            by_subsystem,
            storage_bytes,
            request_cost_usd,
            projected_monthly_request_cost_usd,
            estimated_monthly_storage_cost_usd,
            estimated_monthly_total_usd,
            rates: S3PricingRates::default(),
        }
    }

    /// Aggregate multiple nodes' `S3CostSnapshot`s into one cluster-wide AWS S3 cost view.
    ///
    /// Projected monthly request costs are summed per-node (preserving each node's individual
    /// uptime rate) rather than divided by a single uptime!
    pub fn merge_cluster<'a>(nodes: impl IntoIterator<Item = &'a S3CostSnapshot>) -> Self {
        let mut by_subsystem: BTreeMap<String, S3OpCounts> = BTreeMap::new();
        let mut total = S3OpCounts::default();
        let mut storage_bytes = 0u64;
        let mut max_uptime = 0u64;
        let mut request_cost_usd = 0.0;
        let mut projected_monthly_request_cost_usd = 0.0;
        for n in nodes {
            max_uptime = max_uptime.max(n.uptime_secs);
            storage_bytes = storage_bytes.saturating_add(n.storage_bytes);
            total.add_assign(&n.total);
            request_cost_usd += n.request_cost_usd;
            projected_monthly_request_cost_usd += n.projected_monthly_request_cost_usd;
            for (k, v) in &n.by_subsystem {
                by_subsystem.entry(k.clone()).or_default().add_assign(v);
            }
        }
        let estimated_monthly_storage_cost_usd =
            (storage_bytes as f64 / 1_000_000_000.0) * AWS_S3_STORAGE_PER_GB_MONTH_USD;
        Self {
            uptime_secs: max_uptime,
            total,
            by_subsystem,
            storage_bytes,
            request_cost_usd,
            projected_monthly_request_cost_usd,
            estimated_monthly_storage_cost_usd,
            estimated_monthly_total_usd: projected_monthly_request_cost_usd
                + estimated_monthly_storage_cost_usd,
            rates: S3PricingRates::default(),
        }
    }
}

/// Return the current node's live S3 operation counts and AWS S3 Standard cost estimate.
pub fn s3_cost_snapshot(storage_bytes: u64) -> S3CostSnapshot {
    let m = s3_metrics();
    let mut by_subsystem = BTreeMap::new();
    by_subsystem.insert("do_shards".to_string(), m.do_shards.snapshot());
    by_subsystem.insert("postgres".to_string(), m.postgres.snapshot());
    by_subsystem.insert("cas".to_string(), m.cas.snapshot());
    by_subsystem.insert("nix_cache".to_string(), m.nix_cache.snapshot());
    by_subsystem.insert("raft".to_string(), m.raft.snapshot());
    by_subsystem.insert("other".to_string(), m.other.snapshot());
    let uptime_secs = m.started_at.elapsed().as_secs();
    S3CostSnapshot::from_buckets(by_subsystem, storage_bytes, uptime_secs)
}

const S3_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const IMDS_REQUEST_TIMEOUT: Duration = Duration::from_secs(1);
const IMDS_CACHE_TTL: Duration = Duration::from_secs(300);

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::{Method, Request, Response};
use hyper_util::client::legacy::Client;
use hyper_util::rt::{TokioExecutor, TokioIo};
use ring::digest::{SHA256, digest};
use ring::hmac;
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, RootCertStore};
use serde::{Deserialize, Serialize};
use tokio::net::TcpStream;
use tokio::sync::Mutex;
use tokio_rustls::TlsConnector;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct S3Credentials {
    pub access_key_id: String,
    pub secret_access_key: String,
    #[serde(default)]
    pub session_token: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ArchiveTarget {
    pub uri: String,
    pub endpoint: Option<String>,
    pub region: String,
    pub creds: Option<S3Credentials>,
}

impl ArchiveTarget {
    pub fn file(path: impl AsRef<Path>) -> Self {
        Self {
            uri: format!("file://{}", path.as_ref().display()),
            endpoint: None,
            region: "us-east-1".into(),
            creds: None,
        }
    }
}

/// Store an arbitrary object at `rel_key` in a `file://` or `s3://` target (atomic on local FS).
pub async fn put_object(target: &ArchiveTarget, rel_key: &str, data: Vec<u8>) -> io::Result<()> {
    let clean = sanitize_rel_key(rel_key)?;
    let byte_len = data.len() as u64;
    let res = if let Some(dir) = target.uri.strip_prefix("file://") {
        let full = Path::new(dir).join(&clean);
        if let Some(parent) = full.parent() {
            fs::create_dir_all(parent)?;
        }
        let file_name = full
            .file_name()
            .and_then(|s| s.to_str())
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "empty object filename"))?;
        let parent = full.parent().unwrap_or_else(|| Path::new(dir));
        crate::wal::atomic_write_file(parent, file_name, &data)
    } else if let Some(rest) = target.uri.strip_prefix("s3://") {
        s3_put_object(target, rest, &clean, data).await
    } else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("unsupported archive target URI: {}", target.uri),
        ));
    };
    let b = bucket_for_key(target, &clean);
    b.puts.fetch_add(1, Ordering::Relaxed);
    if res.is_ok() {
        b.bytes_put.fetch_add(byte_len, Ordering::Relaxed);
    }
    res
}

/// Fetch an arbitrary object at `rel_key` from a `file://` or `s3://` target.
pub async fn get_object(target: &ArchiveTarget, rel_key: &str) -> io::Result<Vec<u8>> {
    let clean = sanitize_rel_key(rel_key)?;
    let res = if let Some(dir) = target.uri.strip_prefix("file://") {
        let full = Path::new(dir).join(&clean);
        fs::read(full)
    } else if let Some(rest) = target.uri.strip_prefix("s3://") {
        s3_get_object(target, rest, &clean).await
    } else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("unsupported archive target URI: {}", target.uri),
        ));
    };
    let b = bucket_for_key(target, &clean);
    b.gets.fetch_add(1, Ordering::Relaxed);
    if let Ok(ref data) = res {
        b.bytes_get.fetch_add(data.len() as u64, Ordering::Relaxed);
    }
    res
}

/// Fetch an exact byte range `[offset, offset + len)` from `rel_key` in a `file://` or `s3://`
/// target (using `seek`+`read_exact` on local files and HTTP `Range: bytes=start-end` on S3).
pub async fn get_object_range(
    target: &ArchiveTarget,
    rel_key: &str,
    offset: u64,
    len: u64,
) -> io::Result<Vec<u8>> {
    if len == 0 {
        return Ok(Vec::new());
    }
    let clean = sanitize_rel_key(rel_key)?;
    let res = if let Some(dir) = target.uri.strip_prefix("file://") {
        let full = Path::new(dir).join(&clean);
        let mut f = fs::File::open(full)?;
        f.seek(SeekFrom::Start(offset))?;
        let mut buf = vec![
            0u8;
            usize::try_from(len).map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidInput, "range length overflows usize")
            })?
        ];
        f.read_exact(&mut buf)?;
        Ok(buf)
    } else if let Some(rest) = target.uri.strip_prefix("s3://") {
        s3_get_object_range(target, rest, &clean, offset, len).await
    } else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("unsupported archive target URI: {}", target.uri),
        ));
    };
    let b = bucket_for_key(target, &clean);
    b.range_gets.fetch_add(1, Ordering::Relaxed);
    if let Ok(ref data) = res {
        b.bytes_get.fetch_add(data.len() as u64, Ordering::Relaxed);
    }
    res
}

/// Metadata returned by `list_objects` for CAS GC and object inspection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedObject {
    pub key: String,
    pub size: u64,
    pub last_modified_ms: u64,
}

/// Check whether an object exists at `rel_key` in a `file://` or `s3://` target.
pub async fn head_object(target: &ArchiveTarget, rel_key: &str) -> io::Result<bool> {
    let clean = sanitize_rel_key(rel_key)?;
    let res = if let Some(dir) = target.uri.strip_prefix("file://") {
        let full = Path::new(dir).join(&clean);
        Ok(full.is_file())
    } else if let Some(rest) = target.uri.strip_prefix("s3://") {
        s3_head_object(target, rest, &clean).await
    } else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("unsupported archive target URI: {}", target.uri),
        ));
    };
    bucket_for_key(target, &clean)
        .heads
        .fetch_add(1, Ordering::Relaxed);
    res
}

/// List all objects under `rel_prefix` in a `file://` or `s3://` target (relative keys).
pub async fn list_objects(
    target: &ArchiveTarget,
    rel_prefix: &str,
) -> io::Result<Vec<ListedObject>> {
    let clean = if rel_prefix.is_empty() {
        String::new()
    } else {
        sanitize_rel_key(rel_prefix)?
    };
    if let Some(dir) = target.uri.strip_prefix("file://") {
        let root = Path::new(dir);
        let start = if clean.is_empty() {
            root.to_path_buf()
        } else {
            root.join(&clean)
        };
        let mut out = Vec::new();
        if start.is_dir() {
            walk_local_objects(root, &start, &mut out)?;
        }
        bucket_for_key(target, &clean)
            .lists
            .fetch_add(1, Ordering::Relaxed);
        return Ok(out);
    }
    if let Some(rest) = target.uri.strip_prefix("s3://") {
        return s3_list_objects(target, rest, &clean).await;
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidInput,
        format!("unsupported archive target URI: {}", target.uri),
    ))
}

fn walk_local_objects(root: &Path, dir: &Path, out: &mut Vec<ListedObject>) -> io::Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        if path.is_dir() {
            walk_local_objects(root, &path, out)?;
        } else if path.is_file() {
            // Skip in-flight atomic temp files.
            if path.extension().and_then(|s| s.to_str()) == Some("tmp") {
                continue;
            }
            let meta = entry.metadata()?;
            let rel = path
                .strip_prefix(root)
                .unwrap_or(&path)
                .to_string_lossy()
                .replace('\\', "/");
            let mtime_ms = meta
                .modified()
                .ok()
                .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                .map_or(0, |d| d.as_millis() as u64);
            out.push(ListedObject {
                key: rel,
                size: meta.len(),
                last_modified_ms: mtime_ms,
            });
        }
    }
    Ok(())
}

/// Delete an arbitrary object at `rel_key` from a `file://` or `s3://` target (idempotent if absent).
pub async fn delete_object(target: &ArchiveTarget, rel_key: &str) -> io::Result<()> {
    let clean = sanitize_rel_key(rel_key)?;
    let res = if let Some(dir) = target.uri.strip_prefix("file://") {
        let full = Path::new(dir).join(&clean);
        match fs::remove_file(full) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e),
        }
    } else if let Some(rest) = target.uri.strip_prefix("s3://") {
        s3_delete_object(target, rest, &clean).await
    } else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("unsupported archive target URI: {}", target.uri),
        ));
    };
    bucket_for_key(target, &clean)
        .deletes
        .fetch_add(1, Ordering::Relaxed);
    res
}

fn sanitize_rel_key(rel_key: &str) -> io::Result<String> {
    let trimmed = rel_key.trim_start_matches('/');
    if trimmed.is_empty() || trimmed.contains("..") || trimmed.contains('\\') {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid object key: {rel_key}"),
        ));
    }
    Ok(trimmed.to_string())
}

fn parse_s3_uri(rest: &str, rel_key: &str) -> io::Result<(String, String)> {
    let rest = rest.trim_start_matches('/');
    let (bucket, prefix) = rest.split_once('/').unwrap_or((rest, ""));
    if bucket.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "empty S3 bucket",
        ));
    }
    let key = if prefix.is_empty() {
        rel_key.to_string()
    } else {
        format!("{}/{}", prefix.trim_matches('/'), rel_key)
    };
    Ok((bucket.to_string(), key))
}

async fn s3_put_object(
    target: &ArchiveTarget,
    s3_rest: &str,
    rel_key: &str,
    body: Vec<u8>,
) -> io::Result<()> {
    let (bucket, key) = parse_s3_uri(s3_rest, rel_key)?;
    let (url, host, path) = s3_url(target, &bucket, &key);
    let creds = resolve_s3_creds(target).await;
    let req_uri = if url.starts_with("https://") {
        path.as_str()
    } else {
        url.as_str()
    };
    let req = build_sigv4_request(
        Method::PUT,
        req_uri,
        &host,
        &path,
        &target.region,
        creds.as_ref(),
        body,
    )?;
    let resp = send_s3_request(&url, &host, req, "PUT").await?;
    if !resp.status().is_success() {
        return Err(io::Error::other(format!(
            "S3 PUT {url} returned HTTP {}",
            resp.status()
        )));
    }
    Ok(())
}

async fn s3_get_object(
    target: &ArchiveTarget,
    s3_rest: &str,
    rel_key: &str,
) -> io::Result<Vec<u8>> {
    let (bucket, key) = parse_s3_uri(s3_rest, rel_key)?;
    let (url, host, path) = s3_url(target, &bucket, &key);
    let creds = resolve_s3_creds(target).await;
    let req_uri = if url.starts_with("https://") {
        path.as_str()
    } else {
        url.as_str()
    };
    let req = build_sigv4_request(
        Method::GET,
        req_uri,
        &host,
        &path,
        &target.region,
        creds.as_ref(),
        Vec::new(),
    )?;
    let resp = send_s3_request(&url, &host, req, "GET").await?;
    if resp.status().as_u16() == 404 {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!("S3 404: {url}"),
        ));
    }
    if !resp.status().is_success() {
        return Err(io::Error::other(format!(
            "S3 GET {url} returned HTTP {}",
            resp.status()
        )));
    }
    let collected = tokio::time::timeout(S3_REQUEST_TIMEOUT, resp.into_body().collect())
        .await
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::TimedOut,
                format!("S3 GET body timed out: {url}"),
            )
        })?
        .map_err(|e| io::Error::other(format!("S3 body read: {e}")))?;
    Ok(collected.to_bytes().to_vec())
}

async fn s3_get_object_range(
    target: &ArchiveTarget,
    s3_rest: &str,
    rel_key: &str,
    offset: u64,
    len: u64,
) -> io::Result<Vec<u8>> {
    let end_inclusive = offset
        .checked_add(len)
        .and_then(|v| v.checked_sub(1))
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid byte range"))?;
    let range_hdr = format!("bytes={offset}-{end_inclusive}");
    let (bucket, key) = parse_s3_uri(s3_rest, rel_key)?;
    let (url, host, path) = s3_url(target, &bucket, &key);
    let creds = resolve_s3_creds(target).await;
    let req_uri = if url.starts_with("https://") {
        path.as_str()
    } else {
        url.as_str()
    };
    let req = build_sigv4_request_full(
        Method::GET,
        req_uri,
        &host,
        &path,
        "",
        &[("range", range_hdr.as_str())],
        &target.region,
        creds.as_ref(),
        Vec::new(),
    )?;
    let resp = send_s3_request(&url, &host, req, "GET-RANGE").await?;
    let status = resp.status().as_u16();
    if status == 404 {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!("S3 404: {url}"),
        ));
    }
    if status == 416 {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            format!("S3 416 range {range_hdr} out of bounds: {url}"),
        ));
    }
    if status != 206 && status != 200 {
        return Err(io::Error::other(format!(
            "S3 GET-RANGE {url} returned HTTP {status}"
        )));
    }
    let collected = tokio::time::timeout(S3_REQUEST_TIMEOUT, resp.into_body().collect())
        .await
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::TimedOut,
                format!("S3 GET-RANGE body timed out: {url}"),
            )
        })?
        .map_err(|e| io::Error::other(format!("S3 range body read: {e}")))?;
    let raw = collected.to_bytes();
    let want_len = usize::try_from(len)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "range len overflows usize"))?;
    if status == 206 {
        if raw.len() != want_len {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!(
                    "S3 206 range {range_hdr} returned {} bytes, expected {want_len}",
                    raw.len()
                ),
            ));
        }
        return Ok(raw.to_vec());
    }
    // Fallback if an S3-compatible proxy returned 200 OK with the full object body.
    let start = usize::try_from(offset)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "range offset overflows usize"))?;
    let end = start
        .checked_add(want_len)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "range end overflows usize"))?;
    raw.get(start..end).map(|s| s.to_vec()).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::UnexpectedEof,
            format!(
                "S3 200 body ({} bytes) shorter than requested range {offset}..{end}",
                raw.len()
            ),
        )
    })
}

async fn s3_head_object(target: &ArchiveTarget, s3_rest: &str, rel_key: &str) -> io::Result<bool> {
    let (bucket, key) = parse_s3_uri(s3_rest, rel_key)?;
    let (url, host, path) = s3_url(target, &bucket, &key);
    let creds = resolve_s3_creds(target).await;
    let req_uri = if url.starts_with("https://") {
        path.as_str()
    } else {
        url.as_str()
    };
    let req = build_sigv4_request(
        Method::HEAD,
        req_uri,
        &host,
        &path,
        &target.region,
        creds.as_ref(),
        Vec::new(),
    )?;
    let resp = send_s3_request(&url, &host, req, "HEAD").await?;
    if resp.status().as_u16() == 404 {
        return Ok(false);
    }
    if resp.status().is_success() {
        return Ok(true);
    }
    Err(io::Error::other(format!(
        "S3 HEAD {url} returned HTTP {}",
        resp.status()
    )))
}

async fn s3_list_objects(
    target: &ArchiveTarget,
    s3_rest: &str,
    rel_prefix: &str,
) -> io::Result<Vec<ListedObject>> {
    let (bucket, base_prefix) = match s3_rest.split_once('/') {
        Some((b, p)) => (b.to_string(), p.trim_matches('/').to_string()),
        None => (s3_rest.to_string(), String::new()),
    };
    if bucket.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("empty S3 bucket in {s3_rest}"),
        ));
    }
    let full_prefix = match (base_prefix.is_empty(), rel_prefix.is_empty()) {
        (true, true) => String::new(),
        (true, false) => rel_prefix.to_string(),
        (false, true) => format!("{base_prefix}/"),
        (false, false) => format!("{base_prefix}/{rel_prefix}"),
    };
    let strip_base = if base_prefix.is_empty() {
        String::new()
    } else {
        format!("{base_prefix}/")
    };

    let mut out = Vec::new();
    let mut continuation: Option<String> = None;
    loop {
        let mut params = vec![("list-type", "2".to_string())];
        if let Some(tok) = &continuation {
            params.push(("continuation-token", tok.clone()));
        }
        if !full_prefix.is_empty() {
            params.push(("prefix", full_prefix.clone()));
        }
        params.sort_by(|a, b| a.0.cmp(b.0));
        let canonical_qs: String = params
            .iter()
            .map(|(k, v)| format!("{}={}", uri_encode(k), uri_encode(v)))
            .collect::<Vec<_>>()
            .join("&");

        let (base_url, host, base_path) = if let Some(ep) = &target.endpoint {
            let ep_clean = ep.trim_end_matches('/');
            let host = ep_clean
                .split_once("://")
                .map_or(ep_clean, |(_, h)| h)
                .split('/')
                .next()
                .unwrap_or(ep_clean)
                .to_string();
            let path = format!("/{bucket}");
            (format!("{ep_clean}{path}"), host, path)
        } else {
            let host = format!("{bucket}.s3.{}.amazonaws.com", target.region);
            (format!("https://{host}/"), host, "/".to_string())
        };
        let url_with_qs = format!("{base_url}?{canonical_qs}");
        let req_uri = if base_url.starts_with("https://") {
            format!("{base_path}?{canonical_qs}")
        } else {
            url_with_qs.clone()
        };
        let creds = resolve_s3_creds(target).await;
        let req = build_sigv4_request_with_query(
            Method::GET,
            &req_uri,
            &host,
            &base_path,
            &canonical_qs,
            &target.region,
            creds.as_ref(),
            Vec::new(),
        )?;
        let resp = send_s3_request(&url_with_qs, &host, req, "LIST").await?;
        bucket_for_key(target, rel_prefix)
            .lists
            .fetch_add(1, Ordering::Relaxed);
        if !resp.status().is_success() {
            return Err(io::Error::other(format!(
                "S3 LIST {url_with_qs} returned HTTP {}",
                resp.status()
            )));
        }
        let body = tokio::time::timeout(S3_REQUEST_TIMEOUT, resp.into_body().collect())
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "S3 LIST body timed out"))?
            .map_err(|e| io::Error::other(format!("S3 LIST body read: {e}")))?
            .to_bytes();
        let xml = String::from_utf8_lossy(&body);
        for chunk in xml.split("<Contents>").skip(1) {
            let Some(block) = chunk.split("</Contents>").next() else {
                continue;
            };
            let Some(raw_key) = extract_xml_tag(block, "Key") else {
                continue;
            };
            let key = raw_key
                .strip_prefix(&strip_base)
                .unwrap_or(raw_key)
                .to_string();
            let size = extract_xml_tag(block, "Size")
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(0);
            let last_modified_ms = extract_xml_tag(block, "LastModified")
                .and_then(parse_iso8601_utc_ms)
                .unwrap_or(0);
            out.push(ListedObject {
                key,
                size,
                last_modified_ms,
            });
        }
        let truncated = extract_xml_tag(&xml, "IsTruncated") == Some("true");
        if truncated {
            continuation = extract_xml_tag(&xml, "NextContinuationToken").map(|s| s.to_string());
            if continuation.is_none() {
                break;
            }
        } else {
            break;
        }
    }
    Ok(out)
}

fn extract_xml_tag<'a>(xml: &'a str, tag: &str) -> Option<&'a str> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let rest = xml.split_once(&open)?.1;
    let val = rest.split_once(&close)?.0;
    Some(val)
}

fn uri_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            use std::fmt::Write as _;
            let _ = write!(&mut out, "%{b:02X}");
        }
    }
    out
}

/// Parse an S3 RFC3339/ISO-8601 timestamp (`YYYY-MM-DDTHH:MM:SS(.sss)Z`) into Unix epoch ms.
fn parse_iso8601_utc_ms(s: &str) -> Option<u64> {
    let trimmed = s.trim().trim_end_matches('Z');
    let (date_part, time_part) = trimmed.split_once('T')?;
    let mut d = date_part.split('-');
    let y: i64 = d.next()?.parse().ok()?;
    let m: i64 = d.next()?.parse().ok()?;
    let day: i64 = d.next()?.parse().ok()?;
    let time_no_frac = time_part.split('.').next()?;
    let mut t = time_no_frac.split(':');
    let hh: u64 = t.next()?.parse().ok()?;
    let mm: u64 = t.next()?.parse().ok()?;
    let ss: u64 = t.next()?.parse().ok()?;
    // Civil date to days since 1970-01-01 (Howard Hinnant's algorithm).
    let y_adj = if m <= 2 { y - 1 } else { y };
    let era = y_adj.div_euclid(400);
    let yoe = (y_adj - era * 400) as u64;
    let mp = if m > 2 { m - 3 } else { m + 9 } as u64;
    let doy = (153 * mp + 2) / 5 + (day as u64) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + (doe as i64) - 719_468;
    if days < 0 {
        return None;
    }
    let secs = (days as u64) * 86_400 + hh * 3600 + mm * 60 + ss;
    Some(secs * 1000)
}

async fn s3_delete_object(target: &ArchiveTarget, s3_rest: &str, rel_key: &str) -> io::Result<()> {
    let (bucket, key) = parse_s3_uri(s3_rest, rel_key)?;
    let (url, host, path) = s3_url(target, &bucket, &key);
    let creds = resolve_s3_creds(target).await;
    let req_uri = if url.starts_with("https://") {
        path.as_str()
    } else {
        url.as_str()
    };
    let req = build_sigv4_request(
        Method::DELETE,
        req_uri,
        &host,
        &path,
        &target.region,
        creds.as_ref(),
        Vec::new(),
    )?;
    let resp = send_s3_request(&url, &host, req, "DELETE").await?;
    if !resp.status().is_success() && resp.status().as_u16() != 404 {
        return Err(io::Error::other(format!(
            "S3 DELETE {url} returned HTTP {}",
            resp.status()
        )));
    }
    Ok(())
}

async fn send_s3_request(
    url: &str,
    host: &str,
    req: Request<Full<Bytes>>,
    op: &str,
) -> io::Result<Response<Incoming>> {
    if url.starts_with("https://") {
        let (domain, port) = match host.rsplit_once(':') {
            Some((h, p)) => (h, p.parse::<u16>().unwrap_or(443)),
            None => (host, 443),
        };
        let tls_cfg = system_tls_client_config()?;
        let server_name = ServerName::try_from(domain.to_string()).map_err(|e| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("TLS host {domain}: {e}"),
            )
        })?;
        let fut = async move {
            let tcp = TcpStream::connect((domain, port)).await?;
            let _ = tcp.set_nodelay(true);
            let tls = TlsConnector::from(tls_cfg)
                .connect(server_name, tcp)
                .await?;
            let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(tls))
                .await
                .map_err(|e| io::Error::other(format!("S3 {op} TLS handshake: {e}")))?;
            tokio::spawn(async move {
                let _ = conn.await;
            });
            sender
                .send_request(req)
                .await
                .map_err(|e| io::Error::other(format!("S3 {op} failed: {e}")))
        };
        tokio::time::timeout(S3_REQUEST_TIMEOUT, fut)
            .await
            .map_err(|_| {
                io::Error::new(io::ErrorKind::TimedOut, format!("S3 {op} timed out: {url}"))
            })?
    } else {
        static HTTP_CLIENT: OnceLock<
            Client<hyper_util::client::legacy::connect::HttpConnector, Full<Bytes>>,
        > = OnceLock::new();
        let client = HTTP_CLIENT
            .get_or_init(|| Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>());
        tokio::time::timeout(S3_REQUEST_TIMEOUT, client.request(req))
            .await
            .map_err(|_| {
                io::Error::new(io::ErrorKind::TimedOut, format!("S3 {op} timed out: {url}"))
            })?
            .map_err(|e| io::Error::other(format!("S3 {op} failed: {e}")))
    }
}

pub(crate) fn system_tls_client_config() -> io::Result<Arc<ClientConfig>> {
    static TLS_CFG: OnceLock<Result<Arc<ClientConfig>, String>> = OnceLock::new();
    let res = TLS_CFG.get_or_init(|| {
        crate::tls::ensure_crypto_provider();
        let mut roots = RootCertStore::empty();
        let mut candidates = Vec::new();
        for env_key in ["SSL_CERT_FILE", "NIX_SSL_CERT_FILE"] {
            if let Ok(p) = std::env::var(env_key) {
                candidates.push(p);
            }
        }
        candidates.extend([
            "/etc/ssl/certs/ca-bundle.crt".to_string(),
            "/etc/ssl/certs/ca-certificates.crt".to_string(),
            "/etc/pki/tls/certs/ca-bundle.crt".to_string(),
            "/etc/ssl/cert.pem".to_string(),
        ]);
        let mut loaded = 0usize;
        for path in candidates {
            if let Ok(bytes) = fs::read(&path) {
                let mut reader = BufReader::new(bytes.as_slice());
                for cert in rustls_pemfile::certs(&mut reader).flatten() {
                    if roots.add(cert).is_ok() {
                        loaded += 1;
                    }
                }
                if loaded > 0 {
                    break;
                }
            }
        }
        if loaded == 0 {
            return Err("no system root CA certificates found for HTTPS S3".to_string());
        }
        let cfg = ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth();
        Ok(Arc::new(cfg))
    });
    res.clone().map_err(io::Error::other)
}

async fn resolve_s3_creds(target: &ArchiveTarget) -> Option<S3Credentials> {
    if let Some(c) = &target.creds {
        return Some(c.clone());
    }
    if let (Ok(ak), Ok(sk)) = (
        std::env::var("AWS_ACCESS_KEY_ID"),
        std::env::var("AWS_SECRET_ACCESS_KEY"),
    ) && !ak.is_empty()
        && !sk.is_empty()
    {
        return Some(S3Credentials {
            access_key_id: ak,
            secret_access_key: sk,
            session_token: std::env::var("AWS_SESSION_TOKEN")
                .ok()
                .filter(|s| !s.is_empty()),
        });
    }
    let is_aws = target
        .endpoint
        .as_deref()
        .is_none_or(|ep| ep.contains("amazonaws.com"));
    if is_aws {
        return fetch_imds_v2_creds().await;
    }
    None
}

async fn fetch_imds_v2_creds() -> Option<S3Credentials> {
    static CACHE: OnceLock<Mutex<Option<(Instant, S3Credentials)>>> = OnceLock::new();
    let cache = CACHE.get_or_init(|| Mutex::new(None));
    {
        let guard = cache.lock().await;
        if let Some((fetched_at, creds)) = guard.as_ref()
            && fetched_at.elapsed() < IMDS_CACHE_TTL
        {
            return Some(creds.clone());
        }
    }
    let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
    let tok_req = Request::builder()
        .method(Method::PUT)
        .uri("http://169.254.169.254/latest/api/token")
        .header("X-aws-ec2-metadata-token-ttl-seconds", "21600")
        .body(Full::new(Bytes::new()))
        .ok()?;
    let tok_resp = tokio::time::timeout(IMDS_REQUEST_TIMEOUT, client.request(tok_req))
        .await
        .ok()?
        .ok()?;
    if !tok_resp.status().is_success() {
        return None;
    }
    let tok = String::from_utf8(
        tokio::time::timeout(IMDS_REQUEST_TIMEOUT, tok_resp.into_body().collect())
            .await
            .ok()?
            .ok()?
            .to_bytes()
            .to_vec(),
    )
    .ok()?;
    let role_req = Request::builder()
        .method(Method::GET)
        .uri("http://169.254.169.254/latest/meta-data/iam/security-credentials/")
        .header("X-aws-ec2-metadata-token", &tok)
        .body(Full::new(Bytes::new()))
        .ok()?;
    let role_resp = tokio::time::timeout(IMDS_REQUEST_TIMEOUT, client.request(role_req))
        .await
        .ok()?
        .ok()?;
    if !role_resp.status().is_success() {
        return None;
    }
    let roles = String::from_utf8(
        tokio::time::timeout(IMDS_REQUEST_TIMEOUT, role_resp.into_body().collect())
            .await
            .ok()?
            .ok()?
            .to_bytes()
            .to_vec(),
    )
    .ok()?;
    let role = roles.lines().next()?.trim();
    if role.is_empty() {
        return None;
    }
    let creds_req = Request::builder()
        .method(Method::GET)
        .uri(format!(
            "http://169.254.169.254/latest/meta-data/iam/security-credentials/{role}"
        ))
        .header("X-aws-ec2-metadata-token", &tok)
        .body(Full::new(Bytes::new()))
        .ok()?;
    let creds_resp = tokio::time::timeout(IMDS_REQUEST_TIMEOUT, client.request(creds_req))
        .await
        .ok()?
        .ok()?;
    if !creds_resp.status().is_success() {
        return None;
    }
    let body = tokio::time::timeout(IMDS_REQUEST_TIMEOUT, creds_resp.into_body().collect())
        .await
        .ok()?
        .ok()?
        .to_bytes();
    #[derive(Deserialize)]
    struct ImdsCreds {
        #[serde(rename = "AccessKeyId")]
        access_key_id: String,
        #[serde(rename = "SecretAccessKey")]
        secret_access_key: String,
        #[serde(rename = "Token")]
        token: Option<String>,
    }
    let parsed: ImdsCreds = serde_json::from_slice(&body).ok()?;
    let creds = S3Credentials {
        access_key_id: parsed.access_key_id,
        secret_access_key: parsed.secret_access_key,
        session_token: parsed.token,
    };
    *cache.lock().await = Some((Instant::now(), creds.clone()));
    Some(creds)
}

/// Percent-encode an S3 object key per AWS SigV4 RFC 3986 rules:
/// keep unreserved chars (`A-Z a-z 0-9 - _ . ~`) and path separators `/`;
/// uppercase-percent-encode everything else (including `:`, spaces, `@`, UTF-8).
fn encode_s3_path(key: &str) -> String {
    let mut out = String::with_capacity(key.len());
    for b in key.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~' | b'/') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

fn s3_url(target: &ArchiveTarget, bucket: &str, key: &str) -> (String, String, String) {
    let enc_key = encode_s3_path(key);
    if let Some(ep) = &target.endpoint {
        let ep_clean = ep.trim_end_matches('/');
        let host = ep_clean
            .split_once("://")
            .map_or(ep_clean, |(_, h)| h)
            .split('/')
            .next()
            .unwrap_or(ep_clean)
            .to_string();
        let path = format!("/{bucket}/{enc_key}");
        (format!("{ep_clean}{path}"), host, path)
    } else {
        let host = format!("{bucket}.s3.{}.amazonaws.com", target.region);
        let path = format!("/{enc_key}");
        (format!("https://{host}{path}"), host, path)
    }
}

fn build_sigv4_request(
    method: Method,
    url: &str,
    host: &str,
    canonical_uri: &str,
    region: &str,
    creds: Option<&S3Credentials>,
    body: Vec<u8>,
) -> io::Result<Request<Full<Bytes>>> {
    build_sigv4_request_with_query(method, url, host, canonical_uri, "", region, creds, body)
}

#[allow(clippy::too_many_arguments)]
fn build_sigv4_request_with_query(
    method: Method,
    url: &str,
    host: &str,
    canonical_uri: &str,
    canonical_qs: &str,
    region: &str,
    creds: Option<&S3Credentials>,
    body: Vec<u8>,
) -> io::Result<Request<Full<Bytes>>> {
    build_sigv4_request_full(
        method,
        url,
        host,
        canonical_uri,
        canonical_qs,
        &[],
        region,
        creds,
        body,
    )
}

#[allow(clippy::too_many_arguments)]
fn build_sigv4_request_full(
    method: Method,
    url: &str,
    host: &str,
    canonical_uri: &str,
    canonical_qs: &str,
    extra_headers: &[(&str, &str)],
    region: &str,
    creds: Option<&S3Credentials>,
    body: Vec<u8>,
) -> io::Result<Request<Full<Bytes>>> {
    let payload_hash = hex_encode(digest(&SHA256, &body).as_ref());
    let (amz_date, date_stamp) = utc_sigv4_timestamps();

    let mut headers: Vec<(String, String)> = vec![
        ("host".to_string(), host.to_string()),
        ("x-amz-content-sha256".to_string(), payload_hash.clone()),
        ("x-amz-date".to_string(), amz_date.clone()),
    ];
    for &(k, v) in extra_headers {
        headers.push((k.to_ascii_lowercase(), v.to_string()));
    }
    if let Some(c) = creds
        && let Some(tok) = &c.session_token
    {
        headers.push(("x-amz-security-token".to_string(), tok.clone()));
    }
    headers.sort_by(|a, b| a.0.cmp(&b.0));

    let mut builder = Request::builder().method(method.clone()).uri(url);
    for (k, v) in &headers {
        builder = builder.header(k.as_str(), v.as_str());
    }

    if let Some(c) = creds {
        let signed_headers = headers
            .iter()
            .map(|(k, _)| k.as_str())
            .collect::<Vec<_>>()
            .join(";");
        let mut canonical_headers = String::new();
        for (k, v) in &headers {
            canonical_headers.push_str(k);
            canonical_headers.push(':');
            canonical_headers.push_str(v.trim());
            canonical_headers.push('\n');
        }
        let canonical_request = format!(
            "{}\n{}\n{}\n{}\n{}\n{}",
            method.as_str(),
            canonical_uri,
            canonical_qs,
            canonical_headers,
            signed_headers,
            payload_hash
        );
        let scope = format!("{date_stamp}/{region}/s3/aws4_request");
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
            hex_encode(digest(&SHA256, canonical_request.as_bytes()).as_ref())
        );
        let k_date = hmac_sha256(
            format!("AWS4{}", c.secret_access_key).as_bytes(),
            date_stamp.as_bytes(),
        );
        let k_region = hmac_sha256(&k_date, region.as_bytes());
        let k_service = hmac_sha256(&k_region, b"s3");
        let k_signing = hmac_sha256(&k_service, b"aws4_request");
        let sig = hex_encode(&hmac_sha256(&k_signing, string_to_sign.as_bytes()));
        let auth = format!(
            "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={sig}",
            c.access_key_id
        );
        builder = builder.header("authorization", auth);
    }

    builder
        .body(Full::new(Bytes::from(body)))
        .map_err(|e| io::Error::other(format!("build S3 request: {e}")))
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    let k = hmac::Key::new(hmac::HMAC_SHA256, key);
    hmac::sign(&k, data).as_ref().to_vec()
}

fn hex_encode(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut s, "{b:02x}");
    }
    s
}

fn utc_sigv4_timestamps() -> (String, String) {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let days = (secs / 86_400) as i64;
    let rem = secs % 86_400;
    let hh = rem / 3600;
    let mm = (rem % 3600) / 60;
    let ss = rem % 60;
    // Civil date from Unix days (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };
    let date_stamp = format!("{year:04}{m:02}{d:02}");
    let amz_date = format!("{date_stamp}T{hh:02}{mm:02}{ss:02}Z");
    (amz_date, date_stamp)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_aws_s3_url_uses_https() {
        let target = ArchiveTarget {
            uri: "s3://my-bucket/prefix".into(),
            endpoint: None,
            region: "eu-north-1".into(),
            creds: None,
        };
        let (url, host, path) = s3_url(&target, "my-bucket", "prefix/index.json");
        assert_eq!(
            url,
            "https://my-bucket.s3.eu-north-1.amazonaws.com/prefix/index.json"
        );
        assert_eq!(host, "my-bucket.s3.eu-north-1.amazonaws.com");
        assert_eq!(path, "/prefix/index.json");
    }

    #[test]
    fn sigv4_signs_session_token_when_present() {
        let creds = S3Credentials {
            access_key_id: "ASIAEXAMPLE".into(),
            secret_access_key: "secret".into(),
            session_token: Some("tok-123".into()),
        };
        let req = build_sigv4_request(
            Method::GET,
            "/k",
            "b.s3.eu-north-1.amazonaws.com",
            "/k",
            "eu-north-1",
            Some(&creds),
            Vec::new(),
        )
        .unwrap();
        assert_eq!(
            req.headers().get("x-amz-security-token").unwrap(),
            "tok-123"
        );
        let auth = req
            .headers()
            .get("authorization")
            .unwrap()
            .to_str()
            .unwrap();
        assert!(
            auth.contains(
                "SignedHeaders=host;x-amz-content-sha256;x-amz-date;x-amz-security-token"
            )
        );
    }

    #[test]
    fn s3_url_percent_encodes_colons_and_reserved_chars() {
        let target = ArchiveTarget {
            uri: "s3://my-bucket/do-shards".into(),
            endpoint: None,
            region: "eu-north-1".into(),
            creds: None,
        };
        let (url, _, path) = s3_url(
            &target,
            "my-bucket",
            "do-shards/shard-3/timelines/katarineko/UserDO/clerk:user_123/index.json",
        );
        assert_eq!(
            path,
            "/do-shards/shard-3/timelines/katarineko/UserDO/clerk%3Auser_123/index.json"
        );
        assert_eq!(
            url,
            "https://my-bucket.s3.eu-north-1.amazonaws.com/do-shards/shard-3/timelines/katarineko/UserDO/clerk%3Auser_123/index.json"
        );
    }

    #[test]
    fn aws_s3_cost_snapshot_pricing_and_cluster_merge() {
        let mut b1 = BTreeMap::new();
        b1.insert(
            "do_shards".to_string(),
            S3OpCounts {
                puts: 1_000,
                lists: 0,
                gets: 5_000,
                range_gets: 5_000,
                heads: 0,
                deletes: 2_000,
                bytes_put: 1_000_000,
                bytes_get: 2_000_000,
            },
        );
        // 1,000 PUTs = $0.005; 10,000 GET/Range-GETs = $0.004; 2,000 DELETEs = $0.00 -> $0.009 total.
        // Over 1 day (86,400s), projected 30d request cost = $0.27; 1 GB storage = $0.023/mo.
        let s1 = S3CostSnapshot::from_buckets(b1, 1_000_000_000, 86_400);
        assert!((s1.request_cost_usd - 0.009).abs() < 1e-9);
        assert!((s1.projected_monthly_request_cost_usd - 0.27).abs() < 1e-9);
        assert!((s1.estimated_monthly_storage_cost_usd - 0.023).abs() < 1e-9);
        assert!((s1.estimated_monthly_total_usd - 0.293).abs() < 1e-9);

        let mut b2 = BTreeMap::new();
        b2.insert(
            "postgres".to_string(),
            S3OpCounts {
                puts: 2_000,
                lists: 0,
                gets: 0,
                range_gets: 0,
                heads: 0,
                deletes: 0,
                bytes_put: 500_000,
                bytes_get: 0,
            },
        );
        let s2 = S3CostSnapshot::from_buckets(b2, 500_000_000, 86_400);
        let merged = S3CostSnapshot::merge_cluster([&s1, &s2]);
        assert_eq!(merged.total.puts, 3_000);
        assert_eq!(merged.total.range_gets, 5_000);
        assert_eq!(merged.storage_bytes, 1_500_000_000);
        assert!((merged.request_cost_usd - 0.019).abs() < 1e-9);
        assert!((merged.projected_monthly_request_cost_usd - 0.57).abs() < 1e-9);
    }
}
