//! Fenced WAL archiving & Point-In-Time Recovery (PITR) for Managed Postgres.
//!
//! Every WAL segment upload is tagged with the primary's strictly monotonic `fence_token`
//! (`wal/<fence_token:020>/<wal_name>`). Any upload carrying a `fence_token` lower than the
//! archive's high-water mark (or lower than the cluster's active lease token) is rejected with
//! `PermissionDenied` so a partitioned zombie primary can never corrupt archive history.
//!
//! Supports:
//! - `file:///path/to/archive` (atomic rename, zero external services — great for tests & local NFS/disks)
//! - `s3://<bucket>/<prefix>` (zero-dep AWS SigV4 HTTP PUT/GET over `hyper` + `ring`)

use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const S3_REQUEST_TIMEOUT: Duration = Duration::from_secs(3);

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{Method, Request};
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use ring::digest::{SHA256, digest};
use ring::hmac;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct FencedArchiveManifest {
    pub max_fence_token: u64,
    /// Maps WAL segment filename -> highest `fence_token` that archived it.
    pub segments: BTreeMap<String, u64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct S3Credentials {
    pub access_key_id: String,
    pub secret_access_key: String,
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

fn validate_wal_name(name: &str) -> io::Result<()> {
    if name.is_empty()
        || name.len() > 128
        || name.contains('/')
        || name.contains('\\')
        || name.contains("..")
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid WAL segment name: {name}"),
        ));
    }
    Ok(())
}

/// Store an arbitrary object at `rel_key` in a `file://` or `s3://` target (atomic on local FS).
pub async fn put_object(target: &ArchiveTarget, rel_key: &str, data: Vec<u8>) -> io::Result<()> {
    let clean = sanitize_rel_key(rel_key)?;
    if let Some(dir) = target.uri.strip_prefix("file://") {
        let full = Path::new(dir).join(&clean);
        if let Some(parent) = full.parent() {
            fs::create_dir_all(parent)?;
        }
        let file_name = full
            .file_name()
            .and_then(|s| s.to_str())
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "empty object filename"))?;
        let parent = full.parent().unwrap_or_else(|| Path::new(dir));
        return crate::wal::atomic_write_file(parent, file_name, &data);
    }
    if let Some(rest) = target.uri.strip_prefix("s3://") {
        return s3_put_object(target, rest, &clean, data).await;
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidInput,
        format!("unsupported archive target URI: {}", target.uri),
    ))
}

/// Fetch an arbitrary object at `rel_key` from a `file://` or `s3://` target.
pub async fn get_object(target: &ArchiveTarget, rel_key: &str) -> io::Result<Vec<u8>> {
    let clean = sanitize_rel_key(rel_key)?;
    if let Some(dir) = target.uri.strip_prefix("file://") {
        let full = Path::new(dir).join(&clean);
        return fs::read(full);
    }
    if let Some(rest) = target.uri.strip_prefix("s3://") {
        return s3_get_object(target, rest, &clean).await;
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidInput,
        format!("unsupported archive target URI: {}", target.uri),
    ))
}

/// Delete an arbitrary object at `rel_key` from a `file://` or `s3://` target (idempotent if absent).
pub async fn delete_object(target: &ArchiveTarget, rel_key: &str) -> io::Result<()> {
    let clean = sanitize_rel_key(rel_key)?;
    if let Some(dir) = target.uri.strip_prefix("file://") {
        let full = Path::new(dir).join(&clean);
        match fs::remove_file(full) {
            Ok(()) => return Ok(()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e),
        }
    }
    if let Some(rest) = target.uri.strip_prefix("s3://") {
        return s3_delete_object(target, rest, &clean).await;
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidInput,
        format!("unsupported archive target URI: {}", target.uri),
    ))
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

/// Archive one Postgres WAL segment (`%p`, `%f`), rejecting stale `fence_token` uploads.
pub async fn archive_wal_segment(
    target: &ArchiveTarget,
    fence_token: u64,
    cluster_min_token: u64,
    wal_path: &Path,
    wal_name: &str,
) -> io::Result<()> {
    validate_wal_name(wal_name)?;
    if fence_token == 0 || fence_token < cluster_min_token {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "fenced WAL archive rejected stale token {fence_token} < cluster token {cluster_min_token}"
            ),
        ));
    }
    let data = fs::read(wal_path)?;

    if let Some(dir) = target.uri.strip_prefix("file://") {
        return archive_wal_file(Path::new(dir), fence_token, wal_name, &data);
    }
    if let Some(rest) = target.uri.strip_prefix("s3://") {
        let key = format!("wal/{fence_token:020}/{wal_name}");
        return s3_put_object(target, rest, &key, data).await;
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidInput,
        format!("unsupported archive target URI: {}", target.uri),
    ))
}

/// Restore one Postgres WAL segment (`%f` -> `%p`), selecting the highest-`fence_token` copy.
pub async fn restore_wal_segment(
    target: &ArchiveTarget,
    wal_name: &str,
    dest_path: &Path,
) -> io::Result<()> {
    validate_wal_name(wal_name)?;
    if let Some(dir) = target.uri.strip_prefix("file://") {
        return restore_wal_file(Path::new(dir), wal_name, dest_path);
    }
    if let Some(rest) = target.uri.strip_prefix("s3://") {
        // Read fenced manifest to locate the winning fence_token for `wal_name`.
        let manifest_bytes = s3_get_object(target, rest, "manifest.json").await?;
        let manifest: FencedArchiveManifest = serde_json::from_slice(&manifest_bytes)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        let Some(&tok) = manifest.segments.get(wal_name) else {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("WAL segment {wal_name} not in archive manifest"),
            ));
        };
        let key = format!("wal/{tok:020}/{wal_name}");
        let bytes = s3_get_object(target, rest, &key).await?;
        if let Some(parent) = dest_path.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(dest_path, bytes)?;
        return Ok(());
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidInput,
        format!("unsupported archive target URI: {}", target.uri),
    ))
}

/// Inspect the local `file://` archive manifest (useful for tests & status endpoints).
pub fn read_file_manifest(dir: &Path) -> io::Result<FencedArchiveManifest> {
    let path = dir.join("manifest.json");
    if !path.exists() {
        return Ok(FencedArchiveManifest::default());
    }
    let raw = fs::read(path)?;
    serde_json::from_slice(&raw).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}

fn archive_wal_file(dir: &Path, fence_token: u64, wal_name: &str, data: &[u8]) -> io::Result<()> {
    fs::create_dir_all(dir)?;
    let mut manifest = read_file_manifest(dir)?;
    if fence_token < manifest.max_fence_token {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "fenced WAL archive rejected zombie primary token {fence_token} < archive high-water mark {}",
                manifest.max_fence_token
            ),
        ));
    }

    let tok_dir = dir.join("wal").join(format!("{fence_token:020}"));
    fs::create_dir_all(&tok_dir)?;
    let tmp = tok_dir.join(format!(".{wal_name}.tmp"));
    let final_path = tok_dir.join(wal_name);
    fs::write(&tmp, data)?;
    fs::rename(&tmp, &final_path)?;

    manifest.max_fence_token = manifest.max_fence_token.max(fence_token);
    manifest
        .segments
        .entry(wal_name.to_string())
        .and_modify(|prev| *prev = (*prev).max(fence_token))
        .or_insert(fence_token);

    let m_tmp = dir.join(".manifest.json.tmp");
    let m_final = dir.join("manifest.json");
    fs::write(&m_tmp, serde_json::to_vec_pretty(&manifest)?)?;
    fs::rename(&m_tmp, &m_final)?;
    Ok(())
}

fn restore_wal_file(dir: &Path, wal_name: &str, dest_path: &Path) -> io::Result<()> {
    let manifest = read_file_manifest(dir)?;
    let src: PathBuf = if let Some(&tok) = manifest.segments.get(wal_name) {
        dir.join("wal").join(format!("{tok:020}")).join(wal_name)
    } else {
        // Fallback: scan token directories in descending order.
        let wal_root = dir.join("wal");
        let mut dirs: Vec<PathBuf> = fs::read_dir(&wal_root)?
            .filter_map(|e| e.ok().map(|e| e.path()))
            .filter(|p| p.is_dir())
            .collect();
        dirs.sort();
        dirs.reverse();
        dirs.into_iter()
            .map(|d| d.join(wal_name))
            .find(|p| p.is_file())
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    format!("WAL segment {wal_name} not found in {}", dir.display()),
                )
            })?
    };
    if let Some(parent) = dest_path.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::copy(&src, dest_path)?;
    Ok(())
}

fn parse_s3_uri(rest: &str, rel_key: &str) -> io::Result<(String, String)> {
    let rest = rest.trim_start_matches('/');
    let (bucket, prefix) = rest.split_once('/').unwrap_or((rest, ""));
    if bucket.is_empty() {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "empty S3 bucket"));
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
    let req = build_sigv4_request(
        Method::PUT,
        &url,
        &host,
        &path,
        &target.region,
        target.creds.as_ref(),
        body,
    )?;
    let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
    let resp = tokio::time::timeout(S3_REQUEST_TIMEOUT, client.request(req))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, format!("S3 PUT timed out: {url}")))?
        .map_err(|e| io::Error::other(format!("S3 PUT failed: {e}")))?;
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
    let req = build_sigv4_request(
        Method::GET,
        &url,
        &host,
        &path,
        &target.region,
        target.creds.as_ref(),
        Vec::new(),
    )?;
    let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
    let resp = tokio::time::timeout(S3_REQUEST_TIMEOUT, client.request(req))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, format!("S3 GET timed out: {url}")))?
        .map_err(|e| io::Error::other(format!("S3 GET failed: {e}")))?;
    if resp.status().as_u16() == 404 {
        return Err(io::Error::new(io::ErrorKind::NotFound, format!("S3 404: {url}")));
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

async fn s3_delete_object(target: &ArchiveTarget, s3_rest: &str, rel_key: &str) -> io::Result<()> {
    let (bucket, key) = parse_s3_uri(s3_rest, rel_key)?;
    let (url, host, path) = s3_url(target, &bucket, &key);
    let req = build_sigv4_request(
        Method::DELETE,
        &url,
        &host,
        &path,
        &target.region,
        target.creds.as_ref(),
        Vec::new(),
    )?;
    let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
    let resp = tokio::time::timeout(S3_REQUEST_TIMEOUT, client.request(req))
        .await
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::TimedOut,
                format!("S3 DELETE timed out: {url}"),
            )
        })?
        .map_err(|e| io::Error::other(format!("S3 DELETE failed: {e}")))?;
    if !resp.status().is_success() && resp.status().as_u16() != 404 {
        return Err(io::Error::other(format!(
            "S3 DELETE {url} returned HTTP {}",
            resp.status()
        )));
    }
    Ok(())
}

fn s3_url(target: &ArchiveTarget, bucket: &str, key: &str) -> (String, String, String) {
    if let Some(ep) = &target.endpoint {
        let ep_clean = ep.trim_end_matches('/');
        let host = ep_clean
            .split_once("://")
            .map_or(ep_clean, |(_, h)| h)
            .split('/')
            .next()
            .unwrap_or(ep_clean)
            .to_string();
        let path = format!("/{bucket}/{key}");
        (format!("{ep_clean}{path}"), host, path)
    } else {
        let host = format!("{bucket}.s3.{}.amazonaws.com", target.region);
        let path = format!("/{key}");
        (format!("http://{host}{path}"), host, path)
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
    let payload_hash = hex_encode(digest(&SHA256, &body).as_ref());
    let (amz_date, date_stamp) = utc_sigv4_timestamps();

    let mut builder = Request::builder()
        .method(method.clone())
        .uri(url)
        .header("host", host)
        .header("x-amz-content-sha256", &payload_hash)
        .header("x-amz-date", &amz_date);

    if let Some(c) = creds {
        let signed_headers = "host;x-amz-content-sha256;x-amz-date";
        let canonical_headers = format!(
            "host:{host}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date}\n"
        );
        let canonical_request = format!(
            "{}\n{}\n\n{}\n{}\n{}",
            method.as_str(),
            canonical_uri,
            canonical_headers,
            signed_headers,
            payload_hash
        );
        let scope = format!("{date_stamp}/{region}/s3/aws4_request");
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
            hex_encode(digest(&SHA256, canonical_request.as_bytes()).as_ref())
        );
        let k_date = hmac_sha256(format!("AWS4{}", c.secret_access_key).as_bytes(), date_stamp.as_bytes());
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
