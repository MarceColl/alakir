//! Built-in Ed25519-signed Nix HTTP Binary Cache backed by S3 (`ArchiveTarget`) + bounded local
//! disk LRU cache for immutable `.nar.*` blobs.
//!
//! Layout in `ArchiveTarget`:
//! - `nix-cache/narinfo/<store_hash>.narinfo` — small (~400 B) signed metadata, read/deleted directly
//!   against S3 so cache invalidation (`DELETE /nix-cache/<hash>.narinfo`) is immediately consistent
//!   across every cluster node (zero stale-narinfo window when retrying flaky pure checks!).
//! - `nix-cache/nar/<filename>` — immutable content-addressed NAR blobs, cached in a bounded local
//!   disk LRU (`<data_dir>/nix-cache-nar`, default 512 MiB) so repeated pulls cost 0 S3 GETs.

use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use alakir_core::nix_cache::{
    DEFAULT_CACHE_PRIORITY, DEFAULT_STORE_DIR, NarInfo, is_valid_nar_filename, is_valid_store_hash,
    render_nix_cache_info,
};
use serde::{Deserialize, Serialize};

use crate::api::CacheUsage;
use crate::crypto::{DEFAULT_NIX_SIGNING_KEY_NAME, NixSigningKey, SecretKey};
use crate::pg_archive::{ArchiveTarget, delete_object, get_object, head_object, put_object};
use crate::wal::atomic_write_file;

/// Default local disk LRU ceiling for immutable NAR blobs (512 MiB).
pub const DEFAULT_NIX_CACHE_BYTES: u64 = 512 * 1024 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NixCacheMissingRequest {
    pub hashes: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NixCacheMissingResponse {
    pub missing: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NixCacheInvalidateRequest {
    pub hashes: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NixCacheInvalidateResponse {
    pub invalidated: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NixCachePubkeyResponse {
    pub key_name: String,
    pub public_key: String,
    pub cache_info: String,
}

#[derive(Debug, Default)]
struct NarLruState {
    tick: u64,
    total_bytes: u64,
    entries: BTreeMap<String, (u64, u64)>,
}

/// Cluster-wide signed Nix Binary Cache backed by S3 + bounded local NAR disk LRU.
pub struct NixBinaryCache {
    target: ArchiveTarget,
    nar_cache_dir: PathBuf,
    max_cache_bytes: u64,
    lru: Mutex<NarLruState>,
    signing_key: NixSigningKey,
}

impl NixBinaryCache {
    pub fn new(
        target: ArchiveTarget,
        nar_cache_dir: impl Into<PathBuf>,
        max_cache_bytes: u64,
        secret_key: &SecretKey,
    ) -> io::Result<Self> {
        let nar_cache_dir = nar_cache_dir.into();
        let _ = fs::create_dir_all(&nar_cache_dir);
        let mut lru = NarLruState::default();
        if let Ok(rd) = fs::read_dir(&nar_cache_dir) {
            for entry in rd.flatten() {
                let path = entry.path();
                if path.is_file()
                    && let Some(name) = path.file_name().and_then(|s| s.to_str())
                    && is_valid_nar_filename(name)
                    && let Ok(meta) = entry.metadata()
                {
                    let len = meta.len();
                    lru.tick += 1;
                    lru.total_bytes = lru.total_bytes.saturating_add(len);
                    lru.entries.insert(name.to_string(), (len, lru.tick));
                }
            }
        }
        let signing_key = secret_key.derive_nix_signing_key(DEFAULT_NIX_SIGNING_KEY_NAME)?;
        Ok(Self {
            target,
            nar_cache_dir,
            max_cache_bytes,
            lru: Mutex::new(lru),
            signing_key,
        })
    }

    /// Resolve the Nix binary cache `ArchiveTarget` from environment or local data dir.
    ///
    /// Priority: `ALAKIR_NIX_CACHE_S3_TARGET` → `ALAKIR_CAS_S3_TARGET` → `ALAKIR_DO_S3_TARGET`
    /// → `file://<data_dir>/nix-cache-s3`.
    pub fn default_target(data_dir: &Path) -> ArchiveTarget {
        for (uri_var, ep_var, reg_var) in [
            (
                "ALAKIR_NIX_CACHE_S3_TARGET",
                "ALAKIR_NIX_CACHE_S3_ENDPOINT",
                "ALAKIR_NIX_CACHE_S3_REGION",
            ),
            (
                "ALAKIR_CAS_S3_TARGET",
                "ALAKIR_CAS_S3_ENDPOINT",
                "ALAKIR_CAS_S3_REGION",
            ),
            (
                "ALAKIR_DO_S3_TARGET",
                "ALAKIR_DO_S3_ENDPOINT",
                "ALAKIR_DO_S3_REGION",
            ),
        ] {
            if let Ok(uri) = std::env::var(uri_var)
                && !uri.is_empty()
            {
                return ArchiveTarget {
                    uri,
                    endpoint: std::env::var(ep_var).ok().filter(|s| !s.is_empty()),
                    region: std::env::var(reg_var)
                        .ok()
                        .filter(|s| !s.is_empty())
                        .or_else(|| std::env::var("AWS_REGION").ok().filter(|s| !s.is_empty()))
                        .unwrap_or_else(|| "us-east-1".into()),
                    creds: None,
                };
            }
        }
        ArchiveTarget::file(data_dir.join("nix-cache-s3"))
    }

    pub fn default_max_cache_bytes() -> u64 {
        std::env::var("ALAKIR_NIX_CACHE_BYTES")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(DEFAULT_NIX_CACHE_BYTES)
    }

    pub fn cache_info(&self) -> String {
        render_nix_cache_info(DEFAULT_STORE_DIR, DEFAULT_CACHE_PRIORITY)
    }

    pub fn key_name(&self) -> &str {
        self.signing_key.key_name()
    }

    pub fn public_key_string(&self) -> String {
        self.signing_key.public_key_string()
    }

    pub fn pubkey_response(&self) -> NixCachePubkeyResponse {
        NixCachePubkeyResponse {
            key_name: self.signing_key.key_name().to_string(),
            public_key: self.signing_key.public_key_string(),
            cache_info: self.cache_info(),
        }
    }

    pub fn signing_key(&self) -> &NixSigningKey {
        &self.signing_key
    }

    pub fn usage(&self) -> CacheUsage {
        let lru = self.lru.lock().unwrap();
        let usage_pct = if self.max_cache_bytes == 0 {
            0.0
        } else {
            ((lru.total_bytes as f64 / self.max_cache_bytes as f64) * 100.0).min(100.0)
        };
        CacheUsage {
            used: lru.total_bytes,
            capacity: self.max_cache_bytes,
            usage_pct,
            entries: lru.entries.len(),
            unit: "bytes".to_string(),
        }
    }

    fn narinfo_s3_key(store_hash: &str) -> String {
        format!("nix-cache/narinfo/{store_hash}.narinfo")
    }

    fn nar_s3_key(filename: &str) -> String {
        format!("nix-cache/nar/{filename}")
    }

    fn local_nar_path(&self, filename: &str) -> PathBuf {
        self.nar_cache_dir.join(filename)
    }

    /// Check if `<store_hash>.narinfo` exists (directly against S3 so cross-node invalidations
    /// are immediately visible).
    pub async fn head_narinfo(&self, store_hash: &str) -> io::Result<bool> {
        if !is_valid_store_hash(store_hash) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("invalid Nix store hash: {store_hash}"),
            ));
        }
        head_object(&self.target, &Self::narinfo_s3_key(store_hash)).await
    }

    /// Fetch `<store_hash>.narinfo` bytes from S3.
    pub async fn get_narinfo(&self, store_hash: &str) -> io::Result<Option<Vec<u8>>> {
        if !is_valid_store_hash(store_hash) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("invalid Nix store hash: {store_hash}"),
            ));
        }
        match get_object(&self.target, &Self::narinfo_s3_key(store_hash)).await {
            Ok(bytes) => {
                // Heal legacy `.narinfo` entries written with `References:\n` (missing space)
                // so Nix 2.35+ never parses the following `Deriver:` line as a store reference.
                if let Ok(text) = std::str::from_utf8(&bytes)
                    && text.contains("References:\n")
                {
                    return Ok(Some(
                        text.replace("References:\n", "References: \n").into_bytes(),
                    ));
                }
                Ok(Some(bytes))
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Validate, Ed25519-sign (with the cluster key), and store `<store_hash>.narinfo` to S3.
    ///
    /// Fails closed if the `.narinfo` is malformed, uses path traversal, or has a `StorePath`
    /// whose hash does not match `store_hash`.
    pub async fn put_narinfo(&self, store_hash: &str, raw: &[u8]) -> io::Result<NarInfo> {
        if !is_valid_store_hash(store_hash) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("invalid Nix store hash: {store_hash}"),
            ));
        }
        let text = std::str::from_utf8(raw).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidData, "narinfo must be valid UTF-8")
        })?;
        let mut info = NarInfo::parse(text)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("bad narinfo: {e}")))?;
        if info.store_hash() != Some(store_hash) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "narinfo StorePath hash {:?} does not match URL hash {store_hash}",
                    info.store_hash()
                ),
            ));
        }
        if !info.has_signature_by(self.signing_key.key_name()) {
            let fp = info
                .fingerprint()
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            let sig = self.signing_key.sign_fingerprint(&fp);
            info.add_signature(sig);
        }
        let rendered = info.render();
        put_object(
            &self.target,
            &Self::narinfo_s3_key(store_hash),
            rendered.into_bytes(),
        )
        .await?;
        Ok(info)
    }

    /// Invalidate a cached store path by deleting its `.narinfo` from S3.
    ///
    /// Immutable NAR blobs are left intact so concurrent downloads never 404, while all future
    /// cache lookups return 404 (allowing flaky pure CI checks or poisoned builds to be re-run).
    pub async fn delete_narinfo(&self, store_hash: &str) -> io::Result<bool> {
        if !is_valid_store_hash(store_hash) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("invalid Nix store hash: {store_hash}"),
            ));
        }
        let existed = head_object(&self.target, &Self::narinfo_s3_key(store_hash)).await?;
        delete_object(&self.target, &Self::narinfo_s3_key(store_hash)).await?;
        Ok(existed)
    }

    /// Return the subset of `hashes` whose `.narinfo` is NOT currently present in the cache.
    pub async fn missing_hashes(&self, hashes: &[String]) -> io::Result<Vec<String>> {
        let mut missing = Vec::new();
        for h in hashes {
            if !is_valid_store_hash(h) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("invalid Nix store hash: {h}"),
                ));
            }
            if !self.head_narinfo(h).await? {
                missing.push(h.clone());
            }
        }
        Ok(missing)
    }

    /// Batch-invalidate a list of store hashes (e.g. "Re-run without cache").
    pub async fn invalidate_hashes(&self, hashes: &[String]) -> io::Result<usize> {
        let mut count = 0usize;
        for h in hashes {
            if self.delete_narinfo(h).await? {
                count += 1;
            }
        }
        Ok(count)
    }

    /// Check if immutable NAR blob `<filename>` exists (local disk LRU first, then S3 HEAD).
    /// Returns `Ok(Some(len))` when locally cached (exact size) or `Ok(Some(0))` when present on S3.
    pub async fn head_nar(&self, filename: &str) -> io::Result<Option<u64>> {
        if !is_valid_nar_filename(filename) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("invalid NAR filename: {filename}"),
            ));
        }
        let local = self.local_nar_path(filename);
        if let Ok(meta) = fs::metadata(&local) {
            self.touch_lru(filename, meta.len());
            return Ok(Some(meta.len()));
        }
        if head_object(&self.target, &Self::nar_s3_key(filename)).await? {
            Ok(Some(0))
        } else {
            Ok(None)
        }
    }

    /// Read immutable NAR blob `<filename>` (local disk LRU first, falling back to S3 GET).
    pub async fn get_nar(&self, filename: &str) -> io::Result<Option<Vec<u8>>> {
        if !is_valid_nar_filename(filename) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("invalid NAR filename: {filename}"),
            ));
        }
        let local = self.local_nar_path(filename);
        if let Ok(bytes) = fs::read(&local) {
            self.touch_lru(filename, bytes.len() as u64);
            return Ok(Some(bytes));
        }
        match get_object(&self.target, &Self::nar_s3_key(filename)).await {
            Ok(bytes) => {
                self.insert_local_nar(filename, &bytes);
                Ok(Some(bytes))
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Upload immutable NAR blob `<filename>` (deduped: skips S3 PUT if already cached).
    pub async fn put_nar(&self, filename: &str, bytes: &[u8]) -> io::Result<()> {
        if !is_valid_nar_filename(filename) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("invalid NAR filename: {filename}"),
            ));
        }
        let local = self.local_nar_path(filename);
        if local.is_file() {
            self.touch_lru(filename, bytes.len() as u64);
            return Ok(());
        }
        let s3_key = Self::nar_s3_key(filename);
        if !head_object(&self.target, &s3_key).await? {
            put_object(&self.target, &s3_key, bytes.to_vec()).await?;
        }
        self.insert_local_nar(filename, bytes);
        Ok(())
    }

    fn touch_lru(&self, name: &str, len: u64) {
        let mut lru = self.lru.lock().unwrap();
        lru.tick += 1;
        let tick = lru.tick;
        if let Some(entry) = lru.entries.get_mut(name) {
            entry.1 = tick;
        } else {
            lru.total_bytes = lru.total_bytes.saturating_add(len);
            lru.entries.insert(name.to_string(), (len, tick));
        }
    }

    fn insert_local_nar(&self, name: &str, bytes: &[u8]) {
        let len = bytes.len() as u64;
        if self.max_cache_bytes == 0 || len > self.max_cache_bytes {
            return;
        }
        if atomic_write_file(&self.nar_cache_dir, name, bytes).is_err() {
            return;
        }
        let mut lru = self.lru.lock().unwrap();
        lru.tick += 1;
        let tick = lru.tick;
        let old_len = lru
            .entries
            .insert(name.to_string(), (len, tick))
            .map(|(l, _)| l)
            .unwrap_or(0);
        lru.total_bytes = lru.total_bytes.saturating_sub(old_len).saturating_add(len);
        while lru.total_bytes > self.max_cache_bytes && lru.entries.len() > 1 {
            let victim = lru
                .entries
                .iter()
                .filter(|(k, _)| k.as_str() != name)
                .min_by_key(|(_, (_, t))| *t)
                .map(|(k, (sz, _))| (k.clone(), *sz));
            let Some((vname, vsz)) = victim else {
                break;
            };
            lru.entries.remove(&vname);
            lru.total_bytes = lru.total_bytes.saturating_sub(vsz);
            let _ = fs::remove_file(self.local_nar_path(&vname));
        }
    }
}
