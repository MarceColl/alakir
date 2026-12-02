//! Content-Addressable Store (`Local Disk LRU Cache -> S3 CAS`).
//!
//! Stores immutable blobs (Wasm modules, static asset bundles, workload revision manifests,
//! spilled DO inbox/outbox payloads, and immutable app objects) at `cas/sha256/<hex>`.
//!
//! Guarantees:
//! - **Integrity:** Every `get` and `put_verified` checks SHA-256 against the requested `CasDigest`.
//! - **Idempotency & dedup:** Uploading an existing digest is a no-op; `missing()` lets callers
//!   upload only unseen blobs.
//! - **Bounded local disk cache:** Evicts least-recently-used local files when `max_cache_bytes`
//!   is exceeded; immutable objects never need cache invalidation.
//! - **Safe mark-and-sweep GC:** `gc_sweep()` NEVER deletes any object in `roots` OR any object
//!   younger than `grace_window_ms` (eliminating races with in-flight deploys and uncommitted steps).

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use alakir_core::types::CasDigest;
use ring::digest::{SHA256, digest};
use serde::{Deserialize, Serialize};

use crate::pg_archive::{
    ArchiveTarget, delete_object, get_object, head_object, list_objects, put_object,
};
use crate::wal::atomic_write_file;

/// Default local disk cache ceiling per node (256 MiB).
pub const DEFAULT_CAS_CACHE_BYTES: u64 = 256 * 1024 * 1024;
/// Default CAS GC grace window (24 hours) protecting in-flight uploads and uncommitted refs.
pub const DEFAULT_CAS_GC_GRACE_MS: u64 = 24 * 60 * 60 * 1000;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CasGcReport {
    pub scanned: usize,
    pub kept_roots: usize,
    pub kept_grace: usize,
    pub deleted: usize,
    pub deleted_bytes: u64,
}

#[derive(Debug, Default)]
struct LruState {
    tick: u64,
    total_bytes: u64,
    /// `hex -> (size_bytes, last_access_tick)`
    entries: BTreeMap<String, (u64, u64)>,
}

/// Content-addressed blob store backed by an `ArchiveTarget` (`s3://` or `file://`)
/// with a bounded local disk LRU cache.
pub struct CasStore {
    target: ArchiveTarget,
    cache_dir: PathBuf,
    max_cache_bytes: u64,
    lru: Mutex<LruState>,
}

impl CasStore {
    pub fn new(target: ArchiveTarget, cache_dir: impl Into<PathBuf>, max_cache_bytes: u64) -> Self {
        let cache_dir = cache_dir.into();
        let _ = fs::create_dir_all(&cache_dir);
        let mut lru = LruState::default();
        if let Ok(rd) = fs::read_dir(&cache_dir) {
            for entry in rd.flatten() {
                let path = entry.path();
                if path.is_file()
                    && path.extension().and_then(|s| s.to_str()) != Some("tmp")
                    && let Some(hex) = path.file_name().and_then(|s| s.to_str())
                    && hex.len() == 64
                    && let Ok(meta) = entry.metadata()
                {
                    let len = meta.len();
                    lru.tick += 1;
                    lru.total_bytes = lru.total_bytes.saturating_add(len);
                    lru.entries.insert(hex.to_string(), (len, lru.tick));
                }
            }
        }
        Self {
            target,
            cache_dir,
            max_cache_bytes,
            lru: Mutex::new(lru),
        }
    }

    /// Resolve the node's default CAS `ArchiveTarget` from environment or local data directory.
    pub fn default_target(data_dir: &Path) -> ArchiveTarget {
        if let Ok(uri) = std::env::var("ALAKIR_CAS_S3_TARGET")
            && !uri.is_empty()
        {
            return archive_target_from_env(uri, "ALAKIR_CAS_S3_ENDPOINT", "ALAKIR_CAS_S3_REGION");
        }
        if let Ok(base) = std::env::var("ALAKIR_DO_S3_TARGET")
            && !base.is_empty()
        {
            return archive_target_from_env(base, "ALAKIR_DO_S3_ENDPOINT", "ALAKIR_DO_S3_REGION");
        }
        ArchiveTarget::file(data_dir.join("cas-s3"))
    }

    pub fn default_max_cache_bytes() -> u64 {
        std::env::var("ALAKIR_CAS_CACHE_BYTES")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(DEFAULT_CAS_CACHE_BYTES)
    }

    /// Compute canonical `"sha256:<64 lowercase hex>"` digest for `bytes`.
    pub fn compute_digest(bytes: &[u8]) -> CasDigest {
        let sum = digest(&SHA256, bytes);
        let mut hex = String::with_capacity(64);
        for b in sum.as_ref() {
            use std::fmt::Write as _;
            let _ = write!(&mut hex, "{b:02x}");
        }
        CasDigest(format!("sha256:{hex}"))
    }

    pub fn target(&self) -> &ArchiveTarget {
        &self.target
    }

    /// Store `bytes` in S3 CAS and populate local cache. Idempotent if digest already exists.
    pub async fn put(&self, bytes: &[u8]) -> io::Result<CasDigest> {
        let d = Self::compute_digest(bytes);
        let key = d
            .object_key()
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid digest"))?;
        let hex = d.hex().unwrap().to_string();

        // Fast path: if already cached locally AND present remotely, skip remote upload.
        if !self.local_path(&hex).is_file()
            || !head_object(&self.target, &key).await.unwrap_or(false)
        {
            if !head_object(&self.target, &key).await.unwrap_or(false) {
                put_object(&self.target, &key, bytes.to_vec()).await?;
            }
            self.write_local(&hex, bytes)?;
        } else {
            self.touch_local(&hex, bytes.len() as u64);
        }
        Ok(d)
    }

    /// Store `bytes` ONLY if its SHA-256 matches `expected` (fail closed on corruption).
    pub async fn put_verified(&self, expected: &CasDigest, bytes: &[u8]) -> io::Result<()> {
        if !expected.is_valid() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("invalid CAS digest: {expected}"),
            ));
        }
        let actual = Self::compute_digest(bytes);
        if actual != *expected {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("CAS digest mismatch: expected {expected}, got {actual}"),
            ));
        }
        let _ = self.put(bytes).await?;
        Ok(())
    }

    /// Fetch immutable bytes for `digest` (local cache -> S3), always verifying SHA-256 integrity.
    pub async fn get(&self, digest_ref: &CasDigest) -> io::Result<Vec<u8>> {
        let hex = digest_ref
            .hex()
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("invalid CAS digest: {digest_ref}"),
                )
            })?
            .to_string();

        // 1. Check local cache first (verify integrity; self-heal on disk corruption).
        let local = self.local_path(&hex);
        if let Ok(bytes) = fs::read(&local) {
            if Self::compute_digest(&bytes) == *digest_ref {
                self.touch_local(&hex, bytes.len() as u64);
                return Ok(bytes);
            }
            let _ = fs::remove_file(&local);
            self.remove_local_entry(&hex);
        }

        // 2. Miss: fetch from remote S3/file store and verify SHA-256 before returning or caching.
        let key = digest_ref.object_key().unwrap();
        let bytes = get_object(&self.target, &key).await?;
        let actual = Self::compute_digest(&bytes);
        if actual != *digest_ref {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("corrupt CAS object in store: expected {digest_ref}, got {actual}"),
            ));
        }
        let _ = self.write_local(&hex, &bytes);
        Ok(bytes)
    }

    /// Check whether `digest` exists in the CAS (remote authority check on local miss).
    pub async fn exists(&self, digest_ref: &CasDigest) -> io::Result<bool> {
        let Some(key) = digest_ref.object_key() else {
            return Ok(false);
        };
        let hex = digest_ref.hex().unwrap();
        if self.local_path(hex).is_file() && head_object(&self.target, &key).await.unwrap_or(false)
        {
            return Ok(true);
        }
        head_object(&self.target, &key).await
    }

    /// Return the subset of `digests` not yet present in the CAS (for deduped uploads).
    pub async fn missing(&self, digests: &[CasDigest]) -> io::Result<Vec<CasDigest>> {
        let mut out = Vec::new();
        let mut seen = BTreeSet::new();
        for d in digests {
            if !d.is_valid() || !seen.insert(d.clone()) {
                continue;
            }
            if !self.exists(d).await? {
                out.push(d.clone());
            }
        }
        Ok(out)
    }

    /// Safe mark-and-sweep CAS garbage collection.
    ///
    /// Never deletes any object in `roots` OR any object whose `last_modified_ms` is within
    /// `grace_window_ms` of `now_ms`.
    pub async fn gc_sweep(
        &self,
        roots: &BTreeSet<CasDigest>,
        grace_window_ms: u64,
        now_ms: u64,
    ) -> io::Result<CasGcReport> {
        let objects = list_objects(&self.target, "cas/sha256").await?;
        let mut report = CasGcReport::default();

        for obj in objects {
            let Some(hex) = obj.key.strip_prefix("cas/sha256/") else {
                continue;
            };
            let Some(d) = CasDigest::from_hex(hex) else {
                continue;
            };
            report.scanned += 1;

            if roots.contains(&d) {
                report.kept_roots += 1;
                continue;
            }
            if now_ms.saturating_sub(obj.last_modified_ms) < grace_window_ms {
                report.kept_grace += 1;
                continue;
            }

            delete_object(&self.target, &obj.key).await?;
            let _ = fs::remove_file(self.local_path(hex));
            self.remove_local_entry(hex);
            report.deleted += 1;
            report.deleted_bytes = report.deleted_bytes.saturating_add(obj.size);
        }
        Ok(report)
    }

    pub fn cached_bytes(&self) -> u64 {
        self.lru.lock().unwrap().total_bytes
    }

    pub fn usage(&self) -> crate::api::CacheUsage {
        let lru = self.lru.lock().unwrap();
        crate::api::CacheUsage::new(
            lru.total_bytes,
            self.max_cache_bytes,
            lru.entries.len(),
            "bytes",
        )
    }

    fn local_path(&self, hex: &str) -> PathBuf {
        self.cache_dir.join(hex)
    }

    fn touch_local(&self, hex: &str, len: u64) {
        let mut lru = self.lru.lock().unwrap();
        lru.tick += 1;
        let tick = lru.tick;
        match lru.entries.get_mut(hex) {
            Some(entry) => entry.1 = tick,
            None => {
                lru.total_bytes = lru.total_bytes.saturating_add(len);
                lru.entries.insert(hex.to_string(), (len, tick));
            }
        }
    }

    fn remove_local_entry(&self, hex: &str) {
        let mut lru = self.lru.lock().unwrap();
        if let Some((len, _)) = lru.entries.remove(hex) {
            lru.total_bytes = lru.total_bytes.saturating_sub(len);
        }
    }

    fn write_local(&self, hex: &str, bytes: &[u8]) -> io::Result<()> {
        if self.max_cache_bytes == 0 || (bytes.len() as u64) > self.max_cache_bytes {
            return Ok(());
        }
        fs::create_dir_all(&self.cache_dir)?;
        atomic_write_file(&self.cache_dir, hex, bytes)?;

        let mut to_evict = Vec::new();
        {
            let mut lru = self.lru.lock().unwrap();
            let len = bytes.len() as u64;
            if let Some((old_len, _)) = lru.entries.remove(hex) {
                lru.total_bytes = lru.total_bytes.saturating_sub(old_len);
            }
            lru.tick += 1;
            let tick = lru.tick;
            lru.total_bytes = lru.total_bytes.saturating_add(len);
            lru.entries.insert(hex.to_string(), (len, tick));

            while lru.total_bytes > self.max_cache_bytes {
                let victim = lru
                    .entries
                    .iter()
                    .filter(|(k, _)| k.as_str() != hex)
                    .min_by_key(|(_, (_, t))| *t)
                    .map(|(k, (sz, _))| (k.clone(), *sz));
                let Some((k, sz)) = victim else {
                    break;
                };
                lru.entries.remove(&k);
                lru.total_bytes = lru.total_bytes.saturating_sub(sz);
                to_evict.push(k);
            }
        }
        for k in to_evict {
            let _ = fs::remove_file(self.local_path(&k));
        }
        Ok(())
    }
}

fn archive_target_from_env(uri: String, ep_var: &str, region_var: &str) -> ArchiveTarget {
    let trimmed = uri.trim_end_matches('/').to_string();
    if trimmed.starts_with("s3://") {
        ArchiveTarget {
            uri: trimmed,
            endpoint: std::env::var(ep_var).ok(),
            region: std::env::var(region_var).unwrap_or_else(|_| "us-east-1".into()),
            creds: None,
        }
    } else {
        let path = trimmed.strip_prefix("file://").unwrap_or(&trimmed);
        ArchiveTarget::file(path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn tmp_dir(prefix: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let p = std::env::temp_dir().join(format!("{prefix}-{}-{nanos}", std::process::id()));
        fs::create_dir_all(&p).unwrap();
        p
    }

    #[tokio::test]
    async fn cas_put_get_dedup_integrity_and_lru_eviction() {
        let store_dir = tmp_dir("alakir-cas-store");
        let cache_dir = tmp_dir("alakir-cas-cache");
        // Cache cap of 16 bytes -> holds at most 2 blobs of 8 bytes.
        let cas = CasStore::new(ArchiveTarget::file(&store_dir), &cache_dir, 16);

        let d1 = cas.put(b"aaaaaaaa").await.unwrap();
        let d2 = cas.put(b"bbbbbbbb").await.unwrap();
        assert_eq!(cas.cached_bytes(), 16);
        assert!(
            cas.missing(&[d1.clone(), d2.clone()])
                .await
                .unwrap()
                .is_empty()
        );

        // Putting a 3rd 8-byte blob evicts `d1` from local cache, while remote store keeps it.
        let d3 = cas.put(b"cccccccc").await.unwrap();
        assert!(cas.cached_bytes() <= 16);
        assert!(!cache_dir.join(d1.hex().unwrap()).is_file());
        // Fetching `d1` re-hydrates from remote store and passes SHA-256 check!
        assert_eq!(cas.get(&d1).await.unwrap(), b"aaaaaaaa");

        // Local cache corruption self-heals from remote store.
        fs::write(cache_dir.join(d2.hex().unwrap()), b"CORRUPT!").unwrap();
        assert_eq!(cas.get(&d2).await.unwrap(), b"bbbbbbbb");

        // Remote store corruption fails closed with InvalidData.
        fs::write(store_dir.join(d3.object_key().unwrap()), b"TAMPERED").unwrap();
        let _ = fs::remove_file(cache_dir.join(d3.hex().unwrap()));
        let err = cas.get(&d3).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);

        let _ = fs::remove_dir_all(&store_dir);
        let _ = fs::remove_dir_all(&cache_dir);
    }

    #[tokio::test]
    async fn cas_gc_respects_roots_and_grace_window() {
        let store_dir = tmp_dir("alakir-cas-gc-store");
        let cache_dir = tmp_dir("alakir-cas-gc-cache");
        let cas = CasStore::new(ArchiveTarget::file(&store_dir), &cache_dir, 1024);

        let d_root = cas.put(b"root-blob").await.unwrap();
        let d_orphan = cas.put(b"orphan-blob").await.unwrap();
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;

        let mut roots = BTreeSet::new();
        roots.insert(d_root.clone());

        // Within grace window: orphan is KEPT.
        let r1 = cas.gc_sweep(&roots, 60_000, now_ms).await.unwrap();
        assert_eq!(r1.scanned, 2);
        assert_eq!(r1.kept_roots, 1);
        assert_eq!(r1.kept_grace, 1);
        assert_eq!(r1.deleted, 0);
        assert!(cas.exists(&d_orphan).await.unwrap());

        // After grace window passes: root is KEPT, orphan is DELETED.
        let r2 = cas
            .gc_sweep(&roots, 60_000, now_ms + 120_000)
            .await
            .unwrap();
        assert_eq!(r2.kept_roots, 1);
        assert_eq!(r2.kept_grace, 0);
        assert_eq!(r2.deleted, 1);
        assert!(cas.exists(&d_root).await.unwrap());
        assert!(!cas.exists(&d_orphan).await.unwrap());

        let _ = fs::remove_dir_all(&store_dir);
        let _ = fs::remove_dir_all(&cache_dir);
    }

    #[tokio::test]
    async fn pbt_cas_lru_self_healing_and_gc_invariants() {
        let store_dir = tmp_dir("alakir-cas-pbt-store");
        let cache_dir = tmp_dir("alakir-cas-pbt-cache");
        let cap = 1024u64;
        let cas = CasStore::new(ArchiveTarget::file(&store_dir), &cache_dir, cap);

        let mut rng: u64 = 0xCA50_11C0;
        let mut next = || {
            rng = rng
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            rng
        };

        let mut blobs: BTreeMap<CasDigest, Vec<u8>> = BTreeMap::new();
        for i in 0..40usize {
            let len = ((next() % 300) + 16) as usize;
            let mut data = vec![0u8; len];
            for b in &mut data {
                *b = (next() & 0xFF) as u8;
            }
            let d = cas.put(&data).await.unwrap();
            blobs.insert(d.clone(), data);

            // LRU invariant: total cached bytes never exceeds cap (each blob <= 316 <= 1024).
            let u = cas.usage();
            assert!(
                u.used <= u.capacity,
                "step {i}: CAS LRU exceeded capacity: {u:?}"
            );

            // Periodically corrupt a random local cache file and prove self-healing from S3!
            if i % 5 == 4 {
                let hex = d.hex().unwrap();
                let p = cache_dir.join(hex);
                if p.is_file() {
                    fs::write(&p, b"corrupted-local-bytes").unwrap();
                    let healed = cas.get(&d).await.unwrap();
                    assert_eq!(healed, blobs[&d], "local cache corruption must self-heal");
                }
            }
        }

        // Pin half the digests as roots; run GC with grace_window_ms = 0!
        let all_digests: Vec<CasDigest> = blobs.keys().cloned().collect();
        let roots: BTreeSet<CasDigest> = all_digests
            .iter()
            .enumerate()
            .filter(|(idx, _)| idx % 2 == 0)
            .map(|(_, d)| d.clone())
            .collect();
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
            + 10_000;
        let report = cas.gc_sweep(&roots, 0, now_ms).await.unwrap();
        assert_eq!(report.deleted, all_digests.len() - roots.len());

        // Every rooted object MUST remain readable with exact bytes; every unrooted MUST be gone!
        for d in &all_digests {
            if roots.contains(d) {
                assert_eq!(cas.get(d).await.unwrap(), blobs[d]);
            } else {
                assert!(!cas.exists(d).await.unwrap());
            }
        }

        let _ = fs::remove_dir_all(&store_dir);
        let _ = fs::remove_dir_all(&cache_dir);
    }
}
