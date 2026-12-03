//! Leader-fenced, AES-256-GCM encrypted Core Raft (`ClusterState`) S3 backup & disaster recovery.
//!
//! Periodically snapshots committed `ClusterState` (only when `applied_index` has advanced — 0 S3
//! PUTs when idle!) into immutable, lexicographically ordered S3 objects:
//! `raft/backup-<leader_term:016x>-<applied_index:016x>.enc`.
//!
//! Because every backup key embeds `(leader_term, applied_index)` immutably, even a `SIGSTOP`-paused
//! deposed leader waking up mid-TCP-write can NEVER overwrite a newer leader's backup (zero TOCTOU
//! window!). After uploading a new backup, the leader prunes strictly older backups (retaining the
//! newest 2).
//!
//! Each backup is compact CBOR encrypted with the cluster's 256-bit `SecretKey` (AES-256-GCM) with
//! `(magic, leader_term, applied_index, created_at_ms)` authenticated as AEAD AAD.
//!
//! If all 3 Raft voter disks are permanently lost simultaneously, `restore_raft_backup_to_dir`
//! (`alakir raft-restore`) picks the highest `(leader_term, applied_index)` backup in `raft/`,
//! decrypts it, and writes a clean single-voter bootstrap snapshot preserving all services,
//! workers, databases, DO shards, secrets, TLS certs, routes, crons, KV, and monotonic counters.

use std::collections::BTreeSet;
use std::io;
use std::path::Path;

use alakir_core::raft::{HardState, MembershipConfig, PersistEffect, Snapshot};
use alakir_core::state::ClusterState;
use alakir_core::types::NodeId;
use serde::{Deserialize, Serialize};

use crate::crypto::SecretKey;
use crate::pg_archive::{ArchiveTarget, delete_object, get_object, list_objects, put_object};
use crate::wal::WalStore;

/// Prefix for immutable Core Raft backup objects in S3.
pub const RAFT_BACKUP_PREFIX: &str = "raft/";

/// Legacy single-key fallback path (still checked by `restore_raft_backup_to_dir`).
pub const RAFT_BACKUP_LEGACY_KEY: &str = "raft/cluster-state.enc";

/// Binary magic + format version (`AKRB` = Alakir Raft Backup, v1).
pub const RAFT_BACKUP_MAGIC: &[u8; 5] = b"AKRB\x01";

/// Unencrypted AAD header length: 5-byte magic + 3 * 8-byte little-endian u64s.
pub const RAFT_BACKUP_HEADER_LEN: usize = 5 + 8 + 8 + 8;

/// Default periodic Core Raft backup interval in seconds (dirty-only: 0 PUTs when idle).
pub const DEFAULT_RAFT_BACKUP_SECS: u64 = 60;

/// Number of newest immutable Core Raft backup objects to retain in S3.
const RETAIN_RAFT_BACKUPS: usize = 2;

/// Metadata header of an encrypted Core Raft S3 backup (authenticated via AEAD AAD).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RaftBackupHeader {
    pub leader_term: u64,
    pub applied_index: u64,
    pub created_at_ms: u64,
}

/// Summary returned by `upload_raft_backup` and `POST /v1/raft/backup`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RaftBackupResult {
    pub backed_up: bool,
    pub leader_term: u64,
    pub applied_index: u64,
    pub created_at_ms: u64,
    pub bytes: usize,
    pub key: String,
}

/// Format the immutable, lexicographically ordered S3 object key for `(leader_term, applied_index)`.
pub fn raft_backup_key(leader_term: u64, applied_index: u64) -> String {
    format!("raft/backup-{leader_term:016x}-{applied_index:016x}.enc")
}

/// Parse `(leader_term, applied_index)` from an immutable `raft/backup-<term>-<idx>.enc` key.
pub fn parse_raft_backup_key(key: &str) -> Option<(u64, u64)> {
    let rest = key.strip_prefix("raft/backup-")?.strip_suffix(".enc")?;
    let (term_hex, idx_hex) = rest.split_once('-')?;
    if term_hex.len() != 16 || idx_hex.len() != 16 {
        return None;
    }
    let term = u64::from_str_radix(term_hex, 16).ok()?;
    let idx = u64::from_str_radix(idx_hex, 16).ok()?;
    Some((term, idx))
}

/// Resolve the Core Raft S3 backup `ArchiveTarget` from environment variables or local data dir.
///
/// Priority:
/// 1. `ALAKIR_RAFT_S3_TARGET` (with `ALAKIR_RAFT_S3_ENDPOINT` / `ALAKIR_RAFT_S3_REGION`)
/// 2. `ALAKIR_DO_S3_TARGET` (with `ALAKIR_DO_S3_ENDPOINT` / `ALAKIR_DO_S3_REGION`)
/// 3. `ALAKIR_CAS_S3_TARGET` (with `ALAKIR_CAS_S3_ENDPOINT` / `ALAKIR_CAS_S3_REGION`)
/// 4. Local fallback `file://<data_dir>/raft-s3`
pub fn default_raft_backup_target(data_dir: &Path) -> ArchiveTarget {
    for (uri_var, ep_var, reg_var) in [
        (
            "ALAKIR_RAFT_S3_TARGET",
            "ALAKIR_RAFT_S3_ENDPOINT",
            "ALAKIR_RAFT_S3_REGION",
        ),
        (
            "ALAKIR_DO_S3_TARGET",
            "ALAKIR_DO_S3_ENDPOINT",
            "ALAKIR_DO_S3_REGION",
        ),
        (
            "ALAKIR_CAS_S3_TARGET",
            "ALAKIR_CAS_S3_ENDPOINT",
            "ALAKIR_CAS_S3_REGION",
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
    ArchiveTarget::file(data_dir.join("raft-s3"))
}

/// Read configured periodic backup interval (`ALAKIR_RAFT_S3_BACKUP_SECS`, default 60s).
pub fn configured_raft_backup_secs() -> u64 {
    std::env::var("ALAKIR_RAFT_S3_BACKUP_SECS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|&v| v >= 1)
        .unwrap_or(DEFAULT_RAFT_BACKUP_SECS)
}

fn encode_header(hdr: RaftBackupHeader) -> [u8; RAFT_BACKUP_HEADER_LEN] {
    let mut out = [0u8; RAFT_BACKUP_HEADER_LEN];
    out[..5].copy_from_slice(RAFT_BACKUP_MAGIC);
    out[5..13].copy_from_slice(&hdr.leader_term.to_le_bytes());
    out[13..21].copy_from_slice(&hdr.applied_index.to_le_bytes());
    out[21..29].copy_from_slice(&hdr.created_at_ms.to_le_bytes());
    out
}

/// Parse the unencrypted AAD header of a Core Raft backup blob without decrypting the payload.
pub fn parse_backup_header(blob: &[u8]) -> io::Result<RaftBackupHeader> {
    if blob.len() < RAFT_BACKUP_HEADER_LEN || &blob[..5] != RAFT_BACKUP_MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid Core Raft backup magic header",
        ));
    }
    let leader_term = u64::from_le_bytes(blob[5..13].try_into().unwrap());
    let applied_index = u64::from_le_bytes(blob[13..21].try_into().unwrap());
    let created_at_ms = u64::from_le_bytes(blob[21..29].try_into().unwrap());
    Ok(RaftBackupHeader {
        leader_term,
        applied_index,
        created_at_ms,
    })
}

/// Encode `ClusterState` as compact CBOR and encrypt it with `secret_key` (binding the header
/// `(magic, leader_term, applied_index, created_at_ms)` as AEAD AAD).
pub fn encode_encrypted_raft_backup(
    secret_key: &SecretKey,
    hdr: RaftBackupHeader,
    state: &ClusterState,
) -> io::Result<Vec<u8>> {
    let mut cbor = Vec::new();
    ciborium::into_writer(state, &mut cbor)
        .map_err(|e| io::Error::other(format!("encode ClusterState CBOR: {e}")))?;
    let header_bytes = encode_header(hdr);
    let ciphertext = secret_key.encrypt(&header_bytes, &cbor)?;
    let mut out = Vec::with_capacity(RAFT_BACKUP_HEADER_LEN + ciphertext.len());
    out.extend_from_slice(&header_bytes);
    out.extend_from_slice(&ciphertext);
    Ok(out)
}

/// Decrypt and authenticate an encrypted Core Raft backup blob using `secret_key`.
pub fn decode_encrypted_raft_backup(
    secret_key: &SecretKey,
    blob: &[u8],
) -> io::Result<(RaftBackupHeader, ClusterState)> {
    let hdr = parse_backup_header(blob)?;
    let aad = &blob[..RAFT_BACKUP_HEADER_LEN];
    let ciphertext = &blob[RAFT_BACKUP_HEADER_LEN..];
    let plain = secret_key.decrypt(aad, ciphertext)?;
    let state: ClusterState = ciborium::from_reader(plain.as_slice())
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("decode CBOR: {e}")))?;
    Ok((hdr, state))
}

/// Upload an immutable, leader-fenced, AES-256-GCM encrypted Core Raft backup to S3
/// (`raft/backup-<leader_term:016x>-<applied_index:016x>.enc`).
///
/// Because each backup has a unique immutable key ordered by `(leader_term, applied_index)`, a
/// `SIGSTOP`-paused deposed leader can never overwrite a newer leader's backup. When
/// `check_remote_fence` is true, also checks existing keys first and returns `PermissionDenied` if
/// a strictly newer `(leader_term, applied_index)` already exists. After uploading, prunes strictly
/// older backups while retaining the newest [`RETAIN_RAFT_BACKUPS`].
pub async fn upload_raft_backup(
    target: &ArchiveTarget,
    secret_key: &SecretKey,
    hdr: RaftBackupHeader,
    state: &ClusterState,
    check_remote_fence: bool,
) -> io::Result<RaftBackupResult> {
    let existing_keys: Vec<(u64, u64, String)> = if check_remote_fence {
        let mut parsed: Vec<(u64, u64, String)> = list_objects(target, RAFT_BACKUP_PREFIX)
            .await
            .unwrap_or_default()
            .into_iter()
            .filter_map(|obj| parse_raft_backup_key(&obj.key).map(|(t, i)| (t, i, obj.key)))
            .collect();
        parsed.sort_by_key(|(t, i, _)| (*t, *i));
        if let Some(&(rem_term, rem_idx, _)) = parsed.last()
            && (rem_term, rem_idx) > (hdr.leader_term, hdr.applied_index)
        {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!(
                    "refusing stale Core Raft backup (local term={}, idx={} < remote term={}, idx={})",
                    hdr.leader_term, hdr.applied_index, rem_term, rem_idx
                ),
            ));
        }
        parsed
    } else {
        Vec::new()
    };

    let key = raft_backup_key(hdr.leader_term, hdr.applied_index);
    let blob = encode_encrypted_raft_backup(secret_key, hdr, state)?;
    let bytes = blob.len();
    put_object(target, &key, blob).await?;

    // Best-effort prune strictly older backups (keeping the newest `RETAIN_RAFT_BACKUPS` including
    // the one we just uploaded), NEVER deleting any key with `(t, i) >= (hdr.leader_term, hdr.applied_index)`.
    let older: Vec<String> = existing_keys
        .into_iter()
        .filter(|(t, i, _)| (*t, *i) < (hdr.leader_term, hdr.applied_index))
        .map(|(_, _, k)| k)
        .collect();
    let keep_older = RETAIN_RAFT_BACKUPS.saturating_sub(1);
    if older.len() > keep_older {
        for stale_key in &older[..older.len() - keep_older] {
            let _ = delete_object(target, stale_key).await;
        }
    }

    Ok(RaftBackupResult {
        backed_up: true,
        leader_term: hdr.leader_term,
        applied_index: hdr.applied_index,
        created_at_ms: hdr.created_at_ms,
        bytes,
        key,
    })
}

/// Find the latest immutable Core Raft backup object key in S3 (highest `(leader_term, applied_index)`),
/// falling back to the legacy single-key path if present.
pub async fn latest_raft_backup_key(target: &ArchiveTarget) -> io::Result<String> {
    let listed = list_objects(target, RAFT_BACKUP_PREFIX).await?;
    let mut best: Option<(u64, u64, String)> = None;
    let mut has_legacy = false;
    for obj in listed {
        if obj.key == RAFT_BACKUP_LEGACY_KEY {
            has_legacy = true;
        } else if let Some((t, i)) = parse_raft_backup_key(&obj.key)
            && best.as_ref().is_none_or(|(bt, bi, _)| (t, i) > (*bt, *bi))
        {
            best = Some((t, i, obj.key));
        }
    }
    if let Some((_, _, key)) = best {
        return Ok(key);
    }
    if has_legacy {
        return Ok(RAFT_BACKUP_LEGACY_KEY.to_string());
    }
    Err(io::Error::new(
        io::ErrorKind::NotFound,
        "no Core Raft backup found in S3 under raft/",
    ))
}

/// Download and decrypt the latest Core Raft backup from S3 and install it as a clean single-voter
/// disaster-recovery snapshot in `data_dir` for `bootstrap_node_id`.
///
/// Preserves all services, workers, databases (and branches), DO shards, secrets, TLS certs,
/// crons, job definitions, KV, leases, and monotonic counters (`next_node_id`, `next_fence_token`,
/// `next_alloc_id`, `next_wg_host`), while clearing dead `allocs` so the scheduler immediately
/// reconciles all workloads onto newly booted nodes.
pub async fn restore_raft_backup_to_dir(
    target: &ArchiveTarget,
    secret_key: &SecretKey,
    data_dir: &Path,
    bootstrap_node_id: NodeId,
) -> io::Result<(RaftBackupHeader, ClusterState)> {
    let key = latest_raft_backup_key(target).await?;
    let blob = get_object(target, &key).await?;
    let (hdr, mut state) = decode_encrypted_raft_backup(secret_key, &blob)?;

    // Clear dead container allocations from the wiped cluster so the recovered scheduler
    // immediately launches fresh allocations on healthy nodes.
    state.allocs.clear();

    // Advance Raft term by +1 above the backed-up leader_term so the restored cluster never
    // regresses term numbers against external observers or surviving S3 manifests.
    let restored_term = hdr.leader_term.saturating_add(1).max(1);
    let restored_index = hdr.applied_index.max(1);
    let mut voters = BTreeSet::new();
    voters.insert(bootstrap_node_id);
    let membership = MembershipConfig::new(voters);

    let (mut wal, _existing) = WalStore::open(data_dir)?;
    let snap = Snapshot {
        last_included_index: restored_index,
        last_included_term: restored_term,
        config: membership,
        data: state.clone(),
    };
    wal.apply_batch(&[
        PersistEffect::HardState(HardState {
            current_term: restored_term,
            voted_for: Some(bootstrap_node_id),
        }),
        PersistEffect::Snapshot(snap),
    ])?;

    Ok((hdr, state))
}

#[cfg(test)]
mod tests {
    use super::*;
    use alakir_core::types::{KvEntry, SecretEntry, SecretName};

    #[test]
    fn encrypted_raft_backup_roundtrip_tamper_and_wrong_key_fail_closed() {
        let key1 = SecretKey::generate().unwrap();
        let key2 = SecretKey::generate().unwrap();

        let mut state = ClusterState::new();
        state.next_fence_token = 42;
        state.next_node_id = 5;
        state.secrets.insert(
            SecretName("DB_PASS".into()),
            SecretEntry {
                version: 1,
                ciphertext: vec![1, 2, 3, 4],
            },
        );
        state.kv.insert(
            "feature_flag".into(),
            KvEntry {
                value: b"enabled".to_vec(),
                version: 7,
                updated_at_ms: 1_700_000_000_000,
            },
        );

        let hdr = RaftBackupHeader {
            leader_term: 9,
            applied_index: 123,
            created_at_ms: 1_700_000_000_000,
        };
        let blob = encode_encrypted_raft_backup(&key1, hdr, &state).unwrap();
        assert_eq!(parse_backup_header(&blob).unwrap(), hdr);
        assert_eq!(
            parse_raft_backup_key(&raft_backup_key(9, 123)),
            Some((9, 123))
        );

        // Wrong key MUST fail closed.
        assert!(decode_encrypted_raft_backup(&key2, &blob).is_err());

        // Tampering with unencrypted leader_term header MUST fail AEAD AAD check!
        let mut tampered_hdr = blob.clone();
        tampered_hdr[5] ^= 0x01;
        assert!(decode_encrypted_raft_backup(&key1, &tampered_hdr).is_err());

        // Tampering with ciphertext MUST fail AEAD tag check!
        let mut tampered_ct = blob.clone();
        let last = tampered_ct.len() - 1;
        tampered_ct[last] ^= 0x80;
        assert!(decode_encrypted_raft_backup(&key1, &tampered_ct).is_err());

        // Valid decrypt restores identical ClusterState.
        let (dec_hdr, dec_state) = decode_encrypted_raft_backup(&key1, &blob).unwrap();
        assert_eq!(dec_hdr, hdr);
        assert_eq!(dec_state, state);
    }

    #[tokio::test]
    async fn leader_fenced_immutable_upload_prune_and_full_disk_wipe_restore() {
        let tmp = std::env::temp_dir().join(format!("alakir-raft-backup-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&tmp);
        let s3_dir = tmp.join("s3");
        let restore_dir = tmp.join("restored-node");
        std::fs::create_dir_all(&s3_dir).unwrap();
        let target = ArchiveTarget::file(&s3_dir);
        let key = SecretKey::generate().unwrap();

        let mut state = ClusterState::new();
        state.next_fence_token = 99;
        state.next_node_id = 4;
        state.secrets.insert(
            SecretName("OPENAI_API_KEY".into()),
            SecretEntry {
                version: 2,
                ciphertext: vec![9, 8, 7],
            },
        );
        state.kv.insert(
            "k".into(),
            KvEntry {
                value: b"v".to_vec(),
                version: 3,
                updated_at_ms: 1_000,
            },
        );

        // Upload 3 sequential backups -> oldest is pruned, newest 2 retained!
        for idx in [10u64, 30, 50] {
            let r = upload_raft_backup(
                &target,
                &key,
                RaftBackupHeader {
                    leader_term: 5,
                    applied_index: idx,
                    created_at_ms: 1000 + idx,
                },
                &state,
                true,
            )
            .await
            .unwrap();
            assert!(r.backed_up);
            assert_eq!(r.key, raft_backup_key(5, idx));
        }
        let listed = list_objects(&target, RAFT_BACKUP_PREFIX).await.unwrap();
        assert_eq!(listed.len(), 2, "only newest 2 backups should be retained");
        assert_eq!(
            latest_raft_backup_key(&target).await.unwrap(),
            raft_backup_key(5, 50)
        );

        // Deposed older leader (term 4) MUST be refused!
        let err = upload_raft_backup(
            &target,
            &key,
            RaftBackupHeader {
                leader_term: 4,
                applied_index: 100,
                created_at_ms: 2000,
            },
            &state,
            true,
        )
        .await
        .expect_err("stale leader term must be fenced");
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);

        // Even if a paused leader wrote an older immutable key directly without fencing,
        // `latest_raft_backup_key` STILL selects `(term=5, idx=50)`!
        let stale_blob = encode_encrypted_raft_backup(
            &key,
            RaftBackupHeader {
                leader_term: 4,
                applied_index: 40,
                created_at_ms: 1500,
            },
            &state,
        )
        .unwrap();
        put_object(&target, &raft_backup_key(4, 40), stale_blob)
            .await
            .unwrap();
        assert_eq!(
            latest_raft_backup_key(&target).await.unwrap(),
            raft_backup_key(5, 50)
        );

        // Restore into a brand-new empty node directory and verify WalStore loads everything intact!
        let (restored_hdr, _) = restore_raft_backup_to_dir(&target, &key, &restore_dir, NodeId(1))
            .await
            .unwrap();
        assert_eq!(restored_hdr.leader_term, 5);
        assert_eq!(restored_hdr.applied_index, 50);

        let (_wal, loaded) = WalStore::open(&restore_dir).unwrap();
        let snap = loaded.snapshot.expect("restored snapshot exists");
        assert_eq!(snap.last_included_term, 6);
        assert_eq!(snap.last_included_index, 50);
        assert_eq!(snap.data.next_fence_token, 99);
        assert_eq!(snap.data.next_node_id, 4);
        assert_eq!(
            snap.data
                .secrets
                .get(&SecretName("OPENAI_API_KEY".into()))
                .map(|s| &s.ciphertext),
            Some(&vec![9, 8, 7])
        );
        assert!(snap.data.allocs.is_empty());

        let _ = std::fs::remove_dir_all(&tmp);
    }
}
