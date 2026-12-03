//! Leader-fenced, AES-256-GCM encrypted Core Raft (`ClusterState`) S3 backup & disaster recovery.
//!
//! Periodically snapshots committed `ClusterState` (only when `applied_index` has advanced — 0 S3
//! PUTs when idle!) into `<archive>/raft/cluster-state.enc`, encrypted with the cluster's 256-bit
//! `SecretKey` and authenticated with `(magic, leader_term, applied_index, created_at_ms)` as AAD.
//!
//! If all 3 Raft voter disks are permanently lost simultaneously, `restore_raft_backup_to_dir`
//! (`alakir raft-restore`) decrypts `raft/cluster-state.enc` and writes a clean bootstrap snapshot
//! preserving all services, workers, databases, DO shards, secrets, TLS certs, routes, crons, KV,
//! and strictly monotonic fencing counters.

use std::collections::BTreeSet;
use std::io;
use std::path::Path;

use alakir_core::raft::{HardState, MembershipConfig, PersistEffect, Snapshot};
use alakir_core::state::ClusterState;
use alakir_core::types::NodeId;
use serde::{Deserialize, Serialize};

use crate::crypto::SecretKey;
use crate::pg_archive::{ArchiveTarget, get_object, put_object};
use crate::wal::WalStore;

/// S3 relative key for the encrypted Core Raft cluster-state backup.
pub const RAFT_BACKUP_KEY: &str = "raft/cluster-state.enc";

/// Binary magic + format version (`AKRB` = Alakir Raft Backup, v1).
pub const RAFT_BACKUP_MAGIC: &[u8; 5] = b"AKRB\x01";

/// Unencrypted AAD header length: 5-byte magic + 3 * 8-byte little-endian u64s.
pub const RAFT_BACKUP_HEADER_LEN: usize = 5 + 8 + 8 + 8;

/// Default periodic Core Raft backup interval in seconds (dirty-only: 0 PUTs when idle).
pub const DEFAULT_RAFT_BACKUP_SECS: u64 = 60;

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

/// Upload a leader-fenced, AES-256-GCM encrypted Core Raft backup to S3 (`raft/cluster-state.enc`).
///
/// When `check_remote_fence` is true (on first backup of a leader term or explicit manual backup),
/// fetches the existing backup header first and refuses to overwrite a strictly newer
/// `(leader_term, applied_index)` with `PermissionDenied`.
pub async fn upload_raft_backup(
    target: &ArchiveTarget,
    secret_key: &SecretKey,
    hdr: RaftBackupHeader,
    state: &ClusterState,
    check_remote_fence: bool,
) -> io::Result<RaftBackupResult> {
    if check_remote_fence {
        match get_object(target, RAFT_BACKUP_KEY).await {
            Ok(existing) => {
                if let Ok(remote_hdr) = parse_backup_header(&existing)
                    && (remote_hdr.leader_term, remote_hdr.applied_index)
                        > (hdr.leader_term, hdr.applied_index)
                {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        format!(
                            "refusing stale Core Raft backup overwrite (local term={}, idx={} < remote term={}, idx={})",
                            hdr.leader_term,
                            hdr.applied_index,
                            remote_hdr.leader_term,
                            remote_hdr.applied_index
                        ),
                    ));
                }
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
    }

    let blob = encode_encrypted_raft_backup(secret_key, hdr, state)?;
    let bytes = blob.len();
    put_object(target, RAFT_BACKUP_KEY, blob).await?;
    Ok(RaftBackupResult {
        backed_up: true,
        leader_term: hdr.leader_term,
        applied_index: hdr.applied_index,
        created_at_ms: hdr.created_at_ms,
        bytes,
        key: RAFT_BACKUP_KEY.to_string(),
    })
}

/// Download and decrypt `raft/cluster-state.enc` from S3 and install it as a clean single-voter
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
    let blob = get_object(target, RAFT_BACKUP_KEY).await?;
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
                value: "enabled".into(),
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
    async fn leader_fenced_upload_and_full_disk_wipe_restore() {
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
                value: "v".into(),
                version: 3,
                updated_at_ms: 1_000,
            },
        );

        let r1 = upload_raft_backup(
            &target,
            &key,
            RaftBackupHeader {
                leader_term: 5,
                applied_index: 50,
                created_at_ms: 1000,
            },
            &state,
            true,
        )
        .await
        .unwrap();
        assert!(r1.backed_up);
        assert!(r1.bytes > RAFT_BACKUP_HEADER_LEN);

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
