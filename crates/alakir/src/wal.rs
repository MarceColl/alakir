use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, Write};
use std::path::{Path, PathBuf};

use alakir_core::raft::{HardState, LogEntry, PersistEffect, Snapshot};
use alakir_core::state::{ClusterState, Command};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
enum WalRecord<C> {
    Entry(Box<LogEntry<C>>),
    TruncateFrom(u64),
}

#[derive(Debug, Clone)]
pub struct GenericLoadedWal<C, S> {
    pub hard_state: HardState,
    pub snapshot: Option<Snapshot<S>>,
    pub entries: Vec<LogEntry<C>>,
}

/// Crash-safe local Raft storage (atomic `hard_state.json` + `snapshot.json` +
/// CRC32-checksummed append-only `raft.wal`), generic over any Raft command `C` and snapshot `S`.
pub struct GenericWalStore<C, S> {
    dir: PathBuf,
    wal_file: File,
    /// In-memory mirror of live entries > snapshot_index for clean compaction rewrites.
    live_entries: BTreeMap<u64, LogEntry<C>>,
    snapshot_index: u64,
    _snap: std::marker::PhantomData<S>,
}

/// Control-plane Raft WAL store alias.
pub type WalStore = GenericWalStore<Command, ClusterState>;
/// Control-plane loaded WAL alias.
pub type LoadedWal = GenericLoadedWal<Command, ClusterState>;

impl<C, S> GenericWalStore<C, S>
where
    C: Clone + Serialize + DeserializeOwned,
    S: Clone + Serialize + DeserializeOwned,
{
    pub fn open(dir: impl AsRef<Path>) -> io::Result<(Self, GenericLoadedWal<C, S>)> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;

        let hard_state =
            read_json_if_exists::<HardState>(&dir.join("hard_state.json"))?.unwrap_or_default();
        let snapshot = read_json_if_exists::<Snapshot<S>>(&dir.join("snapshot.json"))?;
        let snapshot_index = snapshot.as_ref().map_or(0, |s| s.last_included_index);

        let wal_path = dir.join("raft.wal");
        let (live_entries, valid_len) = replay_wal::<C>(&wal_path, snapshot_index)?;

        // Truncate any torn tail left by a mid-write crash.
        let wal_file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&wal_path)?;
        if wal_file.metadata()?.len() > valid_len {
            wal_file.set_len(valid_len)?;
            wal_file.sync_all()?;
        }
        drop(wal_file);

        let wal_file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&wal_path)?;

        let loaded = GenericLoadedWal {
            hard_state,
            snapshot,
            entries: live_entries.values().cloned().collect(),
        };

        Ok((
            Self {
                dir,
                wal_file,
                live_entries,
                snapshot_index,
                _snap: std::marker::PhantomData,
            },
            loaded,
        ))
    }

    pub fn apply(&mut self, eff: &PersistEffect<C, S>) -> io::Result<()> {
        match eff {
            PersistEffect::HardState(hs) => self.persist_hard_state(hs),
            PersistEffect::TruncateEntriesFrom(idx) => self.truncate_from(*idx),
            PersistEffect::Entries(entries) => self.persist_entries(entries),
            PersistEffect::Snapshot(snap) => self.persist_snapshot(snap),
        }
    }

    /// Group-commit a slice of `PersistEffect`s, coalescing contiguous `Entries` effects into
    /// a single `write` + single `sync_all()` fsync.
    pub fn apply_batch(&mut self, effects: &[PersistEffect<C, S>]) -> io::Result<()> {
        let mut batched_entries: Vec<LogEntry<C>> = Vec::new();
        for eff in effects {
            match eff {
                PersistEffect::Entries(entries) => {
                    batched_entries.extend(entries.iter().cloned());
                }
                other => {
                    if !batched_entries.is_empty() {
                        self.persist_entries(&batched_entries)?;
                        batched_entries.clear();
                    }
                    self.apply(other)?;
                }
            }
        }
        if !batched_entries.is_empty() {
            self.persist_entries(&batched_entries)?;
        }
        Ok(())
    }

    pub fn persist_hard_state(&mut self, hs: &HardState) -> io::Result<()> {
        let bytes = serde_json::to_vec(hs).map_err(io::Error::other)?;
        atomic_write_file(&self.dir, "hard_state.json", &bytes)
    }

    pub fn persist_entries(&mut self, entries: &[LogEntry<C>]) -> io::Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        for entry in entries {
            write_wal_record(
                &mut self.wal_file,
                &WalRecord::Entry(Box::new(entry.clone())),
            )?;
            if entry.index > self.snapshot_index {
                self.live_entries.insert(entry.index, entry.clone());
            }
        }
        self.wal_file.sync_all()
    }

    pub fn truncate_from(&mut self, from_index: u64) -> io::Result<()> {
        write_wal_record::<C>(&mut self.wal_file, &WalRecord::TruncateFrom(from_index))?;
        self.wal_file.sync_all()?;
        self.live_entries.split_off(&from_index);
        Ok(())
    }

    pub fn persist_snapshot(&mut self, snap: &Snapshot<S>) -> io::Result<()> {
        // 1. Atomically persist snapshot.json FIRST so a crash before WAL rewrite stays consistent.
        let bytes = serde_json::to_vec(snap).map_err(io::Error::other)?;
        atomic_write_file(&self.dir, "snapshot.json", &bytes)?;

        // 2. Compact raft.wal to only entries strictly after snapshot.last_included_index.
        self.snapshot_index = snap.last_included_index;
        self.live_entries
            .retain(|&idx, _| idx > self.snapshot_index);

        let mut buf = Vec::new();
        for entry in self.live_entries.values() {
            write_wal_record(&mut buf, &WalRecord::Entry(Box::new(entry.clone())))?;
        }
        atomic_write_file(&self.dir, "raft.wal", &buf)?;

        // Reopen append handle to the newly renamed raft.wal.
        self.wal_file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.dir.join("raft.wal"))?;
        Ok(())
    }
}

fn replay_wal<C: DeserializeOwned>(
    path: &Path,
    snapshot_index: u64,
) -> io::Result<(BTreeMap<u64, LogEntry<C>>, u64)> {
    if !path.exists() {
        return Ok((BTreeMap::new(), 0));
    }
    let file = File::open(path)?;
    let file_len = file.metadata()?.len();
    let mut reader = BufReader::new(file);

    let mut entries: BTreeMap<u64, LogEntry<C>> = BTreeMap::new();
    let mut offset: u64 = 0;
    let mut line = String::new();

    loop {
        line.clear();
        let n = reader.read_line(&mut line)?;
        if n == 0 {
            break;
        }
        let next_offset = offset + n as u64;
        let is_eof = next_offset >= file_len;

        match parse_wal_line::<C>(&line) {
            Ok(WalRecord::Entry(entry)) => {
                entries.insert(entry.index, *entry);
                offset = next_offset;
            }
            Ok(WalRecord::TruncateFrom(from_idx)) => {
                entries.split_off(&from_idx);
                offset = next_offset;
            }
            Err(_) if is_eof => {
                // Torn tail from crash mid-write: stop here and truncate back to `offset`.
                break;
            }
            Err(e) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("corrupt WAL record at offset {offset}: {e}"),
                ));
            }
        }
    }

    entries.retain(|&idx, _| idx > snapshot_index);
    Ok((entries, offset))
}

fn write_wal_record<C: Serialize>(w: &mut impl Write, record: &WalRecord<C>) -> io::Result<()> {
    let payload = serde_json::to_string(record).map_err(io::Error::other)?;
    let crc = crc32(payload.as_bytes());
    writeln!(w, "{crc:08x} {payload}")
}

fn parse_wal_line<C: DeserializeOwned>(line: &str) -> Result<WalRecord<C>, String> {
    if !line.ends_with('\n') {
        return Err("missing newline (torn record)".into());
    }
    let trimmed = line.trim_end_matches(['\r', '\n']);
    let Some((crc_hex, payload)) = trimmed.split_once(' ') else {
        return Err("missing crc separator".into());
    };
    let expected = u32::from_str_radix(crc_hex, 16).map_err(|e| e.to_string())?;
    let actual = crc32(payload.as_bytes());
    if expected != actual {
        return Err(format!(
            "crc mismatch: expected {expected:08x}, got {actual:08x}"
        ));
    }
    serde_json::from_str(payload).map_err(|e| e.to_string())
}

fn read_json_if_exists<T: DeserializeOwned>(path: &Path) -> io::Result<Option<T>> {
    if !path.exists() {
        return Ok(None);
    }
    let bytes = fs::read(path)?;
    let val = serde_json::from_slice(&bytes)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    Ok(Some(val))
}

pub(crate) fn atomic_write_file(dir: &Path, filename: &str, bytes: &[u8]) -> io::Result<()> {
    let tmp = dir.join(format!("{filename}.tmp"));
    let dst = dir.join(filename);
    {
        let mut f = File::create(&tmp)?;
        f.write_all(bytes)?;
        f.sync_all()?;
    }
    fs::rename(&tmp, &dst)?;
    // Best-effort directory fsync for rename durability.
    if let Ok(d) = File::open(dir) {
        let _ = d.sync_all();
    }
    Ok(())
}

/// Standard IEEE 802.3 CRC32 (zero external dependency).
fn crc32(bytes: &[u8]) -> u32 {
    let mut crc = 0xffff_ffffu32;
    for &b in bytes {
        crc ^= b as u32;
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xedb8_8320 & mask);
        }
    }
    !crc
}
