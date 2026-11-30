use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, Write};
use std::path::{Path, PathBuf};

use alakir_core::raft::{HardState, LogEntry, PersistEffect, Snapshot};
use alakir_core::state::{ClusterState, Command};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
enum WalRecord {
    Entry(Box<LogEntry<Command>>),
    TruncateFrom(u64),
}

#[derive(Debug, Clone)]
pub struct LoadedWal {
    pub hard_state: HardState,
    pub snapshot: Option<Snapshot<ClusterState>>,
    pub entries: Vec<LogEntry<Command>>,
}

/// Crash-safe local Raft storage (atomic `hard_state.json` + `snapshot.json` +
/// CRC32-checksummed append-only `raft.wal`).
pub struct WalStore {
    dir: PathBuf,
    wal_file: File,
    /// In-memory mirror of live entries > snapshot_index for clean compaction rewrites.
    live_entries: Vec<LogEntry<Command>>,
    snapshot_index: u64,
}

impl WalStore {
    pub fn open(dir: impl AsRef<Path>) -> io::Result<(Self, LoadedWal)> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;

        let hard_state = read_json_if_exists::<HardState>(&dir.join("hard_state.json"))?
            .unwrap_or(HardState {
                current_term: 0,
                voted_for: None,
            });
        let snapshot = read_json_if_exists::<Snapshot<ClusterState>>(&dir.join("snapshot.json"))?;
        let snapshot_index = snapshot.as_ref().map_or(0, |s| s.last_included_index);

        let wal_path = dir.join("raft.wal");
        let (entries, valid_len) = replay_wal(&wal_path, snapshot_index)?;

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

        let loaded = LoadedWal {
            hard_state,
            snapshot,
            entries: entries.clone(),
        };

        Ok((
            Self {
                dir,
                wal_file,
                live_entries: entries,
                snapshot_index,
            },
            loaded,
        ))
    }

    pub fn apply(&mut self, eff: &PersistEffect<Command, ClusterState>) -> io::Result<()> {
        match eff {
            PersistEffect::HardState(hs) => self.persist_hard_state(hs),
            PersistEffect::TruncateEntriesFrom(idx) => self.truncate_from(*idx),
            PersistEffect::Entries(entries) => self.persist_entries(entries),
            PersistEffect::Snapshot(snap) => self.persist_snapshot(snap),
        }
    }

    pub fn persist_hard_state(&mut self, hs: &HardState) -> io::Result<()> {
        let bytes = serde_json::to_vec(hs).map_err(io::Error::other)?;
        atomic_write_file(&self.dir, "hard_state.json", &bytes)
    }

    pub fn persist_entries(&mut self, entries: &[LogEntry<Command>]) -> io::Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        for entry in entries {
            write_wal_record(&mut self.wal_file, &WalRecord::Entry(Box::new(entry.clone())))?;
            if entry.index > self.snapshot_index {
                if let Some(pos) = self.live_entries.iter().position(|e| e.index == entry.index) {
                    self.live_entries[pos] = entry.clone();
                } else {
                    self.live_entries.push(entry.clone());
                }
            }
        }
        self.live_entries.sort_by_key(|e| e.index);
        self.wal_file.sync_all()
    }

    pub fn truncate_from(&mut self, from_index: u64) -> io::Result<()> {
        write_wal_record(&mut self.wal_file, &WalRecord::TruncateFrom(from_index))?;
        self.wal_file.sync_all()?;
        self.live_entries.retain(|e| e.index < from_index);
        Ok(())
    }

    pub fn persist_snapshot(&mut self, snap: &Snapshot<ClusterState>) -> io::Result<()> {
        // 1. Atomically persist snapshot.json FIRST so a crash before WAL rewrite stays consistent.
        let bytes = serde_json::to_vec(snap).map_err(io::Error::other)?;
        atomic_write_file(&self.dir, "snapshot.json", &bytes)?;

        // 2. Compact raft.wal to only entries strictly after snapshot.last_included_index.
        self.snapshot_index = snap.last_included_index;
        self.live_entries.retain(|e| e.index > self.snapshot_index);

        let mut buf = Vec::new();
        for entry in &self.live_entries {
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

fn replay_wal(path: &Path, snapshot_index: u64) -> io::Result<(Vec<LogEntry<Command>>, u64)> {
    if !path.exists() {
        return Ok((Vec::new(), 0));
    }
    let file = File::open(path)?;
    let file_len = file.metadata()?.len();
    let mut reader = BufReader::new(file);

    let mut entries: Vec<LogEntry<Command>> = Vec::new();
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

        match parse_wal_line(&line) {
            Ok(WalRecord::Entry(entry)) => {
                let entry = *entry;
                if let Some(pos) = entries.iter().position(|e| e.index == entry.index) {
                    entries[pos] = entry;
                } else {
                    entries.push(entry);
                }
                offset = next_offset;
            }
            Ok(WalRecord::TruncateFrom(from_idx)) => {
                entries.retain(|e| e.index < from_idx);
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

    entries.retain(|e| e.index > snapshot_index);
    entries.sort_by_key(|e| e.index);
    Ok((entries, offset))
}

fn write_wal_record(w: &mut impl Write, record: &WalRecord) -> io::Result<()> {
    let payload = serde_json::to_string(record).map_err(io::Error::other)?;
    let crc = crc32(payload.as_bytes());
    writeln!(w, "{crc:08x} {payload}")
}

fn parse_wal_line(line: &str) -> Result<WalRecord, String> {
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
        return Err(format!("crc mismatch: expected {expected:08x}, got {actual:08x}"));
    }
    serde_json::from_str(payload).map_err(|e| e.to_string())
}

fn read_json_if_exists<T: for<'de> Deserialize<'de>>(path: &Path) -> io::Result<Option<T>> {
    if !path.exists() {
        return Ok(None);
    }
    let bytes = fs::read(path)?;
    let val = serde_json::from_slice(&bytes)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    Ok(Some(val))
}

fn atomic_write_file(dir: &Path, filename: &str, bytes: &[u8]) -> io::Result<()> {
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
