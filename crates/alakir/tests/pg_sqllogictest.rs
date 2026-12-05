//! Tier A: Standalone `sqllogictest` PostgreSQL Compatibility Suite for Alakir Mini-Neon Postgres.
//!
//! Runs `.slt` test suites over a **real PostgreSQL v3 Wire Protocol (`pgwire`) TCP socket**
//! backed by `NeonCompute` + `PageServerCore` + fenced `expected_lsn` WAL commit semantics.
//!
//! Also honors `ALAKIR_EXTRA_SLT_DIR=/path/to/external/slt` to execute upstream PostgreSQL /
//! CockroachDB / SQLite `sqllogictest` suites directly against Alakir!

use std::fmt;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use alakir::neon_compute::{NeonCompute, NeonComputeBackend, spawn_pgwire_server};
use alakir::runtime::BoxFuture;
use alakir_core::pageserver::{LayerObject, PageServerConfig, PageServerCore};
use alakir_core::safekeeper::{CommittedWalEntry, Lsn, PageId, WalEntry};
use alakir_core::types::{BranchName, DbName};
use sqllogictest::{DB, DBOutput, DefaultColumnType, Runner};
use std::collections::BTreeMap;
use tokio::sync::{Mutex, watch};

/// In-memory single-node Safekeeper + real LSM `PageServerCore` backend for fast,
/// deterministic `sqllogictest` execution over real `pgwire` TCP.
struct InMemNeonState {
    pageserver: PageServerCore,
    layers: BTreeMap<String, LayerObject>,
    lsn: Lsn,
}

struct InMemNeonBackend {
    state: Mutex<InMemNeonState>,
}

impl InMemNeonBackend {
    fn new() -> Self {
        let mut ps = PageServerCore::new(PageServerConfig::default());
        ps.create_root_timeline("main")
            .expect("create root timeline");
        Self {
            state: Mutex::new(InMemNeonState {
                pageserver: ps,
                layers: BTreeMap::new(),
                lsn: 0,
            }),
        }
    }
}

impl NeonComputeBackend for InMemNeonBackend {
    fn ensure_awake<'a>(
        &'a self,
        _db: &'a DbName,
        _branch: &'a BranchName,
    ) -> BoxFuture<'a, io::Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn fence_token<'a>(
        &'a self,
        _db: &'a DbName,
        _branch: &'a BranchName,
    ) -> BoxFuture<'a, io::Result<u64>> {
        Box::pin(async { Ok(1) })
    }

    fn committed_lsn<'a>(
        &'a self,
        _db: &'a DbName,
        _branch: &'a BranchName,
    ) -> BoxFuture<'a, io::Result<Lsn>> {
        Box::pin(async { Ok(self.state.lock().await.lsn) })
    }

    fn get_page<'a>(
        &'a self,
        _db: &'a DbName,
        branch: &'a BranchName,
        page_id: PageId,
        lsn: Option<Lsn>,
    ) -> BoxFuture<'a, io::Result<(Lsn, Vec<u8>)>> {
        Box::pin(async move {
            let st = self.state.lock().await;
            let resolved = lsn.unwrap_or(st.lsn);
            let bytes = st
                .pageserver
                .get_page_at_lsn(&branch.0, page_id, resolved, |id| st.layers.get(id))
                .map_err(|e| io::Error::other(format!("{e:?}")))?;
            Ok((resolved, bytes))
        })
    }

    fn append_wal<'a>(
        &'a self,
        _db: &'a DbName,
        branch: &'a BranchName,
        entry: WalEntry,
    ) -> BoxFuture<'a, Result<CommittedWalEntry, String>> {
        Box::pin(async move {
            let mut st = self.state.lock().await;
            if let Some(expected) = entry.expected_lsn
                && expected != st.lsn
            {
                return Err(format!(
                    "lsn_conflict: expected_lsn={expected} current_lsn={}",
                    st.lsn
                ));
            }
            let next_lsn = st.lsn + 1;
            let committed = CommittedWalEntry {
                lsn: next_lsn,
                fence_token: entry.fence_token,
                tx_id: entry.tx_id,
                records: entry.records,
            };
            let _ = st.pageserver.create_root_timeline(&branch.0);
            if let Some(flushed) = st
                .pageserver
                .ingest_wal(&branch.0, &committed)
                .map_err(|e| format!("{e:?}"))?
            {
                st.layers.insert(flushed.id().to_string(), flushed);
            }
            st.lsn = next_lsn;
            Ok(committed)
        })
    }
}

#[derive(Debug)]
struct PgWireError {
    sqlstate: Option<String>,
    message: String,
}

impl fmt::Display for PgWireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(code) = &self.sqlstate {
            write!(f, "[{code}] {}", self.message)
        } else {
            write!(f, "{}", self.message)
        }
    }
}

impl std::error::Error for PgWireError {}

/// Real PostgreSQL v3 Wire Protocol client driving `sqllogictest::DB`.
struct PgWireSltClient {
    stream: TcpStream,
}

impl PgWireSltClient {
    fn connect(addr: SocketAddr, db_name: &str) -> Result<Self, PgWireError> {
        let mut stream = TcpStream::connect(addr).map_err(|e| PgWireError {
            sqlstate: Some("08006".into()),
            message: format!("connect failed: {e}"),
        })?;
        stream.set_nodelay(true).ok();

        // Send PostgreSQL v3 StartupMessage (protocol 196608).
        let mut body = Vec::new();
        body.extend_from_slice(&196608u32.to_be_bytes());
        body.extend_from_slice(b"user\0postgres\0database\0");
        body.extend_from_slice(db_name.as_bytes());
        body.push(0);
        body.push(0);
        let len = (body.len() + 4) as u32;
        stream
            .write_all(&len.to_be_bytes())
            .and_then(|_| stream.write_all(&body))
            .and_then(|_| stream.flush())
            .map_err(|e| PgWireError {
                sqlstate: Some("08006".into()),
                message: format!("startup write failed: {e}"),
            })?;

        // Drain startup messages until ReadyForQuery ('Z').
        loop {
            let (tag, payload) = read_pg_msg(&mut stream)?;
            match tag {
                b'Z' => break,
                b'E' => return Err(parse_error_payload(&payload)),
                _ => {}
            }
        }
        Ok(Self { stream })
    }
}

fn read_pg_msg(stream: &mut TcpStream) -> Result<(u8, Vec<u8>), PgWireError> {
    let mut hdr = [0u8; 5];
    stream.read_exact(&mut hdr).map_err(|e| PgWireError {
        sqlstate: Some("08006".into()),
        message: format!("read header failed: {e}"),
    })?;
    let tag = hdr[0];
    let len = u32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
    let mut payload = vec![0u8; len.saturating_sub(4)];
    stream.read_exact(&mut payload).map_err(|e| PgWireError {
        sqlstate: Some("08006".into()),
        message: format!("read payload failed: {e}"),
    })?;
    Ok((tag, payload))
}

fn parse_error_payload(payload: &[u8]) -> PgWireError {
    let mut sqlstate = None;
    let mut message = String::new();
    let mut i = 0;
    while i < payload.len() {
        let field = payload[i];
        i += 1;
        if field == 0 {
            break;
        }
        let end = payload[i..]
            .iter()
            .position(|&b| b == 0)
            .map(|p| i + p)
            .unwrap_or(payload.len());
        let val = String::from_utf8_lossy(&payload[i..end]).to_string();
        match field {
            b'C' => sqlstate = Some(val),
            b'M' => message = val,
            _ => {}
        }
        i = (end + 1).min(payload.len());
    }
    PgWireError { sqlstate, message }
}

fn parse_data_row(payload: &[u8]) -> Vec<String> {
    if payload.len() < 2 {
        return Vec::new();
    }
    let ncols = u16::from_be_bytes([payload[0], payload[1]]) as usize;
    let mut cur = &payload[2..];
    let mut row = Vec::with_capacity(ncols);
    for _ in 0..ncols {
        if cur.len() < 4 {
            break;
        }
        let flen = i32::from_be_bytes([cur[0], cur[1], cur[2], cur[3]]);
        cur = &cur[4..];
        if flen < 0 {
            row.push("NULL".to_string());
        } else {
            let n = (flen as usize).min(cur.len());
            let s = String::from_utf8_lossy(&cur[..n]).to_string();
            if s.is_empty() {
                row.push("(empty)".to_string());
            } else {
                row.push(s);
            }
            cur = &cur[n..];
        }
    }
    row
}

impl DB for PgWireSltClient {
    type Error = PgWireError;
    type ColumnType = DefaultColumnType;

    fn engine_name(&self) -> &str {
        "postgresql"
    }

    fn error_sql_state(err: &Self::Error) -> Option<String> {
        err.sqlstate.clone()
    }

    fn shutdown(&mut self) {
        let _ = self.stream.write_all(&[b'X', 0, 0, 0, 4]);
        let _ = self.stream.flush();
    }

    fn run(&mut self, sql: &str) -> Result<DBOutput<Self::ColumnType>, Self::Error> {
        // Send Simple Query ('Q').
        let mut payload = sql.as_bytes().to_vec();
        payload.push(0);
        let len = (payload.len() + 4) as u32;
        let mut frame = Vec::with_capacity(5 + payload.len());
        frame.push(b'Q');
        frame.extend_from_slice(&len.to_be_bytes());
        frame.extend_from_slice(&payload);
        self.stream
            .write_all(&frame)
            .and_then(|_| self.stream.flush())
            .map_err(|e| PgWireError {
                sqlstate: Some("08006".into()),
                message: format!("write query failed: {e}"),
            })?;

        let mut ncols: Option<usize> = None;
        let mut rows: Vec<Vec<String>> = Vec::new();
        let mut cmd_tag = String::new();
        let mut err: Option<PgWireError> = None;

        loop {
            let (tag, body) = read_pg_msg(&mut self.stream)?;
            match tag {
                b'T' => {
                    if body.len() >= 2 {
                        ncols = Some(u16::from_be_bytes([body[0], body[1]]) as usize);
                    }
                }
                b'D' => {
                    rows.push(parse_data_row(&body));
                }
                b'C' => {
                    let end = body.iter().position(|&b| b == 0).unwrap_or(body.len());
                    cmd_tag = String::from_utf8_lossy(&body[..end]).to_string();
                }
                b'E' => {
                    err = Some(parse_error_payload(&body));
                }
                b'Z' => break,
                _ => {}
            }
        }

        if let Some(e) = err {
            return Err(e);
        }
        if let Some(n) = ncols {
            Ok(DBOutput::Rows {
                types: vec![DefaultColumnType::Any; n],
                rows,
            })
        } else {
            let affected = cmd_tag
                .split_whitespace()
                .last()
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(0);
            Ok(DBOutput::StatementComplete(affected))
        }
    }
}

async fn run_slt_file(path: &Path) {
    let backend = Arc::new(InMemNeonBackend::new());
    let compute = Arc::new(NeonCompute::new(backend));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let addr = spawn_pgwire_server("127.0.0.1:0", DbName("slt".into()), compute, shutdown_rx)
        .await
        .expect("spawn pgwire server");

    let path_buf = path.to_path_buf();
    let res = tokio::task::spawn_blocking(move || {
        let mut runner = Runner::new(move || async move { PgWireSltClient::connect(addr, "slt") });
        runner.add_label("postgresql");
        runner.add_label("postgres");
        if path_buf.extension().and_then(|e| e.to_str()) == Some("test") {
            runner.with_hash_threshold(8);
            runner.with_validator(|normalizer, actual, expected| {
                if sqllogictest::default_validator(normalizer, actual, expected) {
                    return true;
                }
                let a: Vec<String> = actual
                    .iter()
                    .flat_map(|row| row.iter().map(&normalizer))
                    .collect();
                let e: Vec<String> = expected.iter().map(&normalizer).collect();
                a == e
            });
        }
        runner.run_file(&path_buf)
    })
    .await
    .expect("sqllogictest blocking task panicked");

    let _ = shutdown_tx.send(true);
    if let Err(err) = res {
        panic!(
            "sqllogictest FAILED in {}:\n{}",
            path.display(),
            err.display(false)
        );
    }
}

fn collect_slt_files(dir: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    let Ok(entries) = std::fs::read_dir(dir) else {
        return files;
    };
    for entry in entries.flatten() {
        let p = entry.path();
        if p.is_dir() {
            files.extend(collect_slt_files(&p));
        } else if let Some(ext) = p.extension().and_then(|e| e.to_str())
            && matches!(ext, "slt" | "test")
        {
            files.push(p);
        }
    }
    files.sort();
    files
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_pg_sqllogictest_compat_suite() {
    let slt_dir = std::env::var_os("ALAKIR_SLT_DIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/slt"));
    let files = collect_slt_files(&slt_dir);
    assert!(
        !files.is_empty(),
        "expected .slt files in {}",
        slt_dir.display()
    );
    for file in &files {
        eprintln!("Running sqllogictest: {}", file.display());
        run_slt_file(file).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_external_sqllogictest_dir() {
    let Ok(dir) = std::env::var("ALAKIR_EXTRA_SLT_DIR") else {
        return;
    };
    let files = collect_slt_files(Path::new(&dir));
    assert!(
        !files.is_empty(),
        "ALAKIR_EXTRA_SLT_DIR={dir} contained no .slt/.test files"
    );
    for file in &files {
        eprintln!("Running external sqllogictest: {}", file.display());
        run_slt_file(file).await;
    }
}
