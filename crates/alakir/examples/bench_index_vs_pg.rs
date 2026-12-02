//! Apples-to-apples release benchmark:
//! Mini-Neon (`SeqScan` vs `IndexScan` in-process & `pgwire` TCP) vs local PostgreSQL (`pgwire` TCP).
//!
//! Run with:
//!   cargo run --release -p alakir --example bench_index_vs_pg
//!   BENCH_ROWS=50000 BENCH_ITERS=500 cargo run --release -p alakir --example bench_index_vs_pg

use std::collections::BTreeMap;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use alakir::neon_compute::{NeonCompute, NeonComputeBackend, spawn_pgwire_server};
use alakir::runtime::BoxFuture;
use alakir_core::pageserver::{LayerObject, PageServerConfig, PageServerCore};
use alakir_core::safekeeper::{CommittedWalEntry, Lsn, PageId, WalEntry};
use alakir_core::types::{BranchName, DbName};
use tokio::sync::{Mutex, watch};

struct InMemState {
    pageserver: PageServerCore,
    layers: BTreeMap<String, LayerObject>,
    lsn: Lsn,
}

struct InMemBackend {
    state: Mutex<InMemState>,
}

impl InMemBackend {
    fn new() -> Self {
        let mut ps = PageServerCore::new(PageServerConfig::default());
        ps.create_root_timeline("main").expect("create main");
        Self {
            state: Mutex::new(InMemState {
                pageserver: ps,
                layers: BTreeMap::new(),
                lsn: 0,
            }),
        }
    }
}

impl NeonComputeBackend for InMemBackend {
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
                .map_err(|e| io::Error::other(e.to_string()))?;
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
            st.lsn += 1;
            let committed = CommittedWalEntry {
                lsn: st.lsn,
                fence_token: entry.fence_token,
                tx_id: entry.tx_id,
                records: entry.records,
            };
            if let Some(delta) = st
                .pageserver
                .ingest_wal(&branch.0, &committed)
                .map_err(|e| e.to_string())?
            {
                st.layers.insert(delta.id().to_string(), delta);
            }
            Ok(committed)
        })
    }
}

/// Minimal PostgreSQL v3 Simple Query (`Q`) client shared verbatim between Mini-Neon and Postgres!
struct PgWireClient {
    stream: TcpStream,
}

impl PgWireClient {
    fn connect(addr: SocketAddr, user: &str, db: &str) -> io::Result<Self> {
        let mut stream = TcpStream::connect(addr)?;
        stream.set_nodelay(true)?;
        // StartupMessage (protocol 3.0 = 196608)
        let mut body = Vec::new();
        body.extend_from_slice(&196_608i32.to_be_bytes());
        for (k, v) in [("user", user), ("database", db)] {
            body.extend_from_slice(k.as_bytes());
            body.push(0);
            body.extend_from_slice(v.as_bytes());
            body.push(0);
        }
        body.push(0);
        let len = (body.len() + 4) as i32;
        stream.write_all(&len.to_be_bytes())?;
        stream.write_all(&body)?;
        stream.flush()?;

        // Drain startup messages until ReadyForQuery ('Z').
        loop {
            let mut hdr = [0u8; 5];
            stream.read_exact(&mut hdr)?;
            let mtype = hdr[0];
            let mlen = i32::from_be_bytes(hdr[1..5].try_into().unwrap()) as usize;
            let mut payload = vec![0u8; mlen.saturating_sub(4)];
            stream.read_exact(&mut payload)?;
            if mtype == b'E' {
                return Err(io::Error::other(format!(
                    "pg startup error: {}",
                    String::from_utf8_lossy(&payload)
                )));
            }
            if mtype == b'Z' {
                break;
            }
        }
        Ok(Self { stream })
    }

    fn query_row_count(&mut self, sql: &str) -> io::Result<usize> {
        let mut msg = Vec::with_capacity(sql.len() + 6);
        msg.push(b'Q');
        let len = (sql.len() + 5) as i32;
        msg.extend_from_slice(&len.to_be_bytes());
        msg.extend_from_slice(sql.as_bytes());
        msg.push(0);
        self.stream.write_all(&msg)?;
        self.stream.flush()?;

        let mut rows = 0usize;
        let mut err: Option<String> = None;
        loop {
            let mut hdr = [0u8; 5];
            self.stream.read_exact(&mut hdr)?;
            let mtype = hdr[0];
            let mlen = i32::from_be_bytes(hdr[1..5].try_into().unwrap()) as usize;
            let mut payload = vec![0u8; mlen.saturating_sub(4)];
            self.stream.read_exact(&mut payload)?;
            match mtype {
                b'D' => rows += 1,
                b'E' => err = Some(String::from_utf8_lossy(&payload).into_owned()),
                b'Z' => break,
                _ => {}
            }
        }
        if let Some(e) = err {
            return Err(io::Error::other(e));
        }
        Ok(rows)
    }
}

struct LocalPostgres {
    child: Child,
    dir: PathBuf,
    addr: SocketAddr,
    user: String,
}

impl LocalPostgres {
    fn try_start() -> Option<Self> {
        let initdb = Command::new("which").arg("initdb").output().ok()?;
        let postgres = Command::new("which").arg("postgres").output().ok()?;
        if !initdb.status.success() || !postgres.status.success() {
            return None;
        }
        let user = std::env::var("USER").unwrap_or_else(|_| "postgres".into());
        let dir = std::env::temp_dir().join(format!("alakir-pg-bench-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).ok()?;

        let init_status = Command::new("initdb")
            .args([
                "-D",
                dir.to_str()?,
                "-U",
                &user,
                "--auth=trust",
                "--no-locale",
                "-E",
                "UTF8",
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .ok()?;
        if !init_status.success() {
            return None;
        }

        let listener = TcpListener::bind("127.0.0.1:0").ok()?;
        let port = listener.local_addr().ok()?.port();
        drop(listener);

        let child = Command::new("postgres")
            .args([
                "-D",
                dir.to_str()?,
                "-h",
                "127.0.0.1",
                "-p",
                &port.to_string(),
                "-k",
                dir.to_str()?,
                "-c",
                "shared_buffers=256MB",
                "-c",
                "fsync=off",
                "-c",
                "synchronous_commit=off",
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .ok()?;

        let addr: SocketAddr = format!("127.0.0.1:{port}").parse().ok()?;
        for _ in 0..80 {
            if PgWireClient::connect(addr, &user, "postgres").is_ok() {
                return Some(Self {
                    child,
                    dir,
                    addr,
                    user,
                });
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        None
    }
}

impl Drop for LocalPostgres {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[derive(Clone)]
struct BenchStats {
    p50_us: f64,
    p95_us: f64,
    p99_us: f64,
    qps: f64,
    sample_rows: usize,
}

fn summarize(mut durs: Vec<Duration>, sample_rows: usize) -> BenchStats {
    durs.sort_unstable();
    let total: Duration = durs.iter().copied().sum();
    let n = durs.len().max(1);
    let pct = |p: f64| -> f64 {
        let idx = ((p * (n as f64 - 1.0)).round() as usize).min(n - 1);
        durs[idx].as_secs_f64() * 1_000_000.0
    };
    BenchStats {
        p50_us: pct(0.50),
        p95_us: pct(0.95),
        p99_us: pct(0.99),
        qps: (n as f64) / total.as_secs_f64().max(1e-9),
        sample_rows,
    }
}

fn build_seed_batches(n_rows: usize) -> Vec<String> {
    let poses = ["noun", "verb", "adj", "adv"];
    let mut batches = Vec::new();
    let chunk = 1_000;
    for start in (1..=n_rows).step_by(chunk) {
        let end = (start + chunk - 1).min(n_rows);
        let mut vals = Vec::with_capacity(end - start + 1);
        for id in start..=end {
            let pos = poses[id % poses.len()];
            let reading = format!("r-{id:06}");
            let kanji = format!("漢{id}");
            let freq = (id * 7919) % 10_000;
            let active = id % 5 != 0;
            vals.push(format!(
                "({id}, '{pos}', '{reading}', '{kanji}', {freq}, {active})"
            ));
        }
        batches.push(format!(
            "INSERT INTO entries (id, pos, reading, kanji, freq, active) VALUES {};",
            vals.join(", ")
        ));
    }
    batches
}

fn build_workloads(n_rows: usize, iters: usize) -> Vec<(&'static str, Vec<String>)> {
    let poses = ["noun", "verb", "adj", "adv"];
    let mut rng: u64 = 0xB34C_11C0;
    let mut next = || {
        rng = rng
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        rng
    };

    let mut pk_eq = Vec::with_capacity(iters);
    let mut comp_eq = Vec::with_capacity(iters);
    let mut prefix_like = Vec::with_capacity(iters);
    let mut range_int = Vec::with_capacity(iters);
    let mut partial_eq = Vec::with_capacity(iters);

    for _ in 0..iters {
        let id = ((next() as usize) % n_rows) + 1;
        let pos = poses[id % poses.len()];
        pk_eq.push(format!(
            "SELECT reading, kanji FROM entries WHERE id = {id}"
        ));
        comp_eq.push(format!(
            "SELECT id, kanji FROM entries WHERE pos = '{pos}' AND reading = 'r-{id:06}'"
        ));
        let pfx_base = ((id / 100) * 100).max(100);
        let pfx = format!("r-{:04}", pfx_base / 100);
        prefix_like.push(format!(
            "SELECT id, reading FROM entries WHERE pos = '{pos}' AND reading LIKE '{pfx}%'"
        ));
        let lo = (next() % 9_900) as usize;
        range_int.push(format!(
            "SELECT id, reading FROM entries WHERE freq >= {lo} AND freq <= {}",
            lo + 25
        ));
        // Pick an active row (id % 5 != 0)
        let active_id = if id.is_multiple_of(5) {
            (id % n_rows) + 1
        } else {
            id
        };
        partial_eq.push(format!(
            "SELECT id, kanji FROM entries WHERE reading = 'r-{active_id:06}' AND active = true"
        ));
    }

    vec![
        ("pk_eq", pk_eq),
        ("composite_eq", comp_eq),
        ("prefix_like", prefix_like),
        ("range_int", range_int),
        ("partial_eq", partial_eq),
    ]
}

const SCHEMA_SQL: &str = "CREATE TABLE entries (
    id INT PRIMARY KEY,
    pos TEXT NOT NULL,
    reading TEXT NOT NULL,
    kanji TEXT,
    freq INT NOT NULL,
    active BOOL NOT NULL
);";

const INDEXES_SQL: &[&str] = &[
    "CREATE INDEX idx_entries_pos_reading ON entries (pos, reading);",
    "CREATE INDEX idx_entries_freq ON entries (freq);",
    "CREATE INDEX idx_entries_active_reading ON entries (reading) WHERE active = true;",
];

#[tokio::main]
async fn main() {
    let n_rows: usize = std::env::var("BENCH_ROWS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(20_000);
    let iters: usize = std::env::var("BENCH_ITERS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(300);

    println!("=== Mini-Neon vs PostgreSQL Index Benchmark ===");
    println!("rows={n_rows}, warm_iters_per_workload={iters}\n");

    let batches = build_seed_batches(n_rows);
    let workloads = build_workloads(n_rows, iters);

    // 1. Seed Mini-Neon
    let compute = Arc::new(NeonCompute::new(Arc::new(InMemBackend::new())));
    let db = DbName("bench".into());
    let br = BranchName::main();

    let t_seed = Instant::now();
    compute.execute_sql(&db, &br, SCHEMA_SQL).await.unwrap();
    for b in &batches {
        compute.execute_sql(&db, &br, b).await.unwrap();
    }
    println!(
        "Mini-Neon seed ({n_rows} rows): {:.1} ms",
        t_seed.elapsed().as_secs_f64() * 1000.0
    );

    // 2. Measure Mini-Neon SeqScan (in-process, before secondary indexes; fewer iters since O(N)!)
    let seq_iters = iters.min(30);
    let mut seq_stats: BTreeMap<&str, BenchStats> = BTreeMap::new();
    for (name, qs) in &workloads {
        // Warm 1 query to populate CachedTable rows for fair comparison
        let _ = compute.execute_sql(&db, &br, &qs[0]).await.unwrap();
        let mut durs = Vec::with_capacity(seq_iters);
        let mut last_rows = 0;
        for q in qs.iter().take(seq_iters) {
            let t0 = Instant::now();
            let r = compute.execute_sql(&db, &br, q).await.unwrap();
            durs.push(t0.elapsed());
            last_rows = r.rows.len();
        }
        seq_stats.insert(*name, summarize(durs, last_rows));
    }

    // 3. Create secondary + composite + partial indexes on Mini-Neon
    let t_idx = Instant::now();
    for sql in INDEXES_SQL {
        compute.execute_sql(&db, &br, sql).await.unwrap();
    }
    // Warm the index build on first read (lazy B-tree materialization per LSN)
    let _ = compute
        .execute_sql(&db, &br, &workloads[1].1[0])
        .await
        .unwrap();
    println!(
        "Mini-Neon CREATE INDEX (3 indexes + warm build): {:.1} ms",
        t_idx.elapsed().as_secs_f64() * 1000.0
    );

    // 4. Measure Mini-Neon IndexScan (in-process)
    let mut neon_inproc: BTreeMap<&str, BenchStats> = BTreeMap::new();
    for (name, qs) in &workloads {
        let mut durs = Vec::with_capacity(iters);
        let mut last_rows = 0;
        for q in qs {
            let t0 = Instant::now();
            let r = compute.execute_sql(&db, &br, q).await.unwrap();
            durs.push(t0.elapsed());
            last_rows = r.rows.len();
        }
        neon_inproc.insert(*name, summarize(durs, last_rows));
    }

    // 5. Measure Mini-Neon IndexScan over real `pgwire` TCP!
    let (sd_tx, sd_rx) = watch::channel(false);
    let neon_addr = spawn_pgwire_server("127.0.0.1:0", db.clone(), compute.clone(), sd_rx)
        .await
        .unwrap();
    let mut neon_pgwire: BTreeMap<&str, BenchStats> = BTreeMap::new();
    let workloads_tcp = workloads.clone();
    let neon_pgwire_res = tokio::task::spawn_blocking(move || {
        let mut cli = PgWireClient::connect(neon_addr, "alakir", "bench").unwrap();
        let mut map = BTreeMap::new();
        for (name, qs) in &workloads_tcp {
            let mut durs = Vec::with_capacity(qs.len());
            let mut last_rows = 0;
            for q in qs {
                let t0 = Instant::now();
                last_rows = cli.query_row_count(q).unwrap();
                durs.push(t0.elapsed());
            }
            map.insert(*name, summarize(durs, last_rows));
        }
        map
    })
    .await
    .unwrap();
    neon_pgwire.extend(neon_pgwire_res);
    let _ = sd_tx.send(true);

    // 6. Measure Real Local PostgreSQL over identical `pgwire` TCP!
    let mut pg_stats: Option<BTreeMap<&str, BenchStats>> = None;
    if let Some(pg) = LocalPostgres::try_start() {
        let pg_addr = pg.addr;
        let pg_user = pg.user.clone();
        let batches_pg = batches.clone();
        let workloads_pg = workloads.clone();
        let (seed_ms, idx_ms, stats) = tokio::task::spawn_blocking(move || {
            let mut cli = PgWireClient::connect(pg_addr, &pg_user, "postgres").unwrap();
            let t0 = Instant::now();
            cli.query_row_count(SCHEMA_SQL).unwrap();
            for b in &batches_pg {
                cli.query_row_count(b).unwrap();
            }
            let seed_ms = t0.elapsed().as_secs_f64() * 1000.0;
            let t1 = Instant::now();
            for sql in INDEXES_SQL {
                cli.query_row_count(sql).unwrap();
            }
            cli.query_row_count("ANALYZE entries;").unwrap();
            let idx_ms = t1.elapsed().as_secs_f64() * 1000.0;

            let mut map = BTreeMap::new();
            for (name, qs) in &workloads_pg {
                // Warm 5 queries
                for q in qs.iter().take(5) {
                    let _ = cli.query_row_count(q).unwrap();
                }
                let mut durs = Vec::with_capacity(qs.len());
                let mut last_rows = 0;
                for q in qs {
                    let t = Instant::now();
                    last_rows = cli.query_row_count(q).unwrap();
                    durs.push(t.elapsed());
                }
                map.insert(*name, summarize(durs, last_rows));
            }
            (seed_ms, idx_ms, map)
        })
        .await
        .unwrap();
        println!("PostgreSQL seed ({n_rows} rows): {seed_ms:.1} ms");
        println!("PostgreSQL CREATE INDEX (3 indexes + ANALYZE): {idx_ms:.1} ms");
        pg_stats = Some(stats);
        drop(pg);
    } else {
        println!("(local postgres not available — skipping PostgreSQL baseline)");
    }

    println!(
        "\n{:<14} | {:>12} | {:>12} | {:>12} | {:>12} | {:>9} | {:>6}",
        "Workload", "SeqScan p50", "Neon-Idx p50", "Neon-TCP p50", "PG-TCP p50", "Speedup", "Rows"
    );
    println!("{}", "-".repeat(92));
    for (name, _) in &workloads {
        let s = &seq_stats[name];
        let ni = &neon_inproc[name];
        let nt = &neon_pgwire[name];
        let pg_str = pg_stats
            .as_ref()
            .map(|m| {
                let p = &m[name];
                assert_eq!(
                    ni.sample_rows, p.sample_rows,
                    "row count mismatch vs Postgres on {name}!"
                );
                format!("{:.0} us", p.p50_us)
            })
            .unwrap_or_else(|| "n/a".into());
        let speedup = s.p50_us / ni.p50_us.max(0.1);
        println!(
            "{:<14} | {:>9.0} us | {:>9.0} us | {:>9.0} us | {:>12} | {:>7.1}x | {:>6}",
            name, s.p50_us, ni.p50_us, nt.p50_us, pg_str, speedup, ni.sample_rows
        );
    }

    println!(
        "\n{:<14} | {:>12} | {:>12} | {:>12} | {:>12} | {:>12} | {:>12}",
        "Workload (p99/QPS)",
        "Neon-InProc p99",
        "Neon-TCP p99",
        "PG-TCP p99",
        "Neon-InProc QPS",
        "Neon-TCP QPS",
        "PG-TCP QPS"
    );
    println!("{}", "-".repeat(104));
    for (name, _) in &workloads {
        let ni = &neon_inproc[name];
        let nt = &neon_pgwire[name];
        let (pg_p99, pg_qps) = pg_stats
            .as_ref()
            .map(|m| {
                let p = &m[name];
                (format!("{:.0} us", p.p99_us), format!("{:.0}", p.qps))
            })
            .unwrap_or_else(|| ("n/a".into(), "n/a".into()));
        let _ = ni.p95_us;
        println!(
            "{:<18} | {:>12.0} us | {:>9.0} us | {:>10} | {:>15.0} | {:>12.0} | {:>10}",
            name, ni.p99_us, nt.p99_us, pg_p99, ni.qps, nt.qps, pg_qps
        );
    }
}
