//! Multi-node E2E tests for Managed Postgres Level 2 (Mini-Neon):
//! - 3-node Multi-Raft Safekeeper quorum + S3 LSM PageServer + stateless page-cached SQL compute
//! - Real PostgreSQL v3 Wire Protocol (`pgwire`) TCP client (`StartupMessage`, Simple Query, `<db>/<branch>`)
//! - Time-travel queries (`SELECT ... AT LSN <n>`)
//! - Instant O(1) Copy-on-Write branching & strict branch isolation
//! - S3 ImageLayer compaction & branch-safe reachability GC
//! - Scale-to-zero suspend + transparent wake-on-connect over `pgwire`
//! - Zombie compute fencing (`409 fenced:`) & stateless compute buffer wipe (`RPO = 0`)

mod common;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use alakir::api::{
    ApiClient, BranchView, CreateBranchRequest, GcRequest, GcResponse, SqlQueryRequest,
};
use alakir::cli::{JoinOpts, join_cluster};
use alakir::config::NodeConfig;
use alakir::daemon::spawn_daemon_with_pg;
use alakir::discovery::DiscoveryConfig;
use alakir::ingress::IngressConfig;
use alakir::neon_compute::QueryResult;
use alakir::pg::MockPgRuntime;
use alakir::runtime::mock::MockRuntime;
use alakir::wg::mock::MockWgRuntime;
use alakir_core::safekeeper::{PageId, WalEntry, WalRecord};
use alakir_core::types::{BranchName, DbName, NodeRole, PgArchiveConfig, PgComputeState, PgSpec};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use common::{TempDir, engine_cfg, free_local_addr, wait_until};

/// Minimal real PostgreSQL v3 wire-protocol client to verify `pgwire` TCP interoperability.
async fn pgwire_query(addr: &str, database: &str, sql: &str) -> Result<Vec<Vec<String>>, String> {
    let mut stream = TcpStream::connect(addr)
        .await
        .map_err(|e| format!("connect {addr}: {e}"))?;

    // Send SSLRequest first (verifies 'N' decline handling just like real `psql`!).
    let mut ssl_req = Vec::with_capacity(8);
    ssl_req.extend_from_slice(&8u32.to_be_bytes());
    ssl_req.extend_from_slice(&80877103u32.to_be_bytes());
    stream
        .write_all(&ssl_req)
        .await
        .map_err(|e| e.to_string())?;
    let mut ssl_resp = [0u8; 1];
    stream
        .read_exact(&mut ssl_resp)
        .await
        .map_err(|e| e.to_string())?;
    assert_eq!(ssl_resp[0], b'N', "expected SSL decline 'N'");

    // Send StartupMessage (protocol 3.0 = 196608) with user=postgres & database=<db or db/branch>.
    let mut body = Vec::new();
    body.extend_from_slice(&196608u32.to_be_bytes());
    for (k, v) in [("user", "postgres"), ("database", database)] {
        body.extend_from_slice(k.as_bytes());
        body.push(0);
        body.extend_from_slice(v.as_bytes());
        body.push(0);
    }
    body.push(0);
    let mut startup = Vec::with_capacity(4 + body.len());
    startup.extend_from_slice(&((4 + body.len()) as u32).to_be_bytes());
    startup.extend_from_slice(&body);
    stream
        .write_all(&startup)
        .await
        .map_err(|e| e.to_string())?;

    // Wait for ReadyForQuery ('Z').
    loop {
        let mut hdr = [0u8; 5];
        stream
            .read_exact(&mut hdr)
            .await
            .map_err(|e| e.to_string())?;
        let tag = hdr[0];
        let len = u32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
        let mut payload = vec![0u8; len - 4];
        stream
            .read_exact(&mut payload)
            .await
            .map_err(|e| e.to_string())?;
        if tag == b'E' {
            return Err(format!(
                "startup error: {}",
                String::from_utf8_lossy(&payload)
            ));
        }
        if tag == b'Z' {
            break;
        }
    }

    // Send Simple Query ('Q').
    let mut q = Vec::with_capacity(5 + sql.len() + 1);
    q.push(b'Q');
    q.extend_from_slice(&((4 + sql.len() + 1) as u32).to_be_bytes());
    q.extend_from_slice(sql.as_bytes());
    q.push(0);
    stream.write_all(&q).await.map_err(|e| e.to_string())?;

    let mut rows = Vec::new();
    loop {
        let mut hdr = [0u8; 5];
        stream
            .read_exact(&mut hdr)
            .await
            .map_err(|e| e.to_string())?;
        let tag = hdr[0];
        let len = u32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
        let mut payload = vec![0u8; len - 4];
        stream
            .read_exact(&mut payload)
            .await
            .map_err(|e| e.to_string())?;
        match tag {
            b'D' => {
                let ncols = u16::from_be_bytes([payload[0], payload[1]]) as usize;
                let mut cur = &payload[2..];
                let mut row = Vec::with_capacity(ncols);
                for _ in 0..ncols {
                    let flen = i32::from_be_bytes([cur[0], cur[1], cur[2], cur[3]]);
                    cur = &cur[4..];
                    if flen < 0 {
                        row.push("NULL".into());
                    } else {
                        let n = flen as usize;
                        row.push(String::from_utf8_lossy(&cur[..n]).to_string());
                        cur = &cur[n..];
                    }
                }
                rows.push(row);
            }
            b'E' => {
                return Err(format!(
                    "query error: {}",
                    String::from_utf8_lossy(&payload)
                ));
            }
            b'Z' => break,
            _ => {}
        }
    }

    // Send Terminate ('X').
    let _ = stream.write_all(&[b'X', 0, 0, 0, 4]).await;
    Ok(rows)
}

#[tokio::test]
async fn test_3node_mini_neon_safekeeper_pageserver_branching_gc_wake_and_pgwire_e2e() {
    let d1 = TempDir::new("alakir-neon-n1");
    let d2 = TempDir::new("alakir-neon-n2");
    let d3 = TempDir::new("alakir-neon-n3");
    let s3_dir = TempDir::new("alakir-neon-s3");

    let cfg1 = NodeConfig::init_cluster(
        &d1.0,
        "127.0.0.1:0".into(),
        free_local_addr(),
        None,
        BTreeMap::new(),
    )
    .unwrap();
    let api_token = cfg1.api_token.clone().unwrap();
    let join_token = cfg1.join_token.clone().unwrap();

    let h1 = spawn_daemon_with_pg(
        &d1.0,
        Arc::new(MockRuntime::new()),
        Arc::new(MockWgRuntime::new()),
        Arc::new(MockPgRuntime::new()),
        engine_cfg(),
        IngressConfig::default(),
        DiscoveryConfig::default(),
    )
    .await
    .unwrap();
    let addr1 = h1.api_addr.to_string();

    wait_until(&addr1, &api_token, Duration::from_secs(5), |st| {
        st.is_leader && st.state.nodes.len() == 1
    })
    .await;

    let mut handles = vec![h1];
    let mut addrs = vec![addr1.clone()];
    for (idx, dir) in [&d2.0, &d3.0].into_iter().enumerate() {
        let expected_nodes = idx + 2;
        let peer_addr = free_local_addr();
        loop {
            match join_cluster(JoinOpts {
                leader_api: addr1.clone(),
                token: join_token.clone(),
                role: NodeRole::Voter,
                data_dir: dir.clone(),
                api_addr: "127.0.0.1:0".into(),
                peer_addr: peer_addr.clone(),
                labels: BTreeMap::new(),
                binary_cache: None,
            })
            .await
            {
                Ok(_) => break,
                Err(e) if e.to_string().contains("503") => {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Err(e) => panic!("join_cluster failed: {e}"),
            }
        }
        let h = spawn_daemon_with_pg(
            dir,
            Arc::new(MockRuntime::new()),
            Arc::new(MockWgRuntime::new()),
            Arc::new(MockPgRuntime::new()),
            engine_cfg(),
            IngressConfig::default(),
            DiscoveryConfig::default(),
        )
        .await
        .unwrap();
        addrs.push(h.api_addr.to_string());
        handles.push(h);
        wait_until(&addr1, &api_token, Duration::from_secs(5), |st| {
            st.state.nodes.len() == expected_nodes
        })
        .await;
    }

    // Wait for all 3 nodes to publish their `_api_addr` label so Safekeeper/PageServer forwarding works.
    wait_until(&addr1, &api_token, Duration::from_secs(5), |st| {
        st.state
            .nodes
            .values()
            .filter(|n| n.labels.contains_key("_api_addr"))
            .count()
            == 3
    })
    .await;

    // Pick a free local TCP port for `pgwire`!
    let pgwire_addr = free_local_addr();
    let pgwire_port: u16 = pgwire_addr.rsplit_once(':').unwrap().1.parse().unwrap();

    // 1. Provision a 3-node Level 2 Separated (Mini-Neon) database backed by shared S3/file store!
    let mut spec = PgSpec::new_separated("neon", 3);
    spec.pg_port = pgwire_port;
    spec.lease_ttl_ms = 4_000;
    spec.fence_margin_ms = 800;
    spec.archive = Some(PgArchiveConfig {
        target: format!("file://{}", s3_dir.0.display()),
        endpoint: None,
        region: None,
        credentials_secret: None,
    });
    let client1 = ApiClient::new(&addrs[0]).with_token(Some(api_token.clone()));
    let client2 = ApiClient::new(&addrs[1]).with_token(Some(api_token.clone()));
    let _: serde_json::Value = client1.post("/v1/databases", &spec).await.unwrap();

    // Wait for 3 members assigned + active primary compute lease on branch `main`.
    wait_until(&addr1, &api_token, Duration::from_secs(6), |st| {
        st.state
            .databases
            .get(&DbName("neon".into()))
            .is_some_and(|db| {
                db.members.len() == 3 && db.branches.contains_key(&BranchName::main())
            })
            && st.state.leases.contains_key("pg/neon/main/primary")
    })
    .await;

    // Wait for Multi-Raft Safekeeper leader election on `neon/main`.
    let mut sk_ready = false;
    for _ in 0..80 {
        let brs: Vec<BranchView> = client1.get("/v1/databases/neon/branches").await.unwrap();
        if brs.iter().any(|b| {
            b.meta.name.0 == "main"
                && b.storage
                    .as_ref()
                    .is_some_and(|s| s.safekeeper_leader.is_some())
        }) {
            sk_ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        sk_ready,
        "Safekeeper Multi-Raft must elect a leader on neon/main"
    );

    // 2. Execute SQL writes through Node 1 AND Node 2 (location-transparent Safekeeper forwarding!).
    let res: QueryResult = client1
        .post(
            "/v1/databases/neon/branches/main/sql",
            &SqlQueryRequest {
                sql: "CREATE TABLE items (id SERIAL PRIMARY KEY, k TEXT, ver INT, val TEXT)".into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(res.command_tag, "CREATE TABLE");

    let ins1: QueryResult = client1
        .post(
            "/v1/databases/neon/branches/main/sql",
            &SqlQueryRequest {
                sql: "INSERT INTO items (k, ver, val) VALUES ('alpha', 1, 'v1') RETURNING id"
                    .into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(ins1.rows, vec![vec![Some("1".into())]]);
    let lsn_after_v1 = ins1.lsn;

    // Update via Node 2 (SQL CAS!) so alpha becomes v2 on main.
    let upd: QueryResult = client2
        .post(
            "/v1/databases/neon/branches/main/sql",
            &SqlQueryRequest {
                sql: "UPDATE items SET ver = 2, val = 'v2' WHERE k = 'alpha' AND ver = 1 RETURNING ver"
                    .into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(upd.rows, vec![vec![Some("2".into())]]);

    // Insert a second row via real PostgreSQL v3 wire protocol (`pgwire`)!
    let pg_res = pgwire_query(
        &pgwire_addr,
        "neon",
        "INSERT INTO items (k, ver, val) VALUES ('beta', 1, 'from-pgwire') RETURNING k, val",
    )
    .await
    .unwrap();
    assert_eq!(
        pg_res,
        vec![vec!["beta".to_string(), "from-pgwire".to_string()]]
    );

    // 3. Time-Travel Query (`SELECT ... AT LSN <lsn_after_v1>`) directly via `GetPage@LSN`!
    let hist = pgwire_query(
        &pgwire_addr,
        "neon",
        &format!("SELECT k, ver, val FROM items AT LSN {lsn_after_v1} ORDER BY k"),
    )
    .await
    .unwrap();
    assert_eq!(
        hist,
        vec![vec!["alpha".to_string(), "1".to_string(), "v1".to_string()]],
        "AT LSN time-travel must reconstruct exact historical page state"
    );

    // 4. Instant O(1) Copy-on-Write Branch at historical LSN (`pr-42` forked at `lsn_after_v1`)!
    client1
        .post_json(
            "/v1/databases/neon/branches",
            &CreateBranchRequest {
                name: "pr-42".into(),
                parent: "main".into(),
                fork_lsn: Some(lsn_after_v1),
            },
        )
        .await
        .unwrap();

    // Wait for `pr-42` branch lease & Safekeeper leader!
    for _ in 0..80 {
        let brs: Vec<BranchView> = client1.get("/v1/databases/neon/branches").await.unwrap();
        if brs.iter().any(|b| {
            b.meta.name.0 == "pr-42"
                && b.storage
                    .as_ref()
                    .is_some_and(|s| s.safekeeper_leader.is_some())
        }) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Query `neon/pr-42` via real `pgwire`! Must see alpha=v1 and NO beta!
    let br_initial = pgwire_query(
        &pgwire_addr,
        "neon/pr-42",
        "SELECT k, val FROM items ORDER BY k",
    )
    .await
    .unwrap();
    assert_eq!(
        br_initial,
        vec![vec!["alpha".to_string(), "v1".to_string()]],
        "CoW branch forked at lsn_after_v1 must see exact parent state at fork_lsn"
    );

    // Write isolated data to `pr-42` via `pgwire` and verify ZERO cross-contamination with `main`!
    let _ = pgwire_query(
        &pgwire_addr,
        "neon/pr-42",
        "UPDATE items SET val = 'branch-only' WHERE k = 'alpha'",
    )
    .await
    .unwrap();
    let main_rows = pgwire_query(&pgwire_addr, "neon", "SELECT k, val FROM items ORDER BY k")
        .await
        .unwrap();
    assert_eq!(
        main_rows,
        vec![
            vec!["alpha".to_string(), "v2".to_string()],
            vec!["beta".to_string(), "from-pgwire".to_string()],
        ],
        "branch writes must NEVER mutate parent branch"
    );
    let pr_rows = pgwire_query(
        &pgwire_addr,
        "neon/pr-42",
        "SELECT k, val FROM items ORDER BY k",
    )
    .await
    .unwrap();
    assert_eq!(
        pr_rows,
        vec![vec!["alpha".to_string(), "branch-only".to_string()]],
        "parent writes after fork_lsn must NEVER leak into child branch"
    );

    // 5. Force S3 ImageLayer compaction + branch-safe reachability GC on main's Safekeeper leader!
    let brs_pre_gc: Vec<BranchView> = client1.get("/v1/databases/neon/branches").await.unwrap();
    let main_sk_leader_id = brs_pre_gc
        .iter()
        .find(|b| b.meta.name.0 == "main")
        .unwrap()
        .storage
        .as_ref()
        .unwrap()
        .safekeeper_leader
        .unwrap();
    let main_sk_client = ApiClient::new(&addrs[(main_sk_leader_id.0 as usize) - 1])
        .with_token(Some(api_token.clone()));
    let _: serde_json::Value = main_sk_client
        .post(
            "/v1/databases/neon/branches/main/compact",
            &serde_json::json!({}),
        )
        .await
        .unwrap();
    let gc_res: GcResponse = main_sk_client
        .post("/v1/databases/neon/gc", &GcRequest::default())
        .await
        .unwrap();
    let _ = gc_res.deleted_layers;

    // Both `main` AND `pr-42` must remain 100% readable after compaction & GC!
    let pr_after_gc = pgwire_query(
        &pgwire_addr,
        "neon/pr-42",
        "SELECT k, val FROM items ORDER BY k",
    )
    .await
    .unwrap();
    assert_eq!(
        pr_after_gc,
        vec![vec!["alpha".to_string(), "branch-only".to_string()]]
    );

    // 6. Scale-to-Zero Suspend + Transparent Wake-on-Connect over `pgwire` TCP!
    client1
        .post_empty("/v1/databases/neon/branches/main/suspend")
        .await
        .unwrap();
    wait_until(&addr1, &api_token, Duration::from_secs(6), |st| {
        st.state
            .databases
            .get(&DbName("neon".into()))
            .and_then(|db| db.branches.get(&BranchName::main()))
            .is_some_and(|b| b.compute_state == PgComputeState::Suspended)
            && !st.state.leases.contains_key("pg/neon/main/primary")
    })
    .await;

    // Connect straight over `pgwire` while SUSPENDED -> must wake transparently and return all rows!
    let woke_rows = pgwire_query(&pgwire_addr, "neon", "SELECT k, val FROM items ORDER BY k")
        .await
        .unwrap();
    assert_eq!(
        woke_rows,
        vec![
            vec!["alpha".to_string(), "v2".to_string()],
            vec!["beta".to_string(), "from-pgwire".to_string()],
        ],
        "wake-on-connect must hydrate stateless compute from S3/Safekeeper with RPO=0"
    );

    // 7. Stateless Compute Buffer Wipe + Zombie Compute Fencing (`409 fenced:`)!
    let _: serde_json::Value = client1
        .post("/v1/databases/neon/wipe-compute", &serde_json::json!({}))
        .await
        .unwrap();
    let after_wipe = pgwire_query(&pgwire_addr, "neon", "SELECT k, val FROM items ORDER BY k")
        .await
        .unwrap();
    assert_eq!(after_wipe, woke_rows);

    // Find current Safekeeper leader and attempt a stale zombie append with `fence_token = 1`
    // (after wake-on-connect allocated a fresh higher `fence_token >= 2`)!
    // First execute one write with the new active fence_token so Safekeeper advances `max_fence_token >= 2`.
    let _ = pgwire_query(
        &pgwire_addr,
        "neon",
        "INSERT INTO items (k, ver, val) VALUES ('gamma', 1, 'post-wake')",
    )
    .await
    .unwrap();
    let brs: Vec<BranchView> = client1.get("/v1/databases/neon/branches").await.unwrap();
    let leader_id = brs
        .iter()
        .find(|b| b.meta.name.0 == "main")
        .unwrap()
        .storage
        .as_ref()
        .unwrap()
        .safekeeper_leader
        .unwrap();
    let leader_idx = (leader_id.0 as usize) - 1;
    let leader_client = ApiClient::new(&addrs[leader_idx]).with_token(Some(api_token.clone()));
    let main_st: alakir::neon::NeonBranchStatus = leader_client
        .get("/v1/databases/neon/branches/main/lsn")
        .await
        .unwrap();
    assert!(
        main_st.max_fence_token >= 2,
        "wake-on-connect must advance fence_token (got {})",
        main_st.max_fence_token
    );
    let zombie_err = leader_client
        .post::<WalEntry, serde_json::Value>(
            "/v1/databases/neon/branches/main/wal",
            &WalEntry {
                fence_token: 1,
                tx_id: 999_999,
                expected_lsn: None,
                records: vec![WalRecord::PageDelta {
                    page_id: PageId::new(1, 0),
                    offset: 0,
                    patch: vec![0xDE, 0xAD],
                }],
            },
        )
        .await
        .expect_err("stale fence_token=1 zombie compute write MUST be rejected!");
    assert!(
        zombie_err.to_string().contains("409") && zombie_err.to_string().contains("fenced:"),
        "expected 409 fenced rejection, got: {zombie_err}"
    );

    for h in handles {
        let _ = h.shutdown().await;
    }
}
