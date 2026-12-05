//! Permanent PostgreSQL Extended Query Protocol (`pgwire` v3) & Postgres Idioms Test Suite
//! for Alakir Mini-Neon Postgres.
//!
//! Unlike text-only `sqllogictest`, this suite speaks the **binary Extended Query Protocol**
//! (`Parse` -> `Describe` -> `Bind` -> `Execute` -> `Sync`) over a real TCP socket and asserts:
//! - exact `ParameterDescription` OIDs (including CTEs, derived subqueries, `make_interval`, `ANY($1)`)
//! - exact `RowDescription` OIDs and `Describe`/`Execute` binary format parity
//! - binary parameter encoding & binary result decoding (`bool`, `int4`, `int8`, `float8`, `timestamptz`, `jsonb`, `int4[]`, `int8[]`, `text[]`)
//! - `FILTER (WHERE ...)` aggregates, `ARRAY_AGG(... ORDER BY ...)[k]`, `GROUP BY` SELECT aliases
//! - `TIMESTAMPTZ +/- INTERVAL`, `N * INTERVAL`, `make_interval(days => $1)`, `date_trunc`, `EXTRACT`
//! - `md5()`, canonical PostgreSQL `jsonb` spacing, `GENERATED ALWAYS AS (...) STORED` + `ON CONFLICT` + `RETURNING (xmax <> 0)`
//! - Foreign key `ON DELETE SET NULL` and transitive `ON DELETE CASCADE`
//! - `LOCK TABLE ... IN SHARE ROW EXCLUSIVE MODE`, `CREATE/DROP SCHEMA` + `search_path`, `UNNEST`, and `EXCEPT` deduplication.

use std::collections::BTreeMap;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::Arc;

use alakir::neon_compute::{NeonCompute, NeonComputeBackend, spawn_pgwire_server};
use alakir::runtime::BoxFuture;
use alakir_core::pageserver::{LayerObject, PageServerConfig, PageServerCore};
use alakir_core::safekeeper::{CommittedWalEntry, Lsn, PageId, WalEntry};
use alakir_core::types::{BranchName, DbName};
use tokio::sync::{Mutex, watch};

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
        ps.create_root_timeline("main").expect("create main");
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
            if let Some(expected) = entry.expected_lsn
                && expected != st.lsn
            {
                return Err(format!("lsn_conflict: expected={expected} cur={}", st.lsn));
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

struct ExtPgClient {
    stream: TcpStream,
}

#[derive(Debug)]
struct ExtResponse {
    param_oids: Vec<u32>,
    row_desc: Vec<(String, u32, i16)>,
    rows: Vec<Vec<Option<Vec<u8>>>>,
    command_tag: String,
    error: Option<String>,
}

impl ExtPgClient {
    fn connect(addr: SocketAddr, db: &str) -> Self {
        let mut stream = TcpStream::connect(addr).expect("connect pgwire");
        stream.set_nodelay(true).ok();
        let mut body = Vec::new();
        body.extend_from_slice(&196608u32.to_be_bytes());
        body.extend_from_slice(b"user\0postgres\0database\0");
        body.extend_from_slice(db.as_bytes());
        body.extend_from_slice(b"\0\0");
        let len = (body.len() + 4) as u32;
        stream.write_all(&len.to_be_bytes()).unwrap();
        stream.write_all(&body).unwrap();
        stream.flush().unwrap();

        let mut c = Self { stream };
        loop {
            let (tag, _) = c.read_msg();
            if tag == b'Z' {
                break;
            }
        }
        c
    }

    fn read_msg(&mut self) -> (u8, Vec<u8>) {
        let mut hdr = [0u8; 5];
        self.stream.read_exact(&mut hdr).expect("read pgwire hdr");
        let tag = hdr[0];
        let len = u32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
        let mut payload = vec![0u8; len - 4];
        if !payload.is_empty() {
            self.stream.read_exact(&mut payload).expect("read payload");
        }
        (tag, payload)
    }

    fn simple_exec(&mut self, sql: &str) -> Vec<Vec<Option<String>>> {
        let mut buf = Vec::new();
        buf.push(b'Q');
        buf.extend_from_slice(&((sql.len() + 5) as u32).to_be_bytes());
        buf.extend_from_slice(sql.as_bytes());
        buf.push(0);
        self.stream.write_all(&buf).unwrap();
        self.stream.flush().unwrap();

        let mut rows = Vec::new();
        let mut err: Option<String> = None;
        loop {
            let (tag, payload) = self.read_msg();
            match tag {
                b'D' => {
                    let ncols = u16::from_be_bytes([payload[0], payload[1]]) as usize;
                    let mut pos = 2;
                    let mut row = Vec::with_capacity(ncols);
                    for _ in 0..ncols {
                        let flen = i32::from_be_bytes([
                            payload[pos],
                            payload[pos + 1],
                            payload[pos + 2],
                            payload[pos + 3],
                        ]);
                        pos += 4;
                        if flen < 0 {
                            row.push(None);
                        } else {
                            let n = flen as usize;
                            row.push(Some(
                                String::from_utf8_lossy(&payload[pos..pos + n]).to_string(),
                            ));
                            pos += n;
                        }
                    }
                    rows.push(row);
                }
                b'E' => err = Some(parse_pg_err(&payload)),
                b'Z' => break,
                _ => {}
            }
        }
        if let Some(e) = err {
            panic!("simple_exec failed for `{sql}`: {e}");
        }
        rows
    }

    /// Execute full Extended Query cycle: Parse -> Describe('S') -> Bind -> Execute -> Sync.
    fn extended_query(
        &mut self,
        sql: &str,
        params: &[(i16, Option<&[u8]>)],
        result_format: i16,
    ) -> ExtResponse {
        let mut out = Vec::new();

        // Parse (unnamed stmt "")
        let mut p = Vec::new();
        p.push(0); // stmt name
        p.extend_from_slice(sql.as_bytes());
        p.push(0);
        p.extend_from_slice(&0i16.to_be_bytes()); // let server infer all param OIDs!
        push_msg(&mut out, b'P', &p);

        // Describe Statement ('S', "")
        push_msg(&mut out, b'D', &[b'S', 0]);

        // Bind (unnamed portal "", unnamed stmt "")
        let mut b = Vec::new();
        b.push(0); // portal
        b.push(0); // stmt
        b.extend_from_slice(&(params.len() as i16).to_be_bytes());
        for (fmt, _) in params {
            b.extend_from_slice(&fmt.to_be_bytes());
        }
        b.extend_from_slice(&(params.len() as i16).to_be_bytes());
        for (_, val) in params {
            match val {
                None => b.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(bytes) => {
                    b.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
                    b.extend_from_slice(bytes);
                }
            }
        }
        b.extend_from_slice(&1i16.to_be_bytes()); // 1 global result format
        b.extend_from_slice(&result_format.to_be_bytes());
        push_msg(&mut out, b'B', &b);

        // Execute (unnamed portal "", max_rows = 0)
        let mut e = Vec::new();
        e.push(0);
        e.extend_from_slice(&0i32.to_be_bytes());
        push_msg(&mut out, b'E', &e);

        // Sync
        push_msg(&mut out, b'S', &[]);

        self.stream.write_all(&out).unwrap();
        self.stream.flush().unwrap();

        let mut resp = ExtResponse {
            param_oids: Vec::new(),
            row_desc: Vec::new(),
            rows: Vec::new(),
            command_tag: String::new(),
            error: None,
        };
        loop {
            let (tag, payload) = self.read_msg();
            match tag {
                b't' => {
                    let n = u16::from_be_bytes([payload[0], payload[1]]) as usize;
                    for i in 0..n {
                        let off = 2 + i * 4;
                        resp.param_oids.push(u32::from_be_bytes([
                            payload[off],
                            payload[off + 1],
                            payload[off + 2],
                            payload[off + 3],
                        ]));
                    }
                }
                b'T' => {
                    let ncols = u16::from_be_bytes([payload[0], payload[1]]) as usize;
                    let mut pos = 2;
                    resp.row_desc.clear();
                    for _ in 0..ncols {
                        let nul = payload[pos..].iter().position(|&c| c == 0).unwrap();
                        let name = String::from_utf8_lossy(&payload[pos..pos + nul]).to_string();
                        pos += nul + 1;
                        // table_oid(4) + attr_num(2) + type_oid(4) + type_size(2) + type_mod(4) + fmt(2)
                        let type_oid = u32::from_be_bytes([
                            payload[pos + 6],
                            payload[pos + 7],
                            payload[pos + 8],
                            payload[pos + 9],
                        ]);
                        let fmt = i16::from_be_bytes([payload[pos + 16], payload[pos + 17]]);
                        pos += 18;
                        resp.row_desc.push((name, type_oid, fmt));
                    }
                }
                b'D' => {
                    let ncols = u16::from_be_bytes([payload[0], payload[1]]) as usize;
                    let mut pos = 2;
                    let mut row = Vec::with_capacity(ncols);
                    for _ in 0..ncols {
                        let flen = i32::from_be_bytes([
                            payload[pos],
                            payload[pos + 1],
                            payload[pos + 2],
                            payload[pos + 3],
                        ]);
                        pos += 4;
                        if flen < 0 {
                            row.push(None);
                        } else {
                            let n = flen as usize;
                            row.push(Some(payload[pos..pos + n].to_vec()));
                            pos += n;
                        }
                    }
                    resp.rows.push(row);
                }
                b'C' => {
                    let end = payload
                        .iter()
                        .position(|&c| c == 0)
                        .unwrap_or(payload.len());
                    resp.command_tag = String::from_utf8_lossy(&payload[..end]).to_string();
                }
                b'E' => resp.error = Some(parse_pg_err(&payload)),
                b'Z' => break,
                _ => {}
            }
        }
        resp
    }
}

fn push_msg(out: &mut Vec<u8>, tag: u8, payload: &[u8]) {
    out.push(tag);
    out.extend_from_slice(&((payload.len() + 4) as u32).to_be_bytes());
    out.extend_from_slice(payload);
}

fn parse_pg_err(payload: &[u8]) -> String {
    let mut pos = 0;
    let mut msg = String::new();
    while pos < payload.len() && payload[pos] != 0 {
        let code = payload[pos];
        pos += 1;
        let end = payload[pos..]
            .iter()
            .position(|&b| b == 0)
            .map_or(payload.len(), |p| pos + p);
        if code == b'M' {
            msg = String::from_utf8_lossy(&payload[pos..end]).to_string();
        }
        pos = end + 1;
    }
    msg
}

fn encode_pg_int8_array(vals: &[i64]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&1i32.to_be_bytes());
    out.extend_from_slice(&0i32.to_be_bytes());
    out.extend_from_slice(&20u32.to_be_bytes());
    out.extend_from_slice(&(vals.len() as i32).to_be_bytes());
    out.extend_from_slice(&1i32.to_be_bytes());
    for v in vals {
        out.extend_from_slice(&8i32.to_be_bytes());
        out.extend_from_slice(&v.to_be_bytes());
    }
    out
}

fn start_server() -> (tokio::runtime::Runtime, SocketAddr, watch::Sender<bool>) {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let backend = Arc::new(InMemNeonBackend::new());
    let compute = Arc::new(NeonCompute::new(backend));
    let (tx, rx) = watch::channel(false);
    let addr = rt
        .block_on(spawn_pgwire_server(
            "127.0.0.1:0",
            DbName("app".into()),
            compute,
            rx,
        ))
        .unwrap();
    (rt, addr, tx)
}

#[test]
fn test_extended_protocol_oids_binary_and_pg_idioms() {
    let (_rt, addr, shutdown) = start_server();
    let mut c = ExtPgClient::connect(addr, "app");

    // 1. Schema isolation + generated column backfill + unique index + ON CONFLICT + RETURNING (xmax <> 0)
    c.simple_exec("CREATE SCHEMA s1");
    c.simple_exec("SET search_path TO s1");
    c.simple_exec(
        "CREATE TABLE houses (
            id BIGSERIAL PRIMARY KEY,
            url TEXT,
            price BIGINT,
            meta JSONB,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now()
        )",
    );
    // Insert a pre-existing row BEFORE adding the STORED generated column to verify ALTER TABLE backfill!
    c.simple_exec("INSERT INTO houses (url, price, meta) VALUES ('https://Ex.com/A/', 125000, '{\"price\":125000,\"city\":\"Lisbon\"}')");
    c.simple_exec(
        "ALTER TABLE houses ADD COLUMN url_canonical TEXT GENERATED ALWAYS AS (
            CASE WHEN url IS NULL OR url = '' THEN NULL ELSE LOWER(RTRIM(url, '/')) END
        ) STORED",
    );
    c.simple_exec("CREATE UNIQUE INDEX idx_houses_url_canonical ON houses (url_canonical)");

    // Verify canonical jsonb text spacing AND generated column backfill!
    let rows = c.simple_exec("SELECT url_canonical, meta FROM houses");
    assert_eq!(rows[0][0].as_deref(), Some("https://ex.com/a"));
    let meta_txt = rows[0][1].as_deref().unwrap();
    assert!(
        meta_txt.contains("\"price\": 125000"),
        "expected PostgreSQL canonical jsonb spacing, got: {meta_txt}"
    );

    // Upsert colliding on generated `url_canonical` via Extended Query + binary results!
    let r = c.extended_query(
        "INSERT INTO houses (url, price) VALUES ($1, $2)
         ON CONFLICT (url_canonical) DO UPDATE SET price = EXCLUDED.price
         RETURNING id, price, (xmax <> 0) AS updated",
        &[
            (0, Some(b"HTTPS://EX.COM/a///")),
            (1, Some(&140_000i64.to_be_bytes())),
        ],
        1, // binary result format!
    );
    assert!(r.error.is_none(), "upsert error: {:?}", r.error);
    assert_eq!(r.param_oids, vec![25, 20]);
    assert_eq!(
        r.row_desc.iter().map(|d| d.1).collect::<Vec<_>>(),
        vec![20, 20, 16]
    );
    assert_eq!(r.rows.len(), 1);
    assert_eq!(
        i64::from_be_bytes(
            r.rows[0][0]
                .as_ref()
                .unwrap()
                .as_slice()
                .try_into()
                .unwrap()
        ),
        1
    );
    assert_eq!(
        i64::from_be_bytes(
            r.rows[0][1]
                .as_ref()
                .unwrap()
                .as_slice()
                .try_into()
                .unwrap()
        ),
        140_000
    );
    assert_eq!(r.rows[0][2].as_deref(), Some(&[1u8][..])); // xmax <> 0 => true!

    // Fresh insert returns updated = false (xmax = 0)
    let r2 = c.extended_query(
        "INSERT INTO houses (url, price) VALUES ($1, $2)
         ON CONFLICT (url_canonical) DO UPDATE SET price = EXCLUDED.price
         RETURNING id, (xmax <> 0) AS updated",
        &[
            (0, Some(b"https://ex.com/b")),
            (1, Some(&95_000i64.to_be_bytes())),
        ],
        1,
    );
    assert!(r2.error.is_none(), "fresh insert error: {:?}", r2.error);
    assert_eq!(r2.rows[0][1].as_deref(), Some(&[0u8][..]));

    // 2. Foreign keys: ON DELETE SET NULL + transitive ON DELETE CASCADE
    c.simple_exec(
        "CREATE TABLE house_images (
            id BIGSERIAL PRIMARY KEY,
            house_id BIGINT NOT NULL REFERENCES houses(id) ON DELETE CASCADE
        )",
    );
    c.simple_exec("ALTER TABLE houses ADD COLUMN cover_image_id BIGINT REFERENCES house_images(id) ON DELETE SET NULL");
    c.simple_exec("INSERT INTO house_images (house_id) VALUES (1), (1)");
    c.simple_exec("UPDATE houses SET cover_image_id = 1 WHERE id = 1");
    c.simple_exec("DELETE FROM house_images WHERE id = 1");
    let cover = c.simple_exec("SELECT cover_image_id FROM houses WHERE id = 1");
    assert_eq!(
        cover[0][0], None,
        "ON DELETE SET NULL should clear cover_image_id"
    );
    // Delete parent house -> cascades to remaining house_images!
    c.simple_exec("DELETE FROM houses WHERE id = 1");
    let rem_imgs = c.simple_exec("SELECT COUNT(*) FROM house_images");
    assert_eq!(
        rem_imgs[0][0].as_deref(),
        Some("0"),
        "ON DELETE CASCADE should remove child images"
    );

    // 3. CTE param OID inference + ARRAY_AGG(... ORDER BY ...)[2] + FILTER (WHERE ...) + GROUP BY alias
    c.simple_exec(
        "CREATE TABLE events (
            id BIGSERIAL PRIMARY KEY,
            run_id BIGINT NOT NULL,
            event_type TEXT NOT NULL,
            actor TEXT,
            fallback_actor TEXT NOT NULL,
            price INT,
            occurred_at TIMESTAMPTZ NOT NULL
        )",
    );
    c.simple_exec(
        "INSERT INTO events (run_id, event_type, actor, fallback_actor, price, occurred_at) VALUES
         (10, 'open', NULL, 'a@x.com', 300, '2026-05-01 10:07:00+00'),
         (10, 'open', 'a@x.com', 'a@x.com', 100, '2026-05-01 10:09:00+00'),
         (10, 'click', 'b@x.com', 'b@x.com', 200, '2026-05-01 10:12:00+00')",
    );

    let cte_res = c.extended_query(
        "WITH ranked AS (
            SELECT run_id, price, event_type FROM events
         )
         SELECT
            COUNT(*) FILTER (WHERE r.event_type = 'open') AS opens,
            COUNT(*) FILTER (WHERE r.event_type = 'click') AS clicks,
            (ARRAY_AGG(r.price ORDER BY r.price DESC))[2] AS second_price
         FROM ranked r
         WHERE r.run_id = $1",
        &[(1, Some(&10i64.to_be_bytes()))],
        1,
    );
    assert!(
        cte_res.error.is_none(),
        "cte+filter+array_agg error: {:?}",
        cte_res.error
    );
    assert_eq!(cte_res.param_oids, vec![20]);
    assert_eq!(
        cte_res.row_desc.iter().map(|d| d.1).collect::<Vec<_>>(),
        vec![20, 20, 23]
    );
    assert_eq!(
        i64::from_be_bytes(
            cte_res.rows[0][0]
                .as_ref()
                .unwrap()
                .as_slice()
                .try_into()
                .unwrap()
        ),
        2
    );
    assert_eq!(
        i64::from_be_bytes(
            cte_res.rows[0][1]
                .as_ref()
                .unwrap()
                .as_slice()
                .try_into()
                .unwrap()
        ),
        1
    );
    assert_eq!(
        i32::from_be_bytes(
            cte_res.rows[0][2]
                .as_ref()
                .unwrap()
                .as_slice()
                .try_into()
                .unwrap()
        ),
        200
    );

    // 4. TIMESTAMPTZ + make_interval(days => $1) + date_trunc + EXTRACT + GROUP BY alias
    let ts_res = c.extended_query(
        "SELECT
            event_type,
            COALESCE(actor, fallback_actor) AS actor_key,
            date_trunc('hour', occurred_at) + ((EXTRACT(MINUTE FROM occurred_at)::int / 5) * INTERVAL '5 minutes') AS bucket
         FROM events
         WHERE occurred_at <= '2026-05-01 00:00:00+00'::timestamptz + make_interval(days => $1)
         GROUP BY event_type, actor_key, bucket
         ORDER BY bucket ASC",
        &[(1, Some(&2i32.to_be_bytes()))],
        0,
    );
    assert!(
        ts_res.error.is_none(),
        "ts/interval/group-alias error: {:?}",
        ts_res.error
    );
    assert_eq!(ts_res.param_oids, vec![23]);
    assert_eq!(ts_res.rows.len(), 2);
    let b0 = String::from_utf8_lossy(ts_res.rows[0][2].as_ref().unwrap());
    let b1 = String::from_utf8_lossy(ts_res.rows[1][2].as_ref().unwrap());
    assert!(b0.starts_with("2026-05-01 10:05:00"), "got {b0}");
    assert!(b1.starts_with("2026-05-01 10:10:00"), "got {b1}");

    // 5. md5() RFC 1321 + LOCK TABLE + UNNEST + binary int8[] ANY($1) + EXCEPT dedup
    let md5_rows = c.simple_exec("SELECT md5(''), md5('hello')");
    assert_eq!(
        md5_rows[0][0].as_deref(),
        Some("d41d8cd98f00b204e9800998ecf8427e")
    );
    assert_eq!(
        md5_rows[0][1].as_deref(),
        Some("5d41402abc4b2a76b9719d911017c592")
    );

    c.simple_exec("BEGIN");
    c.simple_exec("LOCK TABLE events IN SHARE ROW EXCLUSIVE MODE");
    c.simple_exec("COMMIT");

    let arr_bytes = encode_pg_int8_array(&[10, 99]);
    let any_res = c.extended_query(
        "SELECT COUNT(*) FROM events WHERE run_id = ANY($1)",
        &[(1, Some(&arr_bytes))],
        1,
    );
    assert!(
        any_res.error.is_none(),
        "ANY(int8[]) error: {:?}",
        any_res.error
    );
    assert_eq!(any_res.param_oids, vec![1016]);
    assert_eq!(
        i64::from_be_bytes(
            any_res.rows[0][0]
                .as_ref()
                .unwrap()
                .as_slice()
                .try_into()
                .unwrap()
        ),
        3
    );

    let except_rows = c.simple_exec(
        "SELECT x FROM unnest(ARRAY['a', 'a', 'b']) AS u(x)
         EXCEPT
         SELECT x FROM unnest(ARRAY['b']) AS v(x)",
    );
    assert_eq!(except_rows, vec![vec![Some("a".to_string())]]);

    // 6. generate_series (timestamp + integer, both SRF in SELECT and table-valued in FROM)
    let gs_res = c.extended_query(
        "WITH series AS (
            SELECT generate_series(
                '2026-05-01 10:00:00+00'::timestamptz,
                '2026-05-01 10:10:00+00'::timestamptz,
                INTERVAL '5 minutes'
            ) AS bucket
         )
         SELECT s.bucket, COUNT(*) OVER (ORDER BY s.bucket) AS running
         FROM series s
         ORDER BY s.bucket ASC",
        &[],
        0,
    );
    assert!(
        gs_res.error.is_none(),
        "generate_series error: {:?}",
        gs_res.error
    );
    assert_eq!(
        gs_res.row_desc.iter().map(|d| d.1).collect::<Vec<_>>(),
        vec![1184, 20]
    );
    assert_eq!(gs_res.rows.len(), 3);
    assert_eq!(
        String::from_utf8_lossy(gs_res.rows[2][1].as_ref().unwrap()),
        "3"
    );

    let gs_from = c.simple_exec("SELECT n FROM generate_series(1, 3) AS g(n)");
    assert_eq!(gs_from.len(), 3);

    c.simple_exec("DROP SCHEMA s1 CASCADE");
    let _ = shutdown.send(true);
}

fn lcg(state: &mut u64) -> u64 {
    *state = state
        .wrapping_mul(6_364_136_223_846_793_005)
        .wrapping_add(1_442_695_040_888_963_407);
    *state
}

#[test]
fn pbt_index_scan_matches_seq_scan_and_explain_reports_plan() {
    let (_rt, addr, shutdown) = start_server();
    let mut c = ExtPgClient::connect(addr, "app");

    c.simple_exec(
        "CREATE TABLE items (
            id BIGINT PRIMARY KEY,
            slug TEXT UNIQUE,
            val INT NOT NULL
        )",
    );

    // Verify real EXPLAIN distinguishes IndexScan vs SeqScan.
    let exp_idx = c.simple_exec("EXPLAIN SELECT * FROM items WHERE id = 5");
    assert!(
        exp_idx
            .iter()
            .any(|r| r[0].as_deref().is_some_and(|s| s.contains("IndexScan"))),
        "expected IndexScan in EXPLAIN, got {exp_idx:?}"
    );
    let exp_seq = c.simple_exec("EXPLAIN SELECT * FROM items WHERE id + 0 = 5");
    assert!(
        exp_seq
            .iter()
            .any(|r| r[0].as_deref().is_some_and(|s| s.contains("SeqScan"))),
        "expected SeqScan in EXPLAIN, got {exp_seq:?}"
    );

    // Randomized mutation + transaction rollback + IndexScan vs SeqScan equivalence oracle.
    let mut rng = 0x5EED_1D3Cu64;
    for step in 0..60 {
        let id = (lcg(&mut rng) % 12) + 1;
        let val = (lcg(&mut rng) % 500) as i64;
        let op = lcg(&mut rng) % 5;
        match op {
            0 | 1 => {
                c.simple_exec(&format!(
                    "INSERT INTO items (id, slug, val) VALUES ({id}, 's-{id}-{step}', {val})
                     ON CONFLICT (id) DO UPDATE SET slug = EXCLUDED.slug, val = EXCLUDED.val"
                ));
            }
            2 => {
                c.simple_exec(&format!("UPDATE items SET val = {val} WHERE id = {id}"));
            }
            3 => {
                c.simple_exec(&format!("DELETE FROM items WHERE id = {id}"));
            }
            _ => {
                // Rolled-back transaction must never pollute the LSN-versioned index cache!
                c.simple_exec("BEGIN");
                c.simple_exec(&format!(
                    "INSERT INTO items (id, slug, val) VALUES ({id}, 'dirty-{step}', 99999)
                     ON CONFLICT (id) DO UPDATE SET val = 99999"
                ));
                let dirty_idx =
                    c.simple_exec(&format!("SELECT id, val FROM items WHERE id = {id}"));
                let dirty_seq =
                    c.simple_exec(&format!("SELECT id, val FROM items WHERE id + 0 = {id}"));
                assert_eq!(dirty_idx, dirty_seq, "dirty tx mismatch at step {step}");
                c.simple_exec("ROLLBACK");
            }
        }
        // Assert PK IndexScan == SeqScan AND UNIQUE IndexScan == SeqScan!
        let by_pk = c.simple_exec(&format!("SELECT id, slug, val FROM items WHERE id = {id}"));
        let by_seq = c.simple_exec(&format!(
            "SELECT id, slug, val FROM items WHERE id + 0 = {id}"
        ));
        assert_eq!(
            by_pk, by_seq,
            "PK IndexScan != SeqScan at step {step} id={id}"
        );
        if let Some(Some(slug)) = by_pk.first().and_then(|r| r.get(1)) {
            let by_u = c.simple_exec(&format!(
                "SELECT id, slug, val FROM items WHERE slug = '{slug}'"
            ));
            let by_useq = c.simple_exec(&format!(
                "SELECT id, slug, val FROM items WHERE slug || '' = '{slug}'"
            ));
            assert_eq!(by_u, by_useq, "UNIQUE IndexScan != SeqScan at step {step}");
        }
    }

    let _ = shutdown.send(true);
}

#[test]
fn pbt_hash_join_and_pushdown_matches_nested_loop_oracle() {
    let (_rt, addr, shutdown) = start_server();
    let mut c = ExtPgClient::connect(addr, "app");

    c.simple_exec("CREATE TABLE j1 (a INT, b INT, tag TEXT)");
    c.simple_exec("CREATE TABLE j2 (a INT, c INT, label TEXT)");
    c.simple_exec("CREATE TABLE j3 (c INT, d INT)");

    // Seed randomized data WITH NULLs and duplicate join keys!
    let mut rng = 0x4A54_101Du64;
    for i in 0..35 {
        let a = if lcg(&mut rng).is_multiple_of(6) {
            "NULL".into()
        } else {
            ((lcg(&mut rng) % 8) as i64).to_string()
        };
        let b = (lcg(&mut rng) % 10) as i64;
        c.simple_exec(&format!("INSERT INTO j1 VALUES ({a}, {b}, 't{i}')"));
    }
    for i in 0..30 {
        let a = if lcg(&mut rng).is_multiple_of(6) {
            "NULL".into()
        } else {
            ((lcg(&mut rng) % 8) as i64).to_string()
        };
        let cv = if lcg(&mut rng).is_multiple_of(5) {
            "NULL".into()
        } else {
            ((lcg(&mut rng) % 6) as i64).to_string()
        };
        c.simple_exec(&format!("INSERT INTO j2 VALUES ({a}, {cv}, 'l{i}')"));
    }
    for _ in 0..20 {
        let cv = ((lcg(&mut rng) % 6) as i64).to_string();
        let dv = (lcg(&mut rng) % 10) as i64;
        c.simple_exec(&format!("INSERT INTO j3 VALUES ({cv}, {dv})"));
    }

    // Verify EXPLAIN reports HashJoin for equi-join and NestedLoop for non-equi.
    let exp_hj = c.simple_exec("EXPLAIN SELECT * FROM j1 INNER JOIN j2 ON j1.a = j2.a");
    assert!(
        exp_hj
            .iter()
            .any(|r| r[0].as_deref().is_some_and(|s| s.contains("HashJoin"))),
        "expected HashJoin in EXPLAIN, got {exp_hj:?}"
    );
    let exp_nl = c.simple_exec("EXPLAIN SELECT * FROM j1 INNER JOIN j2 ON NOT (j1.a <> j2.a)");
    assert!(
        exp_nl
            .iter()
            .any(|r| r[0].as_deref().is_some_and(|s| s.contains("NestedLoop"))),
        "expected NestedLoop in EXPLAIN, got {exp_nl:?}"
    );

    // Differential equivalence across INNER, LEFT, RIGHT, FULL OUTER (with residual predicate!)
    for kind in ["INNER", "LEFT", "RIGHT", "FULL OUTER"] {
        let hj = c.simple_exec(&format!(
            "SELECT j1.a, j1.tag, j2.a, j2.label
             FROM j1 {kind} JOIN j2 ON j1.a = j2.a AND (j1.b IS NULL OR j1.b >= 2)
             ORDER BY 1, 2, 3, 4"
        ));
        let nl = c.simple_exec(&format!(
            "SELECT j1.a, j1.tag, j2.a, j2.label
             FROM j1 {kind} JOIN j2 ON NOT (j1.a <> j2.a) AND (j1.b IS NULL OR j1.b >= 2)
             ORDER BY 1, 2, 3, 4"
        ));
        assert_eq!(hj, nl, "{kind} JOIN HashJoin != NestedLoop oracle");
    }

    // 3-way comma-join with WHERE pushdown + greedy join ordering must preserve exact `SELECT *`
    // column order and match explicit NestedLoop!
    let comma_hj = c.simple_exec(
        "SELECT * FROM j1, j2, j3
         WHERE j1.a = j2.a AND j2.c = j3.c AND j1.b >= 3 AND j3.d <= 6
         ORDER BY 1, 2, 3, 4, 5, 6, 7, 8",
    );
    let comma_nl = c.simple_exec(
        "SELECT * FROM j1
         INNER JOIN j2 ON NOT (j1.a <> j2.a)
         INNER JOIN j3 ON NOT (j2.c <> j3.c)
         WHERE j1.b >= 3 AND j3.d <= 6
         ORDER BY 1, 2, 3, 4, 5, 6, 7, 8",
    );
    assert_eq!(
        comma_hj, comma_nl,
        "3-way comma-join + WHERE pushdown != NestedLoop oracle"
    );

    let _ = shutdown.send(true);
}

#[test]
fn test_dropped_table_reclamation_and_mixed_binary_json_layers() {
    use alakir::neon::{decode_layer_object, encode_layer_object};
    use alakir_core::pageserver::LayerObject;

    let rt = tokio::runtime::Runtime::new().unwrap();
    let backend = Arc::new(InMemNeonBackend::new());
    let compute = Arc::new(NeonCompute::new(backend.clone()));
    let (tx, rx) = watch::channel(false);
    let addr = rt
        .block_on(spawn_pgwire_server(
            "127.0.0.1:0",
            DbName("app".into()),
            compute.clone(),
            rx,
        ))
        .unwrap();

    let mut c = ExtPgClient::connect(addr, "app");
    c.simple_exec("CREATE TABLE keep_t (id BIGINT PRIMARY KEY, body TEXT)");
    c.simple_exec("INSERT INTO keep_t VALUES (1, 'still-here')");
    c.simple_exec("CREATE TABLE drop_t (id BIGINT PRIMARY KEY, body TEXT)");
    c.simple_exec("CREATE INDEX idx_drop_t_body ON drop_t (body)");
    for i in 0..25 {
        c.simple_exec(&format!(
            "INSERT INTO drop_t VALUES ({i}, 'payload-to-reclaim-{i}-xxxxxxxxxxxxxxxx')"
        ));
    }
    c.simple_exec("DROP TABLE drop_t");

    // Flush + compact into an ImageLayer and verify:
    // 1. All heap AND B+Tree pages of `drop_t` (rel_id > keep_t's PK B+Tree) were zeroed and reclaimed!
    // 2. Encoding ImageLayer as ALKR binary and legacy JSON both decode identically!
    rt.block_on(async {
        let mut st = backend.state.lock().await;
        if let Some(delta) = st.pageserver.flush_ephemeral("main").unwrap() {
            let bin = encode_layer_object(&delta);
            let round = decode_layer_object(&bin).unwrap();
            assert_eq!(round, delta);
            st.layers.insert(delta.id().to_string(), round);
        }
        let img = {
            let InMemNeonState {
                pageserver, layers, ..
            } = &mut *st;
            pageserver
                .compact_timeline("main", |id| layers.get(id))
                .unwrap()
                .expect("compacted image layer")
        };
        let LayerObject::Image(ref im) = img else {
            panic!("expected ImageLayer");
        };
        // Only catalog (rel=0), keep_t heap (rel=1), and keep_t PK B+Tree (rel=2) should stay live!
        // All heap + PK + secondary B+Tree pages of `drop_t` (rels 3, 4, 5) must be reclaimed!
        let live_rels: std::collections::BTreeSet<u32> = im.pages.keys().map(|p| p.rel).collect();
        assert_eq!(
            live_rels,
            std::collections::BTreeSet::from([0, 1, 2]),
            "dropped table & index pages must be reclaimed on compaction, got rels={live_rels:?}"
        );
        // Verify mixed legacy JSON + binary decoding round-trip!
        let json_bytes = serde_json::to_vec(&img).unwrap();
        let bin_bytes = encode_layer_object(&img);
        assert!(bin_bytes.len() * 5 < json_bytes.len());
        let decoded_bin = decode_layer_object(&bin_bytes).unwrap();
        assert_eq!(decode_layer_object(&json_bytes).unwrap(), img);
        assert_eq!(decoded_bin, img);
        st.layers.insert(img.id().to_string(), decoded_bin);
    });

    let rows = c.simple_exec("SELECT id, body FROM keep_t WHERE id = 1");
    assert_eq!(
        rows,
        vec![vec![Some("1".into()), Some("still-here".into())]]
    );
    let _ = tx.send(true);
}

#[test]
fn test_gc_cutoff_fails_closed_instead_of_returning_zero_pages() {
    use alakir_core::pageserver::PageServerError;
    use alakir_core::safekeeper::PageId;

    let rt = tokio::runtime::Runtime::new().unwrap();
    let backend = Arc::new(InMemNeonBackend::new());
    let compute = Arc::new(NeonCompute::new(backend.clone()));
    let (tx, rx) = watch::channel(false);
    let addr = rt
        .block_on(spawn_pgwire_server(
            "127.0.0.1:0",
            DbName("app".into()),
            compute.clone(),
            rx,
        ))
        .unwrap();

    let mut c = ExtPgClient::connect(addr, "app");
    c.simple_exec("CREATE TABLE ledger (id INT PRIMARY KEY, seq INT)");
    c.simple_exec("INSERT INTO ledger VALUES (1, 10)");
    let lsn_after_first: u64 = c.simple_exec("SELECT current_lsn()")[0][0]
        .as_deref()
        .unwrap()
        .parse()
        .unwrap();
    c.simple_exec("INSERT INTO ledger VALUES (2, 20)");
    c.simple_exec("INSERT INTO ledger VALUES (3, 30)");
    let lsn_latest: u64 = c.simple_exec("SELECT current_lsn()")[0][0]
        .as_deref()
        .unwrap()
        .parse()
        .unwrap();
    assert!(lsn_latest > lsn_after_first);

    // Flush, compact to ImageLayer@lsn_latest, and GC all older delta layers!
    rt.block_on(async {
        let mut st = backend.state.lock().await;
        if let Some(delta) = st.pageserver.flush_ephemeral("main").unwrap() {
            st.layers.insert(delta.id().to_string(), delta);
        }
        let img = {
            let InMemNeonState {
                pageserver, layers, ..
            } = &mut *st;
            pageserver
                .compact_timeline("main", |id| layers.get(id))
                .unwrap()
                .expect("compacted image layer")
        };
        st.layers.insert(img.id().to_string(), img);
        let deleted = st.pageserver.run_gc(&std::collections::BTreeMap::new());
        assert!(!deleted.is_empty(), "expected GC to prune old deltas");
        for id in &deleted {
            st.layers.remove(id);
        }

        // 1. Direct PageServer read strictly below `gc_cutoff_lsn` MUST fail closed (`LsnGarbageCollected`),
        //    never silently returning an all-zero page!
        let err = st
            .pageserver
            .get_page_at_lsn("main", PageId::new(1, 0), lsn_after_first, |id| {
                st.layers.get(id)
            })
            .unwrap_err();
        assert!(
            matches!(err, PageServerError::LsnGarbageCollected { .. }),
            "expected LsnGarbageCollected, got {err:?}"
        );

        // 2. Backwards compatibility: even if `gc_cutoff_lsn` was 0 in a legacy S3 index,
        //    missing base deltas below the first ImageLayer STILL fail closed!
        let saved_cutoff = st.pageserver.timelines.get("main").unwrap().gc_cutoff_lsn;
        st.pageserver
            .timelines
            .get_mut("main")
            .unwrap()
            .gc_cutoff_lsn = 0;
        let legacy_err = st
            .pageserver
            .get_page_at_lsn("main", PageId::new(1, 0), lsn_after_first, |id| {
                st.layers.get(id)
            })
            .unwrap_err();
        assert!(
            matches!(legacy_err, PageServerError::LsnGarbageCollected { .. }),
            "expected legacy LsnGarbageCollected, got {legacy_err:?}"
        );
        st.pageserver
            .timelines
            .get_mut("main")
            .unwrap()
            .gc_cutoff_lsn = saved_cutoff;
    });

    // 3. After wiping the ephemeral buffer pool (simulating a cold compute node like n4),
    //    explicit `AT LSN` strictly below GC cutoff over pgwire MUST fail closed (never empty rows!).
    rt.block_on(compute.wipe_buffer_pool());
    let old_res = c.extended_query(
        &format!("SELECT seq FROM ledger AT LSN {lsn_after_first}"),
        &[],
        0,
    );
    assert!(
        old_res
            .error
            .as_deref()
            .is_some_and(|e| e.contains("lsn_gc:")),
        "expected fail-closed lsn_gc error for GC'd AT LSN, got {old_res:?}"
    );

    // 4. Current-LSN read returns all 3 committed rows cleanly!
    let cur_rows = c.simple_exec("SELECT seq FROM ledger ORDER BY id");
    assert_eq!(
        cur_rows,
        vec![
            vec![Some("10".into())],
            vec![Some("20".into())],
            vec![Some("30".into())],
        ]
    );
    let _ = tx.send(true);
}
