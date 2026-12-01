//! PostgreSQL v3 Wire Protocol (`pgwire`) TCP server and Extended Query binary codecs
//! for Alakir Managed Postgres Level 2 (Mini-Neon).

use std::collections::BTreeMap;
use std::io;
use std::sync::Arc;

use alakir_core::types::{BranchName, DbName};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

use crate::neon_compute::{NeonCompute, NeonSession, QueryResult, split_statements};
use crate::neon_sql::{format_pg_micros_timestamptz, parse_pg_timestamptz_to_pg_micros};

/// Bind and serve a real PostgreSQL v3 Wire Protocol (`pgwire`) listener backed by `NeonCompute`.
///
/// Clients can connect with standard `psql`, `psycopg2`, or `tokio-postgres` using:
/// - `-d <db>` → connects to branch `"main"`
/// - `-d <db>/<branch>` or `-d <db>__<branch>` → connects directly to CoW branch `<branch>`!
pub async fn spawn_pgwire_server(
    bind_addr: &str,
    default_db: DbName,
    compute: Arc<NeonCompute>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> io::Result<std::net::SocketAddr> {
    let listener = TcpListener::bind(bind_addr).await?;
    let local_addr = listener.local_addr()?;
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => break,
                accepted = listener.accept() => {
                    let Ok((stream, _)) = accepted else { continue };
                    let comp = compute.clone();
                    let def_db = default_db.clone();
                    tokio::spawn(async move {
                        let _ = handle_pgwire_conn(stream, def_db, comp).await;
                    });
                }
            }
        }
    });
    Ok(local_addr)
}

async fn handle_pgwire_conn(
    mut stream: TcpStream,
    default_db: DbName,
    compute: Arc<NeonCompute>,
) -> io::Result<()> {
    let _ = stream.set_nodelay(true);
    // 1. Handshake: handle optional SSLRequest (80877103) followed by StartupMessage (196608).
    let params = loop {
        let mut hdr = [0u8; 8];
        if stream.read_exact(&mut hdr).await.is_err() {
            return Ok(());
        }
        let len = u32::from_be_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]) as usize;
        let code = u32::from_be_bytes([hdr[4], hdr[5], hdr[6], hdr[7]]);
        if code == 80877103 {
            // SSLRequest -> decline SSL cleanly so psql/psycopg2 fall back to plain TCP.
            stream.write_all(b"N").await?;
            continue;
        }
        if !(8..=65536).contains(&len) {
            return Ok(());
        }
        let mut body = vec![0u8; len - 8];
        stream.read_exact(&mut body).await?;
        let mut map = BTreeMap::new();
        let mut parts = body.split(|&b| b == 0);
        while let Some(k) = parts.next() {
            if k.is_empty() {
                break;
            }
            if let Some(v) = parts.next() {
                map.insert(
                    String::from_utf8_lossy(k).to_string(),
                    String::from_utf8_lossy(v).to_string(),
                );
            }
        }
        break map;
    };

    // Route database / CoW branch from startup `database` parameter (`<db>` or `<db>/<branch>`).
    let (db_name, branch_name) = match params.get("database").map(String::as_str) {
        Some(raw) if !raw.is_empty() && raw != "postgres" => {
            if let Some((d, b)) = raw.split_once('/').or_else(|| raw.split_once("__")) {
                (DbName(d.to_string()), BranchName(b.to_string()))
            } else {
                (DbName(raw.to_string()), BranchName::main())
            }
        }
        _ => (default_db, BranchName::main()),
    };

    // Wake-on-connect right during startup if branch is suspended!
    if let Err(e) = compute.backend.ensure_awake(&db_name, &branch_name).await {
        write_error_response(&mut stream, "08006", &format!("wake failed: {e}")).await?;
        return Ok(());
    }

    // Send AuthenticationOk + standard ParameterStatus + BackendKeyData + ReadyForQuery in ONE TCP write.
    let mut startup_buf = Vec::with_capacity(256);
    push_pg_msg(&mut startup_buf, b'R', &0u32.to_be_bytes());
    for (k, v) in [
        ("server_version", "15.0"),
        ("server_encoding", "UTF8"),
        ("client_encoding", "UTF8"),
        ("DateStyle", "ISO, MDY"),
        ("integer_datetimes", "on"),
        ("standard_conforming_strings", "on"),
    ] {
        let mut p = Vec::new();
        p.extend_from_slice(k.as_bytes());
        p.push(0);
        p.extend_from_slice(v.as_bytes());
        p.push(0);
        push_pg_msg(&mut startup_buf, b'S', &p);
    }
    let mut bkd = Vec::with_capacity(8);
    bkd.extend_from_slice(&1u32.to_be_bytes());
    bkd.extend_from_slice(&1u32.to_be_bytes());
    push_pg_msg(&mut startup_buf, b'K', &bkd);
    push_pg_msg(&mut startup_buf, b'Z', b"I");
    stream.write_all(&startup_buf).await?;
    stream.flush().await?;

    // 2. Main query loop with per-connection ACID `NeonSession`!
    // Dropping this connection automatically drops any uncommitted `session.tx` (clean rollback).
    #[derive(Clone)]
    struct PreparedStmt {
        sql: String,
        param_oids: Vec<u32>,
        col_oids: Vec<u32>,
    }
    #[derive(Clone)]
    struct PortalState {
        sql: String,
        result_formats: Vec<i16>,
        col_oids: Vec<u32>,
    }
    let mut session = NeonSession::new();
    let mut prepared: BTreeMap<String, PreparedStmt> = BTreeMap::new();
    let mut portals: BTreeMap<String, PortalState> = BTreeMap::new();
    let mut out_buf: Vec<u8> = Vec::with_capacity(1024);

    loop {
        let mut msg_hdr = [0u8; 5];
        if stream.read_exact(&mut msg_hdr).await.is_err() {
            break;
        }
        let tag = msg_hdr[0];
        let len = u32::from_be_bytes([msg_hdr[1], msg_hdr[2], msg_hdr[3], msg_hdr[4]]) as usize;
        if !(4..=4 * 1024 * 1024).contains(&len) {
            break;
        }
        let mut payload = vec![0u8; len - 4];
        stream.read_exact(&mut payload).await?;

        match tag {
            b'X' => break, // Terminate
            b'Q' => {
                out_buf.clear();
                let query = cstr_prefix(&payload);
                let stmts = split_statements(&query);
                if stmts.is_empty() {
                    push_pg_msg(&mut out_buf, b'I', &[]); // EmptyQueryResponse
                } else {
                    for stmt in stmts {
                        match compute
                            .execute_sql_in_session(&db_name, &branch_name, &stmt, &mut session)
                            .await
                        {
                            Ok(res) => push_query_result(&mut out_buf, &res, true, &[], &[]),
                            Err(e) => {
                                push_error_response(&mut out_buf, e.code, &e.message);
                                break;
                            }
                        }
                    }
                }
                push_pg_msg(&mut out_buf, b'Z', &[session.tx_status_byte()]);
                stream.write_all(&out_buf).await?;
                stream.flush().await?;
                out_buf.clear();
            }
            b'P' => {
                // Parse: stmt_name\0 query\0 int16 num_params (uint32 oid)...
                let (stmt_name, rest) = split_cstr(&payload);
                let (query, mut cur) = split_cstr(rest);
                let mut param_oids = Vec::new();
                if cur.len() >= 2 {
                    let n = u16::from_be_bytes([cur[0], cur[1]]) as usize;
                    cur = &cur[2..];
                    for _ in 0..n {
                        if cur.len() < 4 {
                            break;
                        }
                        param_oids.push(u32::from_be_bytes([cur[0], cur[1], cur[2], cur[3]]));
                        cur = &cur[4..];
                    }
                }
                prepared.insert(
                    stmt_name,
                    PreparedStmt {
                        sql: query,
                        param_oids,
                        col_oids: Vec::new(),
                    },
                );
                push_pg_msg(&mut out_buf, b'1', &[]); // ParseComplete
            }
            b'B' => {
                // Bind: portal\0 stmt\0 int16 nfmt (int16)... int16 nparams (int32 len + bytes)... int16 nrfmt (int16)...
                let (portal, rest) = split_cstr(&payload);
                let (stmt_name, mut cur) = split_cstr(rest);
                let prep = prepared.get(&stmt_name).cloned().unwrap_or(PreparedStmt {
                    sql: String::new(),
                    param_oids: Vec::new(),
                    col_oids: Vec::new(),
                });
                let mut param_fmts: Vec<i16> = Vec::new();
                let mut bound_params: Vec<Option<String>> = Vec::new();
                let mut result_formats: Vec<i16> = Vec::new();
                if cur.len() >= 2 {
                    let nfmt = u16::from_be_bytes([cur[0], cur[1]]) as usize;
                    cur = &cur[2..];
                    for _ in 0..nfmt {
                        if cur.len() < 2 {
                            break;
                        }
                        param_fmts.push(i16::from_be_bytes([cur[0], cur[1]]));
                        cur = &cur[2..];
                    }
                    if cur.len() >= 2 {
                        let nparams = u16::from_be_bytes([cur[0], cur[1]]) as usize;
                        cur = &cur[2..];
                        for i in 0..nparams {
                            if cur.len() < 4 {
                                break;
                            }
                            let plen = i32::from_be_bytes([cur[0], cur[1], cur[2], cur[3]]);
                            cur = &cur[4..];
                            if plen < 0 {
                                bound_params.push(None);
                            } else {
                                let n = (plen as usize).min(cur.len());
                                let raw = &cur[..n];
                                cur = &cur[n..];
                                let fmt = if param_fmts.len() == 1 {
                                    param_fmts[0]
                                } else {
                                    param_fmts.get(i).copied().unwrap_or(0)
                                };
                                let oid = prep.param_oids.get(i).copied().unwrap_or(0);
                                let decoded = if fmt == 1 {
                                    decode_pg_binary_param(raw, oid)
                                } else {
                                    String::from_utf8_lossy(raw).to_string()
                                };
                                bound_params.push(Some(decoded));
                            }
                        }
                    }
                    if cur.len() >= 2 {
                        let nrfmt = u16::from_be_bytes([cur[0], cur[1]]) as usize;
                        cur = &cur[2..];
                        for _ in 0..nrfmt {
                            if cur.len() < 2 {
                                break;
                            }
                            result_formats.push(i16::from_be_bytes([cur[0], cur[1]]));
                            cur = &cur[2..];
                        }
                    }
                }
                let substituted = substitute_pg_params(&prep.sql, &bound_params);
                portals.insert(
                    portal,
                    PortalState {
                        sql: substituted,
                        result_formats,
                        col_oids: prep.col_oids,
                    },
                );
                push_pg_msg(&mut out_buf, b'2', &[]); // BindComplete
            }
            b'D' => {
                // Describe: ('S' | 'P') + name\0
                let kind = payload.first().copied().unwrap_or(b'S');
                let name = if payload.len() > 1 {
                    cstr_prefix(&payload[1..])
                } else {
                    String::new()
                };
                if kind == b'S' {
                    let prep = prepared.get(&name).cloned().unwrap_or(PreparedStmt {
                        sql: String::new(),
                        param_oids: Vec::new(),
                        col_oids: Vec::new(),
                    });
                    let max_ph = max_pg_placeholder(&prep.sql);
                    let nparams = prep.param_oids.len().max(max_ph);
                    let inferred = compute
                        .infer_param_oids(&db_name, &branch_name, &prep.sql, nparams, &session)
                        .await;
                    let mut final_oids = Vec::with_capacity(nparams);
                    let mut pd = Vec::with_capacity(2 + nparams * 4);
                    pd.extend_from_slice(&(nparams as u16).to_be_bytes());
                    for i in 0..nparams {
                        let oid = prep
                            .param_oids
                            .get(i)
                            .copied()
                            .filter(|&o| o != 0)
                            .unwrap_or_else(|| inferred.get(i).copied().unwrap_or(25));
                        final_oids.push(oid);
                        pd.extend_from_slice(&oid.to_be_bytes());
                    }
                    // Store inferred param OIDs back on the prepared statement so `Bind` decodes
                    // binary-encoded parameters with the exact OIDs we advertised!
                    if let Some(entry) = prepared.get_mut(&name) {
                        entry.param_oids = final_oids;
                    }
                    push_pg_msg(&mut out_buf, b't', &pd);
                    if let Some((cols, oids)) = compute
                        .describe_sql(&db_name, &branch_name, &prep.sql, &session)
                        .await
                    {
                        if let Some(entry) = prepared.get_mut(&name) {
                            entry.col_oids = oids.clone();
                        }
                        push_row_description(&mut out_buf, &cols, &oids, &[]);
                    } else {
                        push_pg_msg(&mut out_buf, b'n', &[]);
                    }
                } else {
                    let portal = portals.get(&name).cloned().unwrap_or(PortalState {
                        sql: String::new(),
                        result_formats: Vec::new(),
                        col_oids: Vec::new(),
                    });
                    if let Some((cols, oids)) = compute
                        .describe_sql(&db_name, &branch_name, &portal.sql, &session)
                        .await
                    {
                        if let Some(entry) = portals.get_mut(&name) {
                            entry.col_oids = oids.clone();
                        }
                        push_row_description(&mut out_buf, &cols, &oids, &portal.result_formats);
                    } else {
                        push_pg_msg(&mut out_buf, b'n', &[]);
                    }
                }
            }
            b'E' => {
                let (portal_name, _) = split_cstr(&payload);
                let portal = portals.get(&portal_name).cloned().unwrap_or(PortalState {
                    sql: String::new(),
                    result_formats: Vec::new(),
                    col_oids: Vec::new(),
                });
                let stmts = split_statements(&portal.sql);
                if stmts.is_empty() {
                    push_pg_msg(&mut out_buf, b'I', &[]);
                } else {
                    for stmt in stmts {
                        match compute
                            .execute_sql_in_session(&db_name, &branch_name, &stmt, &mut session)
                            .await
                        {
                            // Extended Query Execute NEVER emits RowDescription ('T') — Describe already did!
                            Ok(res) => push_query_result(
                                &mut out_buf,
                                &res,
                                false,
                                &portal.result_formats,
                                &portal.col_oids,
                            ),
                            Err(e) => {
                                push_error_response(&mut out_buf, e.code, &e.message);
                                break;
                            }
                        }
                    }
                }
            }
            b'S' => {
                // Sync
                push_pg_msg(&mut out_buf, b'Z', &[session.tx_status_byte()]);
                stream.write_all(&out_buf).await?;
                stream.flush().await?;
                out_buf.clear();
            }
            b'H' => {
                // Flush
                if !out_buf.is_empty() {
                    stream.write_all(&out_buf).await?;
                    stream.flush().await?;
                    out_buf.clear();
                }
            }
            b'C' => {
                // Close
                push_pg_msg(&mut out_buf, b'3', &[]);
            }
            _ => {}
        }
    }
    Ok(())
}

fn push_pg_msg(out: &mut Vec<u8>, tag: u8, payload: &[u8]) {
    let len = (payload.len() + 4) as u32;
    out.push(tag);
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(payload);
}

fn col_result_format(result_formats: &[i16], idx: usize) -> i16 {
    if result_formats.len() == 1 {
        result_formats[0]
    } else {
        result_formats.get(idx).copied().unwrap_or(0)
    }
}

fn push_row_description(
    out: &mut Vec<u8>,
    columns: &[String],
    col_oids: &[u32],
    result_formats: &[i16],
) {
    let mut rd = Vec::new();
    rd.extend_from_slice(&(columns.len() as u16).to_be_bytes());
    for (idx, col) in columns.iter().enumerate() {
        let oid = col_oids.get(idx).copied().unwrap_or(25);
        let fmt = col_result_format(result_formats, idx) as u16;
        rd.extend_from_slice(col.as_bytes());
        rd.push(0);
        rd.extend_from_slice(&0u32.to_be_bytes()); // table OID
        rd.extend_from_slice(&0u16.to_be_bytes()); // attr num
        rd.extend_from_slice(&oid.to_be_bytes()); // PG type OID
        rd.extend_from_slice(&(-1i16).to_be_bytes()); // typlen
        rd.extend_from_slice(&(-1i32).to_be_bytes()); // typmod
        rd.extend_from_slice(&fmt.to_be_bytes()); // 0 = text, 1 = binary
    }
    push_pg_msg(out, b'T', &rd);
}

fn push_query_result(
    out: &mut Vec<u8>,
    res: &QueryResult,
    include_row_desc: bool,
    result_formats: &[i16],
    described_oids: &[u32],
) {
    let eff_oids = if !described_oids.is_empty() {
        described_oids
    } else {
        &res.col_oids
    };
    if !res.columns.is_empty() {
        if include_row_desc {
            push_row_description(out, &res.columns, eff_oids, result_formats);
        }
        for row in &res.rows {
            let mut dr = Vec::new();
            dr.extend_from_slice(&(row.len() as u16).to_be_bytes());
            for (idx, cell) in row.iter().enumerate() {
                match cell {
                    None => dr.extend_from_slice(&(-1i32).to_be_bytes()),
                    Some(v) => {
                        let fmt = col_result_format(result_formats, idx);
                        let oid = eff_oids.get(idx).copied().unwrap_or(25);
                        if fmt == 1
                            && let Some(bin) = encode_pg_binary_val(v, oid)
                        {
                            dr.extend_from_slice(&(bin.len() as i32).to_be_bytes());
                            dr.extend_from_slice(&bin);
                        } else {
                            let b = v.as_bytes();
                            dr.extend_from_slice(&(b.len() as i32).to_be_bytes());
                            dr.extend_from_slice(b);
                        }
                    }
                }
            }
            push_pg_msg(out, b'D', &dr);
        }
    }
    let mut cc = res.command_tag.as_bytes().to_vec();
    cc.push(0);
    push_pg_msg(out, b'C', &cc);
}

fn push_error_response(out: &mut Vec<u8>, sqlstate: &str, msg: &str) {
    let mut body = Vec::new();
    body.push(b'S');
    body.extend_from_slice(b"ERROR\0");
    body.push(b'C');
    body.extend_from_slice(sqlstate.as_bytes());
    body.push(0);
    body.push(b'M');
    body.extend_from_slice(msg.as_bytes());
    body.push(0);
    body.push(0);
    push_pg_msg(out, b'E', &body);
}

async fn write_error_response(stream: &mut TcpStream, sqlstate: &str, msg: &str) -> io::Result<()> {
    let mut buf = Vec::new();
    push_error_response(&mut buf, sqlstate, msg);
    stream.write_all(&buf).await
}

fn cstr_prefix(bytes: &[u8]) -> String {
    let end = bytes.iter().position(|&b| b == 0).unwrap_or(bytes.len());
    String::from_utf8_lossy(&bytes[..end]).to_string()
}

fn split_cstr(bytes: &[u8]) -> (String, &[u8]) {
    match bytes.iter().position(|&b| b == 0) {
        Some(pos) => (
            String::from_utf8_lossy(&bytes[..pos]).to_string(),
            &bytes[pos + 1..],
        ),
        None => (String::from_utf8_lossy(bytes).to_string(), &[]),
    }
}

/// Replace `$1`, `$2`, ... placeholders outside single/double quoted literals.
fn substitute_pg_params(sql: &str, params: &[Option<String>]) -> String {
    if params.is_empty() {
        return sql.to_string();
    }
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len() + 32);
    let mut i = 0;
    let mut in_single = false;
    let mut in_double = false;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\'' && !in_double {
            in_single = !in_single;
            out.push('\'');
            i += 1;
            continue;
        }
        if b == b'"' && !in_single {
            in_double = !in_double;
            out.push('"');
            i += 1;
            continue;
        }
        if !in_single
            && !in_double
            && b == b'$'
            && i + 1 < bytes.len()
            && bytes[i + 1].is_ascii_digit()
        {
            let start = i + 1;
            let mut end = start;
            while end < bytes.len() && bytes[end].is_ascii_digit() {
                end += 1;
            }
            if let Ok(idx) = sql[start..end].parse::<usize>()
                && idx >= 1
                && idx <= params.len()
            {
                match &params[idx - 1] {
                    None => out.push_str("NULL"),
                    Some(v) => {
                        out.push('\'');
                        out.push_str(&v.replace('\'', "''"));
                        out.push('\'');
                    }
                }
                i = end;
                continue;
            }
        }
        let ch = sql[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn max_pg_placeholder(sql: &str) -> usize {
    let bytes = sql.as_bytes();
    let mut i = 0;
    let mut in_single = false;
    let mut in_double = false;
    let mut in_line_comment = false;
    let mut max_n = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if in_line_comment {
            if b == b'\n' {
                in_line_comment = false;
            }
            i += 1;
            continue;
        }
        if !in_single && !in_double && b == b'-' && i + 1 < bytes.len() && bytes[i + 1] == b'-' {
            in_line_comment = true;
            i += 2;
            continue;
        }
        if b == b'\'' && !in_double {
            in_single = !in_single;
            i += 1;
            continue;
        }
        if b == b'"' && !in_single {
            in_double = !in_double;
            i += 1;
            continue;
        }
        if !in_single
            && !in_double
            && b == b'$'
            && i + 1 < bytes.len()
            && bytes[i + 1].is_ascii_digit()
        {
            let start = i + 1;
            let mut end = start;
            while end < bytes.len() && bytes[end].is_ascii_digit() {
                end += 1;
            }
            if let Ok(idx) = sql[start..end].parse::<usize>() {
                max_n = max_n.max(idx);
            }
            i = end;
            continue;
        }
        i += 1;
    }
    max_n
}

fn decode_pg_binary_param(raw: &[u8], oid: u32) -> String {
    match oid {
        16 if raw.len() == 1 => if raw[0] != 0 { "true" } else { "false" }.to_string(),
        21 if raw.len() == 2 => i16::from_be_bytes([raw[0], raw[1]]).to_string(),
        23 if raw.len() == 4 => i32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]).to_string(),
        20 if raw.len() == 8 => i64::from_be_bytes(raw.try_into().unwrap_or([0; 8])).to_string(),
        700 if raw.len() == 4 => f32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]).to_string(),
        701 if raw.len() == 8 => f64::from_be_bytes(raw.try_into().unwrap_or([0; 8])).to_string(),
        1184 | 1114 if raw.len() == 8 => {
            let pg_us = i64::from_be_bytes(raw.try_into().unwrap_or([0; 8]));
            format_pg_micros_timestamptz(pg_us)
        }
        3802 if !raw.is_empty() && raw[0] == 1 => String::from_utf8_lossy(&raw[1..]).to_string(),
        1009 if raw.len() >= 12 => decode_pg_binary_text_array(raw),
        1016 if raw.len() >= 12 => decode_pg_binary_int8_array(raw),
        1007 if raw.len() >= 12 => decode_pg_binary_int4_array(raw),
        _ => String::from_utf8_lossy(raw).to_string(),
    }
}

fn encode_pg_binary_val(val: &str, oid: u32) -> Option<Vec<u8>> {
    match oid {
        16 => {
            let b = matches!(val.trim().to_ascii_lowercase().as_str(), "t" | "true" | "1");
            Some(vec![u8::from(b)])
        }
        23 => val
            .trim()
            .parse::<i32>()
            .ok()
            .map(|n| n.to_be_bytes().to_vec()),
        20 => val
            .trim()
            .parse::<i64>()
            .ok()
            .map(|n| n.to_be_bytes().to_vec()),
        701 => val
            .trim()
            .parse::<f64>()
            .ok()
            .map(|f| f.to_be_bytes().to_vec()),
        3802 => {
            let mut out = Vec::with_capacity(1 + val.len());
            out.push(1u8); // JSONB wire format version 1
            out.extend_from_slice(val.as_bytes());
            Some(out)
        }
        1184 | 1114 => parse_pg_timestamptz_to_pg_micros(val).map(|us| us.to_be_bytes().to_vec()),
        1009 => Some(encode_pg_binary_text_array(val)),
        _ => None, // Text (25) and others: UTF-8 bytes work identically
    }
}

fn decode_pg_binary_text_array(raw: &[u8]) -> String {
    // Header: ndim(i32), has_null(i32), elem_oid(u32), [dim(i32), lbound(i32)]*ndim
    if raw.len() < 12 {
        return "{}".into();
    }
    let ndim = i32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]);
    if ndim <= 0 {
        return "{}".into();
    }
    let mut pos = 12 + (ndim as usize) * 8;
    let mut elems = Vec::new();
    while pos + 4 <= raw.len() {
        let len = i32::from_be_bytes([raw[pos], raw[pos + 1], raw[pos + 2], raw[pos + 3]]);
        pos += 4;
        if len < 0 {
            elems.push("NULL".to_string());
        } else {
            let n = (len as usize).min(raw.len().saturating_sub(pos));
            elems.push(String::from_utf8_lossy(&raw[pos..pos + n]).to_string());
            pos += n;
        }
    }
    let mut out = String::from("{");
    for (i, e) in elems.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        if e.is_empty() || e.contains([',', '"', '\\', '{', '}', ' ']) {
            out.push('"');
            out.push_str(&e.replace('\\', "\\\\").replace('"', "\\\""));
            out.push('"');
        } else {
            out.push_str(e);
        }
    }
    out.push('}');
    out
}

fn encode_pg_binary_text_array(text_arr: &str) -> Vec<u8> {
    let trimmed = text_arr.trim();
    let inner = trimmed
        .strip_prefix('{')
        .and_then(|s| s.strip_suffix('}'))
        .unwrap_or(trimmed);
    let elems: Vec<&str> = if inner.is_empty() {
        Vec::new()
    } else {
        inner
            .split(',')
            .map(|s| s.trim().trim_matches('"'))
            .collect()
    };
    if elems.is_empty() {
        let mut out = Vec::with_capacity(12);
        out.extend_from_slice(&0i32.to_be_bytes()); // ndim = 0
        out.extend_from_slice(&0i32.to_be_bytes()); // has_null = 0
        out.extend_from_slice(&25u32.to_be_bytes()); // TEXTOID
        return out;
    }
    let mut out = Vec::with_capacity(20 + elems.len() * 8);
    out.extend_from_slice(&1i32.to_be_bytes()); // ndim = 1
    out.extend_from_slice(&0i32.to_be_bytes()); // has_null = 0
    out.extend_from_slice(&25u32.to_be_bytes()); // TEXTOID
    out.extend_from_slice(&(elems.len() as i32).to_be_bytes());
    out.extend_from_slice(&1i32.to_be_bytes()); // lbound = 1
    for e in elems {
        let b = e.as_bytes();
        out.extend_from_slice(&(b.len() as i32).to_be_bytes());
        out.extend_from_slice(b);
    }
    out
}

fn decode_pg_binary_int8_array(raw: &[u8]) -> String {
    if raw.len() < 12 {
        return "{}".into();
    }
    let ndim = i32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]);
    if ndim <= 0 {
        return "{}".into();
    }
    let mut pos = 12 + (ndim as usize) * 8;
    let mut elems = Vec::new();
    while pos + 4 <= raw.len() {
        let len = i32::from_be_bytes([raw[pos], raw[pos + 1], raw[pos + 2], raw[pos + 3]]);
        pos += 4;
        if len == 8 && pos + 8 <= raw.len() {
            let v = i64::from_be_bytes(raw[pos..pos + 8].try_into().unwrap_or([0; 8]));
            elems.push(v.to_string());
            pos += 8;
        } else if len > 0 {
            pos = (pos + len as usize).min(raw.len());
        }
    }
    format!("{{{}}}", elems.join(","))
}

fn decode_pg_binary_int4_array(raw: &[u8]) -> String {
    if raw.len() < 12 {
        return "{}".into();
    }
    let ndim = i32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]);
    if ndim <= 0 {
        return "{}".into();
    }
    let mut pos = 12 + (ndim as usize) * 8;
    let mut elems = Vec::new();
    while pos + 4 <= raw.len() {
        let len = i32::from_be_bytes([raw[pos], raw[pos + 1], raw[pos + 2], raw[pos + 3]]);
        pos += 4;
        if len == 4 && pos + 4 <= raw.len() {
            let v = i32::from_be_bytes(raw[pos..pos + 4].try_into().unwrap_or([0; 4]));
            elems.push(v.to_string());
            pos += 4;
        } else if len > 0 {
            pos = (pos + len as usize).min(raw.len());
        }
    }
    format!("{{{}}}", elems.join(","))
}
