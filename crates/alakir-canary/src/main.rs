//! Tiny zero-dependency HTTP canary workload for testing Alakir end-to-end:
//!
//! - `GET  /`            -> JSON status (version, host, port, pid, uptime_ms, secret_hash, healthy)
//! - `GET  /healthz`     -> 200 OK or 503 Service Unavailable
//! - `POST /unhealthy`   -> mark unhealthy (triggers Alakir healthcheck failure)
//! - `POST /healthy`     -> mark healthy again
//! - `POST /crash`       -> exit(1) immediately (tests systemd Restart + journald logs)
//! - `POST /oom`         -> allocate memory until cgroup MemoryMax OOM-kills process
//! - `GET/POST /slow?ms=3000` -> sleep before replying (tests zero-downtime Drain)

use std::env;
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

struct AppCtx {
    version: String,
    hostname: String,
    host: String,
    port: String,
    pid: u32,
    started: Instant,
    secret_hash: String,
    healthy: AtomicBool,
}

fn main() {
    let host = env::var("HOST").unwrap_or_else(|_| "0.0.0.0".into());
    let port = env::var("PORT").unwrap_or_else(|_| "8080".into());
    let version = env::var("CANARY_VERSION").unwrap_or_else(|_| "v1".into());
    let hostname = fs::read_to_string("/etc/hostname")
        .map(|s| s.trim().to_string())
        .unwrap_or_else(|_| "unknown".into());
    let secret_hash = load_secret_hash();

    let bind_addr = format!("{host}:{port}");
    let listener = TcpListener::bind(&bind_addr)
        .unwrap_or_else(|e| panic!("canary failed to bind {bind_addr}: {e}"));

    let ctx = Arc::new(AppCtx {
        version,
        hostname,
        host,
        port,
        pid: std::process::id(),
        started: Instant::now(),
        secret_hash,
        healthy: AtomicBool::new(true),
    });

    eprintln!(
        "alakir-canary {} pid={} listening on {} (secret_hash={})",
        ctx.version, ctx.pid, bind_addr, ctx.secret_hash
    );

    for stream in listener.incoming().flatten() {
        let ctx = ctx.clone();
        thread::spawn(move || handle(stream, &ctx));
    }
}

fn handle(mut stream: TcpStream, ctx: &AppCtx) {
    let mut reader = BufReader::new(match stream.try_clone() {
        Ok(s) => s,
        Err(_) => return,
    });
    let mut line = String::new();
    if reader.read_line(&mut line).unwrap_or(0) == 0 {
        return;
    }
    let mut parts = line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let full_path = parts.next().unwrap_or("/");
    let (path, query) = full_path.split_once('?').unwrap_or((full_path, ""));

    match (method, path) {
        ("GET", "/") => {
            let body = format!(
                "{{\"version\":\"{}\",\"hostname\":\"{}\",\"host\":\"{}\",\"port\":\"{}\",\"pid\":{},\"uptime_ms\":{},\"secret_hash\":\"{}\",\"healthy\":{}}}\n",
                ctx.version,
                ctx.hostname,
                ctx.host,
                ctx.port,
                ctx.pid,
                ctx.started.elapsed().as_millis(),
                ctx.secret_hash,
                ctx.healthy.load(Ordering::Relaxed)
            );
            respond(&mut stream, 200, "application/json", &body);
        }
        ("GET", "/healthz") => {
            if ctx.healthy.load(Ordering::Relaxed) {
                respond(&mut stream, 200, "text/plain", "ok\n");
            } else {
                respond(&mut stream, 503, "text/plain", "unhealthy\n");
            }
        }
        ("POST", "/unhealthy") => {
            ctx.healthy.store(false, Ordering::Relaxed);
            eprintln!("canary pid={} marked unhealthy", ctx.pid);
            respond(&mut stream, 200, "text/plain", "marked unhealthy\n");
        }
        ("POST", "/healthy") => {
            ctx.healthy.store(true, Ordering::Relaxed);
            eprintln!("canary pid={} marked healthy", ctx.pid);
            respond(&mut stream, 200, "text/plain", "marked healthy\n");
        }
        ("POST", "/crash") => {
            eprintln!("canary pid={} crashing intentionally (exit 1)", ctx.pid);
            respond(&mut stream, 200, "text/plain", "crashing now\n");
            let _ = stream.flush();
            std::process::exit(1);
        }
        ("POST", "/oom") => {
            eprintln!("canary pid={} allocating memory until OOM", ctx.pid);
            let mut slabs: Vec<Vec<u8>> = Vec::new();
            loop {
                // Touch every page so Linux commits physical RSS against cgroup MemoryMax.
                let mut slab = vec![0u8; 16 * 1024 * 1024];
                for i in (0..slab.len()).step_by(4096) {
                    slab[i] = (slabs.len() & 0xff) as u8;
                }
                slabs.push(slab);
                thread::sleep(Duration::from_millis(20));
            }
        }
        ("GET" | "POST", "/slow") => {
            let ms: u64 = query
                .split('&')
                .find_map(|kv| kv.strip_prefix("ms="))
                .and_then(|v| v.parse().ok())
                .unwrap_or(2_000)
                .min(30_000);
            thread::sleep(Duration::from_millis(ms));
            let body = format!(
                "{{\"version\":\"{}\",\"pid\":{},\"slept_ms\":{}}}\n",
                ctx.version, ctx.pid, ms
            );
            respond(&mut stream, 200, "application/json", &body);
        }
        _ => respond(&mut stream, 404, "text/plain", "not found\n"),
    }
}

fn respond(stream: &mut TcpStream, status: u16, ct: &str, body: &str) {
    let reason = match status {
        200 => "OK",
        404 => "Not Found",
        503 => "Service Unavailable",
        _ => "Error",
    };
    let resp = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: {ct}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(resp.as_bytes());
    let _ = stream.flush();
}

fn load_secret_hash() -> String {
    let raw = env::var("CANARY_SECRET").ok().or_else(|| {
        let dir = env::var("CREDENTIALS_DIRECTORY").ok()?;
        fs::read_to_string(Path::new(&dir).join("canary_secret")).ok()
    });
    match raw {
        Some(val) => {
            let mut h: u64 = 0xcbf2_9ce4_8422_2325;
            for b in val.as_bytes() {
                h ^= *b as u64;
                h = h.wrapping_mul(0x0100_0000_01b3);
            }
            format!("{h:016x}")
        }
        None => "none".into(),
    }
}
