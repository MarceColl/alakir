//! Tests for `/ui/*` SPA fallback routing so browser Back/Forward and deep links work cleanly.

mod common;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use alakir::config::NodeConfig;
use alakir::daemon::spawn_daemon;
use alakir::runtime::mock::MockRuntime;
use alakir::wg::mock::MockWgRuntime;
use common::{TempDir, engine_cfg, free_local_addr, wait_until};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

async fn raw_http(addr: &str, method: &str, path: &str) -> (u16, String, String) {
    let mut stream = TcpStream::connect(addr).await.expect("connect control api");
    let req = format!("{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
    stream
        .write_all(req.as_bytes())
        .await
        .expect("write request");
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.expect("read response");
    let text = String::from_utf8_lossy(&raw).into_owned();
    let (head, body) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
    let status = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse::<u16>().ok())
        .expect("parse HTTP status");
    let content_type = head
        .lines()
        .find_map(|l| {
            let (k, v) = l.split_once(':')?;
            k.eq_ignore_ascii_case("content-type")
                .then(|| v.trim().to_string())
        })
        .unwrap_or_default();
    (status, content_type, body.to_string())
}

#[tokio::test]
async fn ui_spa_subpaths_serve_dashboard_without_shadowing_api() {
    let dir = TempDir::new("ui-router");
    let cfg = NodeConfig::init_cluster(
        &dir.0,
        "127.0.0.1:0".into(),
        free_local_addr(),
        None,
        BTreeMap::new(),
    )
    .unwrap();
    let api_token = cfg.api_token.clone().unwrap();

    let handle = spawn_daemon(
        &dir.0,
        Arc::new(MockRuntime::new()),
        Arc::new(MockWgRuntime::new()),
        engine_cfg(),
    )
    .await
    .unwrap();
    let api_addr = handle.api_addr.to_string();

    wait_until(&api_addr, &api_token, Duration::from_secs(5), |st| {
        st.is_leader
    })
    .await;

    for path in [
        "/",
        "/ui",
        "/ui/apps/demo",
        "/ui/apps/demo/workflows",
        "/ui/apps/demo/workflows/Workflow/demo/run-1?lsn=42",
        "/ui/apps/demo/databases/demo/main",
        "/ui/apps/demo/dos/demo/Chat/thread-1",
        "/ui/system/ci?repo=kinoko-sh%2Falakir&run=1",
        "/ui/system/cluster",
    ] {
        let (status, ct, body) = raw_http(&api_addr, "GET", path).await;
        assert_eq!(status, 200, "GET {path} should serve ui.html");
        assert!(ct.starts_with("text/html"), "GET {path} content_type={ct}");
        assert!(
            body.contains("parseRouteFromUrl"),
            "GET {path} should include UI router"
        );

        let (head_status, _, head_body) = raw_http(&api_addr, "HEAD", path).await;
        assert_eq!(head_status, 200, "HEAD {path} should succeed");
        assert!(head_body.is_empty(), "HEAD {path} should have empty body");
    }

    // API routes remain auth-protected and are never shadowed by `/ui/*`.
    let (unauth_status, _, _) = raw_http(&api_addr, "GET", "/v1/state").await;
    assert_eq!(unauth_status, 401);

    let (missing_status, _, _) = raw_http(&api_addr, "GET", "/not-ui-route").await;
    assert_eq!(missing_status, 404);

    handle.shutdown().await.unwrap();
}
