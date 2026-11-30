use std::convert::Infallible;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;

use bytes::Bytes;
use http_body_util::{BodyExt, Full, combinators::BoxBody};
use hyper::body::Incoming;
use hyper::header::{CONNECTION, HOST, HeaderName, HeaderValue, LOCATION, TRANSFER_ENCODING, UPGRADE};
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode, Uri};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder as AutoBuilder;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio_rustls::TlsAcceptor;

use super::IngressConfig;
use super::router::IngressSnapshot;
use super::tls::{ClusterCertResolver, build_ingress_tls_config};

type ProxyBody = BoxBody<Bytes, hyper::Error>;
type HttpClient = Client<HttpConnector, Incoming>;

#[derive(Debug, Clone, Copy)]
pub struct IngressAddrs {
    pub http_addr: Option<SocketAddr>,
    pub https_addr: Option<SocketAddr>,
}

/// Spawn in-process HTTP and/or HTTPS edge proxy listeners backed by Raft state snapshots.
pub async fn spawn_ingress(
    cfg: &IngressConfig,
    snapshot_rx: watch::Receiver<Arc<IngressSnapshot>>,
    cert_resolver: Arc<ClusterCertResolver>,
    shutdown_rx: watch::Receiver<bool>,
) -> io::Result<IngressAddrs> {
    let mut connector = HttpConnector::new();
    connector.enforce_http(true);
    let client: HttpClient = Client::builder(TokioExecutor::new()).build(connector);

    let https_enabled = cfg.https_addr.is_some();
    let backend_override = cfg.backend_host_override.clone();

    let http_addr = if let Some(addr) = &cfg.http_addr {
        let listener = bind_or_adopt_systemd_fd(addr, 0).await?;
        let bound = listener.local_addr()?;
        let snap_rx = snapshot_rx.clone();
        let cli = client.clone();
        let redirect = cfg.redirect_https && https_enabled;
        let b_override = backend_override.clone();
        let mut sd = shutdown_rx.clone();

        tokio::spawn(async move {
            let builder = AutoBuilder::new(TokioExecutor::new());
            loop {
                tokio::select! {
                    _ = sd.changed() => break,
                    accepted = listener.accept() => {
                        let Ok((stream, remote)) = accepted else { continue };
                        let snap_rx = snap_rx.clone();
                        let cli = cli.clone();
                        let b_override = b_override.clone();
                        let builder = builder.clone();
                        tokio::spawn(async move {
                            let io = TokioIo::new(stream);
                            let svc = service_fn(move |req: Request<Incoming>| {
                                let snap = snap_rx.borrow().clone();
                                let cli = cli.clone();
                                let b_override = b_override.clone();
                                async move {
                                    Ok::<_, Infallible>(
                                        handle_http(req, remote, snap, cli, false, redirect, b_override.as_deref()).await,
                                    )
                                }
                            });
                            let _ = builder.serve_connection(io, svc).await;
                        });
                    }
                }
            }
        });
        Some(bound)
    } else {
        None
    };

    let https_addr = if let Some(addr) = &cfg.https_addr {
        let listener = bind_or_adopt_systemd_fd(addr, 1).await?;
        let bound = listener.local_addr()?;
        let tls_cfg = build_ingress_tls_config(cert_resolver);
        let acceptor = TlsAcceptor::from(tls_cfg);
        let snap_rx = snapshot_rx;
        let cli = client;
        let b_override = backend_override;
        let mut sd = shutdown_rx;

        tokio::spawn(async move {
            let builder = AutoBuilder::new(TokioExecutor::new());
            loop {
                tokio::select! {
                    _ = sd.changed() => break,
                    accepted = listener.accept() => {
                        let Ok((stream, remote)) = accepted else { continue };
                        let acceptor = acceptor.clone();
                        let snap_rx = snap_rx.clone();
                        let cli = cli.clone();
                        let b_override = b_override.clone();
                        let builder = builder.clone();
                        tokio::spawn(async move {
                            let Ok(tls_stream) = acceptor.accept(stream).await else { return };
                            let io = TokioIo::new(tls_stream);
                            let svc = service_fn(move |req: Request<Incoming>| {
                                let snap = snap_rx.borrow().clone();
                                let cli = cli.clone();
                                let b_override = b_override.clone();
                                async move {
                                    Ok::<_, Infallible>(
                                        handle_http(req, remote, snap, cli, true, false, b_override.as_deref()).await,
                                    )
                                }
                            });
                            let _ = builder.serve_connection(io, svc).await;
                        });
                    }
                }
            }
        });
        Some(bound)
    } else {
        None
    };

    Ok(IngressAddrs {
        http_addr,
        https_addr,
    })
}

async fn handle_http(
    mut req: Request<Incoming>,
    remote: SocketAddr,
    snap: Arc<IngressSnapshot>,
    client: HttpClient,
    is_https: bool,
    redirect_https: bool,
    backend_host_override: Option<&str>,
) -> Response<ProxyBody> {
    let path = req.uri().path().to_string();

    // 1. Answer ACME HTTP-01 challenges directly from Raft-replicated memory on any edge node.
    if !is_https
        && let Some(token) = path.strip_prefix("/.well-known/acme-challenge/")
        && let Some(key_auth) = snap.acme_challenge(token)
    {
        return text_response(StatusCode::OK, key_auth.to_string());
    }

    // Extract Host (HTTP/1.1 Host header or HTTP/2 :authority).
    let host = req
        .headers()
        .get(HOST)
        .and_then(|v| v.to_str().ok())
        .or_else(|| req.uri().authority().map(|a| a.as_str()))
        .unwrap_or("")
        .to_string();

    // 2. Optional HTTP -> HTTPS redirect.
    if redirect_https && !is_https && !host.is_empty() {
        let pq = req
            .uri()
            .path_and_query()
            .map(|x| x.as_str())
            .unwrap_or("/");
        let loc = format!("https://{host}{pq}");
        let mut resp = text_response(StatusCode::PERMANENT_REDIRECT, String::new());
        if let Ok(val) = HeaderValue::from_str(&loc) {
            resp.headers_mut().insert(LOCATION, val);
        }
        return resp;
    }

    // 3. Match route -> healthy backend.
    let Some(backend) = snap.match_backend(&host, &path) else {
        return text_response(StatusCode::NOT_FOUND, "alakir: no matching route\n".into());
    };

    let target_host = backend_host_override
        .map(str::to_string)
        .unwrap_or_else(|| backend.wg_ip.to_string());
    let pq = req
        .uri()
        .path_and_query()
        .map(|x| x.as_str())
        .unwrap_or("/");
    let upstream_uri = format!("http://{target_host}:{}{pq}", backend.port);
    let Ok(uri) = upstream_uri.parse::<Uri>() else {
        return text_response(StatusCode::BAD_GATEWAY, "alakir: bad upstream uri\n".into());
    };

    *req.uri_mut() = uri;
    strip_hop_by_hop(req.headers_mut());

    // Preserve original Host and set standard forwarding headers.
    if !host.is_empty()
        && let Ok(val) = HeaderValue::from_str(&host)
    {
        req.headers_mut().insert(HOST, val);
    }
    if let Ok(val) = HeaderValue::from_str(&remote.ip().to_string()) {
        req.headers_mut()
            .insert(HeaderName::from_static("x-forwarded-for"), val);
    }
    req.headers_mut().insert(
        HeaderName::from_static("x-forwarded-proto"),
        HeaderValue::from_static(if is_https { "https" } else { "http" }),
    );

    match client.request(req).await {
        Ok(mut resp) => {
            strip_hop_by_hop(resp.headers_mut());
            resp.map(|b| b.boxed())
        }
        Err(e) => text_response(
            StatusCode::BAD_GATEWAY,
            format!("alakir: upstream error: {e}\n"),
        ),
    }
}

fn strip_hop_by_hop(headers: &mut hyper::HeaderMap) {
    headers.remove(CONNECTION);
    headers.remove(TRANSFER_ENCODING);
    headers.remove(UPGRADE);
    headers.remove(HeaderName::from_static("keep-alive"));
    headers.remove(HeaderName::from_static("proxy-connection"));
}

fn text_response(status: StatusCode, body: String) -> Response<ProxyBody> {
    Response::builder()
        .status(status)
        .body(Full::new(Bytes::from(body)).map_err(|never| match never {}).boxed())
        .unwrap()
}

/// Adopt systemd socket-activated fd (`LISTEN_FDS`, starting at fd 3) on Linux if present,
/// otherwise bind `addr` normally.
async fn bind_or_adopt_systemd_fd(addr: &str, fd_offset: i32) -> io::Result<TcpListener> {
    #[cfg(target_os = "linux")]
    {
        use std::os::fd::FromRawFd;
        if let Ok(count_str) = std::env::var("LISTEN_FDS")
            && let Ok(count) = count_str.parse::<i32>()
            && fd_offset < count
        {
            let fd = 3 + fd_offset;
            // SAFETY: systemd guarantees fds 3..3+LISTEN_FDS are valid bound listening sockets.
            let std_listener = unsafe { std::net::TcpListener::from_raw_fd(fd) };
            std_listener.set_nonblocking(true)?;
            return TcpListener::from_std(std_listener);
        }
    }
    let _ = fd_offset;
    TcpListener::bind(addr).await
}
