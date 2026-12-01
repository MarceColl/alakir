use std::collections::BTreeMap;
use std::convert::Infallible;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use alakir_core::do_shard::ObjectKey;
use alakir_sdk::{HttpRequest as SdkHttpRequest, HttpResponse as SdkHttpResponse};
use bytes::Bytes;
use http_body_util::{BodyExt, Full, combinators::BoxBody};
use hyper::body::Incoming;
use hyper::header::{
    CONNECTION, HOST, HeaderName, HeaderValue, LOCATION, TRANSFER_ENCODING, UPGRADE,
};
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode, Uri};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder as AutoBuilder;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio_rustls::TlsAcceptor;

use super::IngressConfig;
use super::router::{IngressSnapshot, MatchedWorkerRoute};
use super::tls::{ClusterCertResolver, build_ingress_tls_config};
use crate::do_backend::DoGateway;
use crate::do_runtime::DoExecError;

type ProxyBody = BoxBody<Bytes, hyper::Error>;
type HttpClient = Client<HttpConnector, Incoming>;

#[derive(Debug, Clone, Copy)]
pub struct IngressAddrs {
    pub http_addr: Option<SocketAddr>,
    pub https_addr: Option<SocketAddr>,
}

struct ProxyState {
    snapshot_rx: watch::Receiver<Arc<IngressSnapshot>>,
    client: HttpClient,
    backend_host_override: Option<String>,
    redirect_https: bool,
    do_gateway: Option<Arc<DoGateway>>,
}

/// Spawn in-process HTTP and/or HTTPS edge proxy listeners backed by Raft state snapshots.
pub async fn spawn_ingress(
    cfg: &IngressConfig,
    snapshot_rx: watch::Receiver<Arc<IngressSnapshot>>,
    cert_resolver: Arc<ClusterCertResolver>,
    shutdown_rx: watch::Receiver<bool>,
) -> io::Result<IngressAddrs> {
    spawn_ingress_with_do(cfg, snapshot_rx, cert_resolver, None, shutdown_rx).await
}

/// Spawn in-process HTTP/HTTPS edge proxy listeners with Elm-Wasm Worker & DO routing enabled.
pub async fn spawn_ingress_with_do(
    cfg: &IngressConfig,
    snapshot_rx: watch::Receiver<Arc<IngressSnapshot>>,
    cert_resolver: Arc<ClusterCertResolver>,
    do_gateway: Option<Arc<DoGateway>>,
    shutdown_rx: watch::Receiver<bool>,
) -> io::Result<IngressAddrs> {
    let mut connector = HttpConnector::new();
    connector.enforce_http(true);
    let client: HttpClient = Client::builder(TokioExecutor::new()).build(connector);

    let state = Arc::new(ProxyState {
        snapshot_rx,
        client,
        backend_host_override: cfg.backend_host_override.clone(),
        redirect_https: cfg.redirect_https && cfg.https_addr.is_some(),
        do_gateway,
    });

    let http_addr = match &cfg.http_addr {
        Some(addr) => {
            Some(spawn_listener(addr, 0, None, state.clone(), shutdown_rx.clone()).await?)
        }
        None => None,
    };

    let https_addr = match &cfg.https_addr {
        Some(addr) => {
            let acceptor = TlsAcceptor::from(build_ingress_tls_config(cert_resolver));
            Some(spawn_listener(addr, 1, Some(acceptor), state, shutdown_rx).await?)
        }
        None => None,
    };

    Ok(IngressAddrs {
        http_addr,
        https_addr,
    })
}

async fn spawn_listener(
    addr: &str,
    fd_offset: i32,
    tls_acceptor: Option<TlsAcceptor>,
    state: Arc<ProxyState>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> io::Result<SocketAddr> {
    let listener = bind_or_adopt_systemd_fd(addr, fd_offset).await?;
    let bound = listener.local_addr()?;

    tokio::spawn(async move {
        let builder = AutoBuilder::new(TokioExecutor::new());
        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => break,
                accepted = listener.accept() => {
                    let Ok((stream, remote)) = accepted else { continue };
                    let state = state.clone();
                    let acceptor = tls_acceptor.clone();
                    let builder = builder.clone();
                    tokio::spawn(async move {
                        if let Some(acceptor) = acceptor {
                            let Ok(tls_stream) = acceptor.accept(stream).await else { return };
                            serve_conn(tls_stream, remote, state, true, builder).await;
                        } else {
                            serve_conn(stream, remote, state, false, builder).await;
                        }
                    });
                }
            }
        }
    });

    Ok(bound)
}

async fn serve_conn<I>(
    stream: I,
    remote: SocketAddr,
    state: Arc<ProxyState>,
    is_https: bool,
    builder: AutoBuilder<TokioExecutor>,
) where
    I: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let svc = service_fn(move |req: Request<Incoming>| {
        let state = state.clone();
        async move { Ok::<_, Infallible>(handle_http(req, remote, &state, is_https).await) }
    });
    let _ = builder.serve_connection(TokioIo::new(stream), svc).await;
}

async fn handle_http(
    mut req: Request<Incoming>,
    remote: SocketAddr,
    state: &ProxyState,
    is_https: bool,
) -> Response<ProxyBody> {
    let snap = state.snapshot_rx.borrow().clone();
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
    if state.redirect_https && !is_https && !host.is_empty() {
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

    // 3. Match Worker / Durable Object route first (in-process Wasmtime / 1-hop shard leader).
    if let Some(worker_match) = snap.match_worker(&host, &path)
        && let Some(gw) = &state.do_gateway
    {
        return handle_worker_http(req, worker_match, gw).await;
    }

    // 4. Match Nix service route -> healthy backend.
    let Some(backend) = snap.match_backend(&host, &path) else {
        return text_response(StatusCode::NOT_FOUND, "alakir: no matching route\n".into());
    };

    let target_host = state
        .backend_host_override
        .as_deref()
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
    *req.version_mut() = hyper::Version::HTTP_11;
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

    match state.client.request(req).await {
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
        .body(
            Full::new(Bytes::from(body))
                .map_err(|never| match never {})
                .boxed(),
        )
        .unwrap()
}

async fn handle_worker_http(
    req: Request<Incoming>,
    matched: MatchedWorkerRoute,
    gw: &Arc<DoGateway>,
) -> Response<ProxyBody> {
    let method = req.method().as_str().to_string();
    let raw_path = req.uri().path().to_string();
    let query_str = req.uri().query().unwrap_or("");
    let mut query = BTreeMap::new();
    for pair in query_str.split('&') {
        if let Some((k, v)) = pair.split_once('=')
            && !k.is_empty()
        {
            query.insert(k.to_string(), v.to_string());
        }
    }
    let mut headers = BTreeMap::new();
    for (k, v) in req.headers() {
        if let Ok(s) = v.to_str() {
            headers.insert(k.as_str().to_ascii_lowercase(), s.to_string());
        }
    }
    let body = match req.into_body().collect().await {
        Ok(c) => c.to_bytes().to_vec(),
        Err(e) => return text_response(StatusCode::BAD_REQUEST, format!("body read error: {e}\n")),
    };

    match matched {
        MatchedWorkerRoute::Stateless { worker } => {
            let sdk_req = SdkHttpRequest {
                id: gw.runtime.next_request_id(),
                method,
                path: raw_path,
                query,
                headers,
                body,
            };
            match gw.invoke_stateless(&worker, sdk_req).await {
                Ok(resp) => sdk_to_hyper_response(resp, None),
                Err(e) => do_err_to_response(e),
            }
        }
        MatchedWorkerRoute::Do {
            worker,
            class,
            id,
            sub_path,
        } => {
            let key = ObjectKey::new(worker.0, class, id);
            let want_view = method == "GET"
                && (query.get("view").is_some_and(|v| v == "1" || v == "true")
                    || query.contains_key("lsn")
                    || headers.get("x-alakir-view").is_some_and(|v| v == "1"));
            let explicit_lsn = query.get("lsn").and_then(|s| s.parse::<u64>().ok());
            let sdk_req = SdkHttpRequest {
                id: gw.runtime.next_request_id(),
                method,
                path: sub_path,
                query,
                headers,
                body,
            };
            if want_view {
                match gw.invoke_view(&key, sdk_req, explicit_lsn).await {
                    Ok((lsn, Some(resp))) => sdk_to_hyper_response(resp, Some(lsn)),
                    Ok((lsn, None)) => {
                        sdk_to_hyper_response(SdkHttpResponse::status(404), Some(lsn))
                    }
                    Err(e) => do_err_to_response(e),
                }
            } else {
                match gw
                    .invoke_http(&key, sdk_req, Duration::from_secs(5), true)
                    .await
                {
                    Ok((lsn, resp)) => sdk_to_hyper_response(resp, Some(lsn)),
                    Err(e) => do_err_to_response(e),
                }
            }
        }
    }
}

fn sdk_to_hyper_response(resp: SdkHttpResponse, lsn: Option<u64>) -> Response<ProxyBody> {
    let status = StatusCode::from_u16(resp.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let mut b = Response::builder().status(status);
    for (k, v) in resp.headers {
        if let (Ok(hn), Ok(hv)) = (
            HeaderName::from_bytes(k.as_bytes()),
            HeaderValue::from_str(&v),
        ) {
            b = b.header(hn, hv);
        }
    }
    if let Some(l) = lsn {
        b = b.header("x-alakir-lsn", l.to_string());
    }
    b.body(
        Full::new(Bytes::from(resp.body))
            .map_err(|never| match never {})
            .boxed(),
    )
    .unwrap()
}

fn do_err_to_response(err: DoExecError) -> Response<ProxyBody> {
    let status = match &err {
        DoExecError::NotFound(_) => StatusCode::NOT_FOUND,
        DoExecError::Conflict(_) => StatusCode::CONFLICT,
        DoExecError::Wasm(_) => StatusCode::UNPROCESSABLE_ENTITY,
        DoExecError::NotLeader { .. } | DoExecError::Unavailable(_) => {
            StatusCode::SERVICE_UNAVAILABLE
        }
    };
    text_response(status, format!("alakir do error: {err}\n"))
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
