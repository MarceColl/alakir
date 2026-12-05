//! Native, opt-in Tailscale Services reconciler for Alakir's edge ingress.
//!
//! Alakir can expose every route whose host is an exact `<service>.<tailnet>.ts.net`
//! name as a Tailscale Service (`svc:<service>`) that terminates TLS at port 443 and
//! proxies to this node's **loopback HTTP ingress** (e.g. `http://127.0.0.1:7480`).
//!
//! Design constraints (see `docs/architecture/tailscale-services.md`):
//!
//! * Opt-in via `--tailscale-ingress`; OAuth credentials come from the process
//!   environment (`TAILSCALE_OAUTH_CLIENT_ID`/`_SECRET`) or root-owned `*_FILE`
//!   credential files, and are never persisted, logged, or passed as CLI arguments.
//! * Reconciliation is node-local and out-of-band. It never touches Raft state and
//!   never blocks commits, scheduling, or deployments. Tailscale API/CLI outages are
//!   logged and retried on the next interval.
//! * Only services carrying the ownership tag (`tag:alakir-svc` by default) are
//!   adopted. Externally managed Services and unrelated Serve configuration are never
//!   modified. Service *definitions* are never deleted; when a route disappears we
//!   merely drain this node's proxy for it.
//! * Service-host **approval is exclusively a tailnet policy concern**
//!   (`autoApprovers.services`). The daemon never calls the device-attribute approval
//!   API and never broadens access.
//! * The tailnet DNS suffix is derived from `tailscale status --json`; hosts are
//!   matched exactly (single DNS label below that suffix), never by wildcard.
//! * Tailscale Serve preserves the incoming `Host` header when proxying to the
//!   loopback ingress, so Alakir's existing Host-based routing keeps working.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::future::Future;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use base64::Engine as _;
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::header::{AUTHORIZATION, CONTENT_TYPE, USER_AGENT};
use hyper::{Method, Request, StatusCode};
use hyper_rustls::{HttpsConnector, HttpsConnectorBuilder};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::process::Command;
use tokio::sync::{Mutex, watch};
use tokio::time::{MissedTickBehavior, timeout};

use crate::http::HttpRequest;
use crate::ingress::router::IngressSnapshot;

/// Default Tailscale Service ownership tag applied to created Services.
pub const DEFAULT_SERVICE_TAG: &str = "tag:alakir-svc";
/// Default host tag expected by the reference tailnet policy for auto-approval.
pub const DEFAULT_HOST_TAG: &str = "tag:alakir-access";
/// Default Tailscale API base URL (including the API version).
pub const DEFAULT_API_BASE: &str = "https://api.tailscale.com/api/v2";
/// Default OAuth scopes: Services write only. No device scopes are requested:
/// service-host approval is handled exclusively by tailnet `autoApprovers` policy.
pub const DEFAULT_OAUTH_SCOPES: &str = "services";
/// Default reconcile interval.
pub const DEFAULT_RECONCILE_INTERVAL: Duration = Duration::from_secs(30);
/// Tailscale Service endpoint port served by the daemon.
pub const SERVICE_PORT: u16 = 443;
/// Maximum time a single reconcile cycle may take (never blocks anything else).
const CYCLE_TIMEOUT: Duration = Duration::from_secs(90);
/// Minimum spacing between cycles triggered by rapid route changes.
const MIN_CYCLE_GAP: Duration = Duration::from_secs(5);
/// Refresh OAuth access tokens this long before they expire.
const TOKEN_REFRESH_MARGIN: Duration = Duration::from_secs(120);

/// Default self-service name for Alakir's own dashboard/API (`svc:alakir`).
pub const DEFAULT_SELF_SERVICE: &str = "alakir";
/// Default refresh interval for the Tailscale admin users list.
pub const DEFAULT_ADMIN_REFRESH_INTERVAL: Duration = Duration::from_secs(300);

/// Local service target for Alakir's own dashboard/control API (`svc:alakir` -> `http://127.0.0.1:7400`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SelfServiceTarget {
    /// Canonical `svc:<label>` name (e.g. `svc:alakir`).
    pub service_name: String,
    /// Loopback HTTP URL for Alakir's control plane API/UI (e.g. `http://127.0.0.1:7400`).
    pub target: String,
}

impl SelfServiceTarget {
    pub fn new(label_or_svc: &str, api_addr: SocketAddr) -> io::Result<Self> {
        let trimmed = label_or_svc.trim().to_ascii_lowercase();
        let label = trimmed.strip_prefix("svc:").unwrap_or(&trimmed);
        if !is_valid_dns_label(label) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("invalid Tailscale self-service name {label_or_svc:?}"),
            ));
        }
        let ip = match api_addr.ip() {
            IpAddr::V4(ip) if ip.is_loopback() => IpAddr::V4(ip),
            IpAddr::V6(ip) if ip.is_loopback() => IpAddr::V6(ip),
            IpAddr::V4(ip) if ip.is_unspecified() => IpAddr::V4(Ipv4Addr::LOCALHOST),
            IpAddr::V6(ip) if ip.is_unspecified() => IpAddr::V6(Ipv6Addr::LOCALHOST),
            other => other,
        };
        Ok(Self {
            service_name: format!("svc:{label}"),
            target: format!("http://{}", SocketAddr::new(ip, api_addr.port())),
        })
    }
}

/// Configuration for the opt-in Tailscale Services reconciler & identity auth gate.
///
/// Holds Tailscale credentials in memory for the lifetime of the process. `Debug`
/// is redacted so accidental logging cannot leak them.
#[derive(Clone)]
pub struct TailscaleConfig {
    /// Actual loopback-reachable ingress listener (`127.0.0.1:7480`).
    pub ingress: SocketAddr,
    /// Ownership tag applied to created Services and used for adoption.
    pub service_tag: String,
    /// Optional single Tailscale API key (`TAILSCALE_API_KEY` / `TAILSCALE_API_KEY_FILE`).
    /// Preferred simple mode; when present, used directly as a Bearer token without OAuth exchange.
    pub api_key: Option<String>,
    /// OAuth client ID (`TAILSCALE_OAUTH_CLIENT_ID`).
    pub oauth_client_id: String,
    /// OAuth client secret (`TAILSCALE_OAUTH_CLIENT_SECRET`).
    pub oauth_client_secret: String,
    /// Requested OAuth scopes (space-delimited in the token request).
    pub oauth_scopes: Vec<String>,
    /// Optional self-service entry so Alakir serves its own dashboard/API (`svc:alakir` -> API addr).
    pub self_service: Option<SelfServiceTarget>,
    /// Explicit allowed Tailscale user logins (`Tailscale-User-Login`).
    /// When empty, all tailnet admins (`owner`, `admin`, `it-admin`, `network-admin`) are allowed.
    pub owners: BTreeSet<String>,
    /// Tailscale API base URL, without a trailing slash.
    pub api_base: String,
    /// `tailscale` CLI path.
    pub cli_path: String,
    /// Per-CLI-command timeout.
    pub cli_timeout: Duration,
    /// Periodic reconcile interval.
    pub reconcile_interval: Duration,
}

impl fmt::Debug for TailscaleConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TailscaleConfig")
            .field("ingress", &self.ingress)
            .field("service_tag", &self.service_tag)
            .field("api_key", &self.api_key.as_ref().map(|_| "<redacted>"))
            .field("oauth_client_id", &"<redacted>")
            .field("oauth_client_secret", &"<redacted>")
            .field("oauth_scopes", &self.oauth_scopes)
            .field("self_service", &self.self_service)
            .field("owners", &self.owners)
            .field("api_base", &self.api_base)
            .field("cli_path", &self.cli_path)
            .field("cli_timeout", &self.cli_timeout)
            .field("reconcile_interval", &self.reconcile_interval)
            .finish()
    }
}

/// Read `<data_dir>/tailscale.env` (if present) into a key/value map without mutating process env.
pub fn read_tailscale_env_file(data_dir: &Path) -> BTreeMap<String, String> {
    let path = tailscale_env_path(data_dir);
    let mut map = BTreeMap::new();
    let Ok(contents) = std::fs::read_to_string(&path) else {
        return map;
    };
    for raw_line in contents.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if let Some((k, v)) = line.split_once('=') {
            let key = k.trim().to_string();
            let val = v.trim().trim_matches('"').trim_matches('\'').to_string();
            if !key.is_empty() && !val.is_empty() {
                map.insert(key, val);
            }
        }
    }
    map
}

pub fn tailscale_env_path(data_dir: &Path) -> PathBuf {
    data_dir.join("tailscale.env")
}

/// Write `<data_dir>/tailscale.env` with mode `0600`.
pub fn save_tailscale_env_file(
    data_dir: &Path,
    api_key: Option<&str>,
    owners: &[String],
    self_service: Option<&str>,
) -> io::Result<PathBuf> {
    std::fs::create_dir_all(data_dir)?;
    let path = tailscale_env_path(data_dir);
    let mut lines = vec![
        "# Alakir Tailscale configuration (generated by `alakir tailscale setup`)".to_string(),
    ];
    if let Some(key) = api_key.map(str::trim).filter(|s| !s.is_empty()) {
        lines.push(format!("TAILSCALE_API_KEY={key}"));
    }
    let clean_owners: Vec<String> = owners
        .iter()
        .map(|o| o.trim().to_ascii_lowercase())
        .filter(|o| !o.is_empty())
        .collect();
    if !clean_owners.is_empty() {
        lines.push(format!(
            "ALAKIR_TAILSCALE_OWNERS={}",
            clean_owners.join(",")
        ));
    }
    if let Some(svc) = self_service {
        lines.push(format!("ALAKIR_TAILSCALE_SELF_SERVICE={}", svc.trim()));
    }
    let content = format!("{}\n", lines.join("\n"));
    std::fs::write(&path, content)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600));
    }
    Ok(path)
}

pub fn parse_owners_list(raw: &str) -> BTreeSet<String> {
    raw.split([',', ' ', '\n', '\t'])
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty())
        .collect()
}

impl TailscaleConfig {
    pub fn has_api_credentials(&self) -> bool {
        self.api_key
            .as_deref()
            .is_some_and(|k| !k.trim().is_empty())
            || (!self.oauth_client_id.trim().is_empty()
                && !self.oauth_client_secret.trim().is_empty())
    }

    /// Build the reconciler configuration from process environment (plus optional
    /// `<data_dir>/tailscale.env` written by `alakir tailscale setup`).
    pub fn from_env_and_dir(
        data_dir: Option<&Path>,
        ingress_http: Option<&str>,
        service_tag: impl Into<String>,
        cli_path: impl Into<String>,
        cli_owners: &[String],
    ) -> io::Result<Self> {
        let file_env = data_dir.map(read_tailscale_env_file).unwrap_or_default();

        let addr = ingress_http.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "--tailscale-ingress requires --ingress-http on a loopback address (e.g. 127.0.0.1:7480)",
            )
        })?;
        let ingress = loopback_ingress_addr(addr)?;

        let service_tag = service_tag.into();
        validate_service_tag(&service_tag)?;

        let api_key = optional_env_or_file("TAILSCALE_API_KEY", &file_env)?;
        if let Some(ref key) = api_key {
            validate_tailscale_api_key(key)
                .map_err(|msg| io::Error::new(io::ErrorKind::InvalidInput, msg))?;
        }
        let oauth_client_id =
            optional_env_or_file("TAILSCALE_OAUTH_CLIENT_ID", &file_env)?.unwrap_or_default();
        let oauth_client_secret =
            optional_env_or_file("TAILSCALE_OAUTH_CLIENT_SECRET", &file_env)?.unwrap_or_default();

        let oauth_scopes = std::env::var("TAILSCALE_OAUTH_SCOPES")
            .ok()
            .or_else(|| file_env.get("TAILSCALE_OAUTH_SCOPES").cloned())
            .unwrap_or_else(|| DEFAULT_OAUTH_SCOPES.to_string())
            .split_whitespace()
            .map(str::to_string)
            .collect::<Vec<_>>();

        let mut owners = BTreeSet::new();
        for o in cli_owners {
            owners.extend(parse_owners_list(o));
        }
        if let Ok(env_owners) = std::env::var("ALAKIR_TAILSCALE_OWNERS") {
            owners.extend(parse_owners_list(&env_owners));
        } else if let Some(file_owners) = file_env.get("ALAKIR_TAILSCALE_OWNERS") {
            owners.extend(parse_owners_list(file_owners));
        }

        let has_oauth = !oauth_client_id.is_empty() && !oauth_client_secret.is_empty();
        if api_key.is_none() && !has_oauth && owners.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "--tailscale-ingress requires TAILSCALE_API_KEY, TAILSCALE_OAUTH_CLIENT_ID/_SECRET, or --tailscale-owner (run `alakir tailscale setup`)",
            ));
        }
        if has_oauth && oauth_scopes.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "TAILSCALE_OAUTH_SCOPES must contain at least one scope (e.g. \"services users:read\")",
            ));
        }

        let api_base = std::env::var("ALAKIR_TAILSCALE_API_URL")
            .ok()
            .or_else(|| file_env.get("ALAKIR_TAILSCALE_API_URL").cloned())
            .unwrap_or_else(|| DEFAULT_API_BASE.to_string());
        let api_base = api_base.trim_end_matches('/').to_string();
        validate_api_base(&api_base)?;

        let reconcile_interval = std::env::var("ALAKIR_TAILSCALE_RECONCILE_SECS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .map(|s| Duration::from_secs(s.clamp(5, 3600)))
            .unwrap_or(DEFAULT_RECONCILE_INTERVAL);

        Ok(Self {
            ingress,
            service_tag,
            api_key,
            oauth_client_id,
            oauth_client_secret,
            oauth_scopes,
            self_service: None,
            owners,
            api_base,
            cli_path: cli_path.into(),
            cli_timeout: Duration::from_secs(15),
            reconcile_interval,
        })
    }

    /// Backwards-compatible constructor from environment variables only.
    pub fn from_env(
        ingress_http: Option<&str>,
        service_tag: impl Into<String>,
        cli_path: impl Into<String>,
    ) -> io::Result<Self> {
        Self::from_env_and_dir(None, ingress_http, service_tag, cli_path, &[])
    }

    /// Loopback proxy target served by Tailscale Serve, e.g. `http://127.0.0.1:7480`.
    ///
    /// IPv4 and IPv6 loopback listeners keep their actual address; unspecified
    /// wildcard listeners map explicitly to the corresponding loopback family.
    pub fn target(&self) -> String {
        let ip = match self.ingress.ip() {
            IpAddr::V4(ip) if ip.is_loopback() => IpAddr::V4(ip),
            IpAddr::V6(ip) if ip.is_loopback() => IpAddr::V6(ip),
            IpAddr::V4(ip) if ip.is_unspecified() => IpAddr::V4(Ipv4Addr::LOCALHOST),
            IpAddr::V6(ip) if ip.is_unspecified() => IpAddr::V6(Ipv6Addr::LOCALHOST),
            // Rejected by `loopback_ingress_addr`; fail safe to IPv4 loopback.
            _ => IpAddr::V4(Ipv4Addr::LOCALHOST),
        };
        format!("http://{}", SocketAddr::new(ip, self.ingress.port()))
    }
}

fn optional_env_or_file(
    name: &str,
    file_env: &BTreeMap<String, String>,
) -> io::Result<Option<String>> {
    if let Ok(v) = std::env::var(name)
        && !v.trim().is_empty()
    {
        return Ok(Some(v.trim().to_string()));
    }
    if let Some(v) = file_env.get(name)
        && !v.trim().is_empty()
    {
        return Ok(Some(v.trim().to_string()));
    }
    let file_var = format!("{name}_FILE");
    let path = match std::env::var(&file_var)
        .ok()
        .or_else(|| file_env.get(&file_var).cloned())
    {
        Some(p) if !p.trim().is_empty() => p,
        _ => return Ok(None),
    };
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        if let Ok(meta) = std::fs::metadata(&path)
            && meta.permissions().mode() & 0o077 != 0
        {
            eprintln!(
                "alakir: tailscale-ingress: warning: {file_var} ({path}) is group/world-accessible; use mode 0600"
            );
        }
    }
    let bytes = std::fs::read(&path).map_err(|e| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("failed to read {file_var} ({path}): {e}"),
        )
    })?;
    let value = String::from_utf8(bytes).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{file_var} ({path}) is not valid UTF-8"),
        )
    })?;
    let value = value.trim().to_string();
    if value.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{file_var} ({path}) is empty"),
        ));
    }
    Ok(Some(value))
}

/// Validate that a single Tailscale API key is an API access token (`tskey-api-...`)
/// and NOT a node auth key (`tskey-auth-...`) or OAuth client secret (`tskey-client-...`).
pub fn validate_tailscale_api_key(key: &str) -> Result<(), String> {
    let k = key.trim();
    if k.is_empty() {
        return Err("Tailscale API key is empty".to_string());
    }
    if k.chars().any(char::is_whitespace) {
        return Err("Tailscale API key must not contain whitespace".to_string());
    }
    let lower = k.to_ascii_lowercase();
    if lower.starts_with("tskey-auth-")
        || lower.starts_with("tsnet_auth")
        || lower.contains("_auth")
    {
        return Err(
            "got a Tailscale node auth key (`tskey-auth-...`), not an API access token (`tskey-api-...`). Auth keys only register devices — create an API access token under Settings -> Keys -> API access tokens."
                .to_string(),
        );
    }
    if lower.starts_with("tskey-client-") {
        return Err(
            "got a Tailscale OAuth client secret (`tskey-client-...`), not an API access token (`tskey-api-...`). Use TAILSCALE_OAUTH_CLIENT_ID/_SECRET for OAuth, or generate an API access token (`tskey-api-...`)."
                .to_string(),
        );
    }
    if !lower.starts_with("tskey-api-") {
        return Err(
            "expected a Tailscale API access token starting with `tskey-api-` (not a `tskey-auth-` auth key)."
                .to_string(),
        );
    }
    Ok(())
}

fn validate_service_tag(tag: &str) -> io::Result<()> {
    let name = tag.strip_prefix("tag:").unwrap_or("");
    if name.is_empty() || !is_valid_dns_label(name) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid Tailscale tag {tag:?}: expected tag:<dns-label>"),
        ));
    }
    Ok(())
}

/// Accept a loopback / unspecified listener address and return a loopback-reachable one.
pub fn loopback_ingress_addr(addr: &str) -> io::Result<SocketAddr> {
    let parsed: SocketAddr = addr.parse().map_err(|e| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid ingress address {addr:?}: {e}"),
        )
    })?;
    if !parsed.ip().is_loopback() && !parsed.ip().is_unspecified() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "Tailscale Services must proxy to a loopback ingress; {addr} is not loopback/unspecified"
            ),
        ));
    }
    Ok(SocketAddr::new(parsed.ip(), parsed.port()))
}

/// Validate the Tailscale API base URL.
///
/// HTTPS is required for any remote API endpoint. Plaintext HTTP is accepted only
/// for loopback test overrides (`localhost`, `127.0.0.0/8`, `::1`) so OAuth
/// credentials can never be sent in clear text off-host.
pub fn validate_api_base(base: &str) -> io::Result<()> {
    let lower = base.trim().to_ascii_lowercase();
    if let Some(rest) = lower.strip_prefix("https://") {
        let authority = rest.split('/').next().unwrap_or("");
        if !authority.is_empty() && !authority.contains(char::is_whitespace) {
            return Ok(());
        }
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "ALAKIR_TAILSCALE_API_URL must include a host",
        ));
    }
    if let Some(rest) = lower.strip_prefix("http://") {
        let authority = rest.split('/').next().unwrap_or("");
        if is_loopback_authority(authority) {
            return Ok(());
        }
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "ALAKIR_TAILSCALE_API_URL must use https://; plaintext http:// is only allowed for loopback test overrides",
        ));
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidInput,
        "ALAKIR_TAILSCALE_API_URL must be an http(s) URL",
    ))
}

fn is_loopback_authority(authority: &str) -> bool {
    if authority.is_empty() || authority.contains('@') {
        return false;
    }
    let (host, port) = if let Some(rest) = authority.strip_prefix('[') {
        let Some((host, after)) = rest.split_once(']') else {
            return false;
        };
        let port = match after.strip_prefix(':') {
            Some(port) => port,
            None if after.is_empty() => "",
            None => return false,
        };
        (host, port)
    } else if let Some((host, port)) = authority.rsplit_once(':') {
        if host.contains(':') {
            return false;
        }
        (host, port)
    } else {
        (authority, "")
    };
    if !port.is_empty() && port.parse::<u16>().is_err() {
        return false;
    }
    host == "localhost" || host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

/// Summary of `tailscale status --json` fields used by the reconciler.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StatusInfo {
    /// MagicDNS suffix (`example.ts.net`), without a leading/trailing dot.
    pub suffix: String,
    /// Tags on this node (`Self.Tags`); Tailscale requires at least one to host a Service.
    pub tags: Vec<String>,
    /// Whether this node carries at least one tag (required by Tailscale Services).
    pub tagged: bool,
    /// Services this node currently advertises (`Self.CapMap["service-host"]`).
    pub advertised: BTreeSet<String>,
}

/// Parsed `tailscale serve get-config --all` output: service -> endpoint -> target.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ServeConfig {
    pub services: BTreeMap<String, BTreeMap<String, String>>,
}

impl ServeConfig {
    /// Current local destination for `tcp:<port>` of a service, if configured.
    pub fn endpoint(&self, service: &str, port: u16) -> Option<&str> {
        self.services
            .get(service)?
            .get(&format!("tcp:{port}"))
            .map(String::as_str)
    }
}

/// Tailscale Service definition (`VIPServiceInfo`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ServiceInfo {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub display_name: Option<String>,
    #[serde(default)]
    pub addrs: Vec<String>,
    #[serde(default)]
    pub comment: Option<String>,
    #[serde(default)]
    pub ports: Vec<String>,
    #[serde(default)]
    pub tags: Vec<String>,
}

/// Request body for `PUT /tailnet/-/services/{service}` (`VIPServiceInfoPut`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ServicePut {
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub addrs: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
    pub ports: Vec<String>,
    pub tags: Vec<String>,
}

/// Normalize a tailnet MagicDNS suffix (lowercase, no trailing dot).
pub fn normalize_suffix(raw: &str) -> String {
    raw.trim().trim_end_matches('.').to_ascii_lowercase()
}

fn is_valid_suffix(suffix: &str) -> bool {
    let mut labels = suffix.split('.');
    let mut count = 0;
    for label in labels.by_ref() {
        if !is_valid_dns_label(label) {
            return false;
        }
        count += 1;
    }
    count >= 2
}

fn is_valid_dns_label(label: &str) -> bool {
    if label.is_empty() || label.len() > 63 {
        return false;
    }
    let bytes = label.as_bytes();
    if bytes[0] == b'-' || bytes[bytes.len() - 1] == b'-' {
        return false;
    }
    bytes
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
}

/// Return `svc:<label>` when `host` is exactly one DNS label below `suffix`.
///
/// Wildcards, ports, paths, multi-label subdomains, and hosts outside the tailnet
/// suffix are rejected.
pub fn service_name_for_host(host: &str, suffix: &str) -> Option<String> {
    let suffix = normalize_suffix(suffix);
    if !is_valid_suffix(&suffix) {
        return None;
    }
    let host = host.trim().trim_end_matches('.').to_ascii_lowercase();
    if host.is_empty()
        || host.contains('*')
        || host.contains(':')
        || host.contains('/')
        || host.contains(char::is_whitespace)
    {
        return None;
    }
    let label = host.strip_suffix(&format!(".{suffix}"))?;
    if !is_valid_dns_label(label) {
        return None;
    }
    Some(format!("svc:{label}"))
}

/// Map every exact tailnet route host to its Tailscale Service name.
pub fn desired_services(route_hosts: &BTreeSet<String>, suffix: &str) -> BTreeMap<String, String> {
    let mut desired = BTreeMap::new();
    for host in route_hosts {
        if let Some(service) = service_name_for_host(host, suffix) {
            desired.insert(service, host.trim_end_matches('.').to_ascii_lowercase());
        }
    }
    desired
}

/// Whether an existing Service is owned (managed) by Alakir.
pub fn is_owned(info: &ServiceInfo, tag: &str) -> bool {
    info.tags.iter().any(|t| t == tag)
}

/// Create request for a brand-new, Alakir-owned Service.
pub fn create_service_put(name: &str, tag: &str, port: u16) -> ServicePut {
    ServicePut {
        name: name.to_string(),
        display_name: None,
        addrs: Vec::new(),
        comment: Some("Managed by Alakir".to_string()),
        ports: vec![format!("tcp:{port}")],
        tags: vec![tag.to_string()],
    }
}

/// Merge request that adds the required port/tag while preserving everything else.
///
/// Returns `None` when the Service already has both, making repeated reconciliation a
/// no-op.
pub fn merge_service_put(info: &ServiceInfo, tag: &str, port: u16) -> Option<ServicePut> {
    let port = format!("tcp:{port}");
    let mut ports = info.ports.clone();
    let mut tags = info.tags.clone();
    let mut changed = false;
    if !ports.iter().any(|p| p == &port) {
        ports.push(port);
        changed = true;
    }
    if !tags.iter().any(|t| t == tag) {
        tags.push(tag.to_string());
        changed = true;
    }
    if !changed {
        return None;
    }
    Some(ServicePut {
        name: info.name.clone(),
        display_name: info.display_name.clone(),
        addrs: info.addrs.clone(),
        comment: info.comment.clone(),
        ports,
        tags,
    })
}

/// Parse the subset of `tailscale status --json` the reconciler needs.
pub fn parse_status_json(bytes: &[u8]) -> Result<StatusInfo, String> {
    #[derive(Deserialize)]
    struct RawStatus {
        #[serde(rename = "MagicDNSSuffix", default)]
        magic_dns_suffix: Option<String>,
        #[serde(rename = "Self", default)]
        self_node: Option<RawSelf>,
        #[serde(rename = "CurrentTailnet", default)]
        current_tailnet: Option<RawTailnet>,
    }
    #[derive(Deserialize)]
    struct RawSelf {
        #[serde(rename = "DNSName", default)]
        dns_name: Option<String>,
        #[serde(rename = "Tags", default)]
        tags: Option<Vec<String>>,
        #[serde(rename = "CapMap", default)]
        cap_map: Option<Value>,
    }
    #[derive(Deserialize)]
    struct RawTailnet {
        #[serde(rename = "MagicDNSSuffix", default)]
        magic_dns_suffix: Option<String>,
    }

    let raw: RawStatus =
        serde_json::from_slice(bytes).map_err(|e| format!("invalid tailscale status JSON: {e}"))?;

    let suffix = raw
        .magic_dns_suffix
        .filter(|s| !s.trim().is_empty())
        .or_else(|| {
            raw.current_tailnet
                .as_ref()
                .and_then(|t| t.magic_dns_suffix.clone())
                .filter(|s| !s.trim().is_empty())
        })
        .or_else(|| {
            let dns = raw.self_node.as_ref()?.dns_name.as_deref()?;
            let dns = dns.trim().trim_end_matches('.').to_ascii_lowercase();
            dns.split_once('.').map(|(_, rest)| rest.to_string())
        })
        .map(|s| normalize_suffix(&s))
        .ok_or_else(|| "tailscale status did not report a MagicDNS suffix".to_string())?;
    if !is_valid_suffix(&suffix) {
        return Err(format!("invalid tailnet DNS suffix {suffix:?}"));
    }

    let (tags, tagged, advertised) = match raw.self_node {
        Some(node) => {
            let advertised = node
                .cap_map
                .as_ref()
                .map(advertised_services_from_capmap)
                .unwrap_or_default();
            let tags = node.tags.unwrap_or_default();
            let tagged = !tags.is_empty();
            (tags, tagged, advertised)
        }
        None => (Vec::new(), false, BTreeSet::new()),
    };

    Ok(StatusInfo {
        suffix,
        tags,
        tagged,
        advertised,
    })
}

fn advertised_services_from_capmap(cap_map: &Value) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    let Some(host) = cap_map.get("service-host") else {
        return out;
    };
    match host {
        // `service-host` is a list containing a map of service name -> VIPs.
        Value::Array(items) => {
            for item in items {
                if let Value::Object(map) = item {
                    for name in map.keys() {
                        out.insert(name.clone());
                    }
                }
            }
        }
        Value::Object(map) => {
            for name in map.keys() {
                out.insert(name.clone());
            }
        }
        _ => {}
    }
    out
}

/// Parse `tailscale serve get-config --all` (service configuration file format).
pub fn parse_serve_config_json(bytes: &[u8]) -> Result<ServeConfig, String> {
    if bytes.iter().all(u8::is_ascii_whitespace) {
        return Ok(ServeConfig::default());
    }
    #[derive(Deserialize)]
    struct RawConfig {
        #[serde(default)]
        services: Option<BTreeMap<String, RawService>>,
    }
    #[derive(Deserialize)]
    struct RawService {
        #[serde(default)]
        endpoints: BTreeMap<String, String>,
    }
    let raw: RawConfig =
        serde_json::from_slice(bytes).map_err(|e| format!("invalid serve config JSON: {e}"))?;
    let mut services = BTreeMap::new();
    for (name, svc) in raw.services.unwrap_or_default() {
        services.insert(name, svc.endpoints);
    }
    Ok(ServeConfig { services })
}

/// Redact known secrets from a diagnostic string.
pub fn redact_secrets(text: &str, secrets: &[&str]) -> String {
    let mut out = text.to_string();
    for secret in secrets {
        if !secret.is_empty() {
            out = out.replace(secret, "<redacted>");
        }
    }
    out.truncate(2_048);
    out
}

// ---------------------------------------------------------------------------
// API + CLI abstractions
// ---------------------------------------------------------------------------

pub type BoxFut<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Errors from the Tailscale API. Messages are safe to log (never include tokens).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiError {
    pub status: Option<StatusCode>,
    pub message: String,
}

impl ApiError {
    fn transport(message: impl Into<String>) -> Self {
        Self {
            status: None,
            message: message.into(),
        }
    }
    fn http(status: StatusCode, message: impl Into<String>) -> Self {
        Self {
            status: Some(status),
            message: message.into(),
        }
    }
}

impl fmt::Display for ApiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.status {
            Some(status) => write!(f, "Tailscale API {}: {}", status.as_u16(), self.message),
            None => write!(f, "Tailscale API: {}", self.message),
        }
    }
}

/// Tailscale tailnet user record (`GET /tailnet/-/users`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TailscaleUser {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub display_name: String,
    #[serde(default)]
    pub login_name: String,
    #[serde(rename = "type", default)]
    pub user_type: String,
    #[serde(default)]
    pub role: String,
    #[serde(default)]
    pub status: String,
}

impl TailscaleUser {
    /// Returns true if this user holds an active Tailscale administrator role.
    pub fn is_active_admin(&self) -> bool {
        let status = self.status.trim().to_ascii_lowercase();
        let utype = self.user_type.trim().to_ascii_lowercase();
        let role = self.role.trim().to_ascii_lowercase();
        let status_ok = status.is_empty() || status == "active" || status == "idle";
        let type_ok = utype.is_empty() || utype == "member";
        let role_ok = matches!(
            role.as_str(),
            "owner" | "admin" | "it-admin" | "network-admin"
        );
        status_ok && type_ok && role_ok && !self.login_name.trim().is_empty()
    }
}

/// Verified Tailscale identity extracted from `Tailscale-User-*` Serve proxy headers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TailscaleIdentity {
    pub login: String,
    pub name: Option<String>,
}

/// Loopback-only `Tailscale-User-Login` authorization gate.
///
/// Trust rules:
/// 1. Only requests arriving over a loopback TCP connection (`127.0.0.1` / `::1`)
///    from local `tailscaled` Serve are eligible. Non-loopback headers are ignored.
/// 2. If `owners` is non-empty, only exact case-insensitive logins in `owners` are admitted.
/// 3. Otherwise, only active Tailscale tailnet admins (`owner`, `admin`, `it-admin`,
///    `network-admin` from `GET /tailnet/-/users`) are admitted (fail-closed if empty).
pub struct TailscaleAuthGate {
    owners: BTreeSet<String>,
    admins: RwLock<BTreeSet<String>>,
}

impl TailscaleAuthGate {
    pub fn new(owners: BTreeSet<String>) -> Self {
        let normalized = owners
            .into_iter()
            .map(|o| o.trim().to_ascii_lowercase())
            .filter(|o| !o.is_empty())
            .collect();
        Self {
            owners: normalized,
            admins: RwLock::new(BTreeSet::new()),
        }
    }

    pub fn has_explicit_owners(&self) -> bool {
        !self.owners.is_empty()
    }

    pub fn owners(&self) -> &BTreeSet<String> {
        &self.owners
    }

    pub fn set_admins(&self, admins: BTreeSet<String>) {
        if let Ok(mut guard) = self.admins.write() {
            *guard = admins
                .into_iter()
                .map(|a| a.trim().to_ascii_lowercase())
                .filter(|a| !a.is_empty())
                .collect();
        }
    }

    pub fn admins_snapshot(&self) -> BTreeSet<String> {
        self.admins.read().map(|g| g.clone()).unwrap_or_default()
    }

    /// Check whether `req` carries a trusted, authorized `Tailscale-User-Login` header.
    pub fn authorize_request(&self, req: &HttpRequest) -> Option<TailscaleIdentity> {
        if !req.peer_is_loopback {
            return None;
        }
        let login = req
            .headers
            .get("tailscale-user-login")?
            .trim()
            .to_ascii_lowercase();
        if login.is_empty() {
            return None;
        }
        let allowed = if !self.owners.is_empty() {
            self.owners.contains(&login)
        } else {
            self.admins
                .read()
                .map(|g| g.contains(&login))
                .unwrap_or(false)
        };
        if !allowed {
            return None;
        }
        let name = req
            .headers
            .get("tailscale-user-name")
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        Some(TailscaleIdentity { login, name })
    }
}

/// Minimal Tailscale API surface used by the reconciler & admin auth gate.
pub trait TailscaleApi: Send + Sync {
    fn get_service<'a>(
        &'a self,
        service: &'a str,
    ) -> BoxFut<'a, Result<Option<ServiceInfo>, ApiError>>;
    fn list_services<'a>(&'a self) -> BoxFut<'a, Result<Vec<ServiceInfo>, ApiError>>;
    fn put_service<'a>(
        &'a self,
        service: &'a str,
        put: &'a ServicePut,
    ) -> BoxFut<'a, Result<ServiceInfo, ApiError>>;
    fn list_users<'a>(&'a self) -> BoxFut<'a, Result<Vec<TailscaleUser>, ApiError>> {
        Box::pin(async { Ok(Vec::new()) })
    }
}

/// Minimal `tailscale serve` / `tailscale status` surface used by the reconciler.
pub trait TailscaleCli: Send + Sync {
    fn status<'a>(&'a self) -> BoxFut<'a, Result<StatusInfo, String>>;
    fn serve_config<'a>(&'a self) -> BoxFut<'a, Result<ServeConfig, String>>;
    fn set_endpoint<'a>(
        &'a self,
        service: &'a str,
        port: u16,
        target: &'a str,
    ) -> BoxFut<'a, Result<(), String>>;
    fn advertise<'a>(&'a self, service: &'a str) -> BoxFut<'a, Result<(), String>>;
    fn drain<'a>(&'a self, service: &'a str) -> BoxFut<'a, Result<(), String>>;
}

struct CachedToken {
    value: String,
    expires_at: Instant,
}

enum ApiTransport {
    Https(Client<HttpsConnector<HttpConnector>, Full<Bytes>>),
    Http(Client<HttpConnector, Full<Bytes>>),
}

impl ApiTransport {
    async fn request(
        &self,
        req: Request<Full<Bytes>>,
    ) -> Result<hyper::Response<hyper::body::Incoming>, String> {
        match self {
            Self::Https(client) => client.request(req).await.map_err(|e| e.to_string()),
            Self::Http(client) => client.request(req).await.map_err(|e| e.to_string()),
        }
    }
}

/// API-key or OAuth-backed Tailscale API client with in-memory access-token caching.
///
/// Credentials never appear in URLs, logs, or child-process arguments.
pub struct ApiClient {
    api_base: String,
    api_key: Option<String>,
    client_id: String,
    client_secret: String,
    scopes: Vec<String>,
    transport: ApiTransport,
    token: Mutex<Option<CachedToken>>,
    timeout: Duration,
}

impl fmt::Debug for ApiClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ApiClient")
            .field("api_base", &self.api_base)
            .field("api_key", &self.api_key.as_ref().map(|_| "<redacted>"))
            .field("client_id", &"<redacted>")
            .field("client_secret", &"<redacted>")
            .field("scopes", &self.scopes)
            .finish()
    }
}

impl ApiClient {
    pub fn new(cfg: &TailscaleConfig) -> io::Result<Self> {
        validate_api_base(&cfg.api_base)?;
        let mut http = HttpConnector::new();
        http.enforce_http(false);
        let transport = if cfg.api_base.to_ascii_lowercase().starts_with("http://") {
            ApiTransport::Http(Client::builder(TokioExecutor::new()).build(http))
        } else {
            let tls = crate::pg_archive::system_tls_client_config()?;
            let https = HttpsConnectorBuilder::new()
                .with_tls_config((*tls).clone())
                .https_only()
                .enable_http1()
                .wrap_connector(http);
            ApiTransport::Https(Client::builder(TokioExecutor::new()).build(https))
        };
        Ok(Self {
            api_base: cfg.api_base.clone(),
            api_key: cfg.api_key.clone(),
            client_id: cfg.oauth_client_id.clone(),
            client_secret: cfg.oauth_client_secret.clone(),
            scopes: cfg.oauth_scopes.clone(),
            transport,
            token: Mutex::new(None),
            timeout: Duration::from_secs(10),
        })
    }

    fn redact(&self, text: String) -> String {
        let mut secrets = vec![self.client_secret.as_str(), self.client_id.as_str()];
        if let Some(k) = self.api_key.as_deref() {
            secrets.push(k);
        }
        redact_secrets(&text, &secrets)
    }

    async fn token(&self) -> Result<String, ApiError> {
        if let Some(key) = self.api_key.as_deref()
            && !key.trim().is_empty()
        {
            return Ok(key.trim().to_string());
        }
        let mut guard = self.token.lock().await;
        if let Some(cached) = guard.as_ref()
            && Instant::now() + TOKEN_REFRESH_MARGIN < cached.expires_at
        {
            return Ok(cached.value.clone());
        }
        // Exactly the configured scopes are requested. There is no widening or
        // fallback: a misconfigured OAuth client fails closed.
        let (value, expires_in) = self.fetch_token(&self.scopes).await.map_err(|err| {
            ApiError::transport(self.redact(format!("OAuth token request failed: {err}")))
        })?;
        let expires_in = expires_in.max(60);
        let token = CachedToken {
            value: value.clone(),
            expires_at: Instant::now() + Duration::from_secs(expires_in),
        };
        *guard = Some(token);
        Ok(value)
    }

    async fn fetch_token(&self, scopes: &[String]) -> Result<(String, u64), ApiError> {
        if scopes.is_empty() {
            return Err(ApiError::transport("no OAuth scopes configured"));
        }
        let basic = base64::engine::general_purpose::STANDARD
            .encode(format!("{}:{}", self.client_id, self.client_secret));
        let body = format!(
            "grant_type=client_credentials&scope={}",
            form_encode(&scopes.join(" "))
        );
        let req = Request::builder()
            .method(Method::POST)
            .uri(format!("{}/oauth/token", self.api_base))
            .header(AUTHORIZATION, format!("Basic {basic}"))
            .header(CONTENT_TYPE, "application/x-www-form-urlencoded")
            .header(USER_AGENT, user_agent())
            .body(Full::new(Bytes::from(body)))
            .map_err(|e| ApiError::transport(format!("failed to build token request: {e}")))?;

        let (status, value) = self.send(req).await?;
        if !status.is_success() {
            let code = value
                .get("error")
                .and_then(Value::as_str)
                .or_else(|| value.get("message").and_then(Value::as_str))
                .unwrap_or("unknown error");
            return Err(ApiError::http(status, truncate_message(code, 200)));
        }
        let token = value
            .get("access_token")
            .and_then(Value::as_str)
            .filter(|t| !t.is_empty())
            .ok_or_else(|| ApiError::transport("OAuth token response missing access_token"))?;
        let expires_in = value
            .get("expires_in")
            .and_then(Value::as_u64)
            .unwrap_or(3600);
        Ok((token.to_string(), expires_in))
    }

    async fn send(&self, req: Request<Full<Bytes>>) -> Result<(StatusCode, Value), ApiError> {
        let fut = async {
            let resp = self
                .transport
                .request(req)
                .await
                .map_err(ApiError::transport)?;
            let status = resp.status();
            let body = resp
                .into_body()
                .collect()
                .await
                .map_err(|e| ApiError::transport(format!("failed to read response body: {e}")))?
                .to_bytes();
            let value = if body.is_empty() {
                Value::Null
            } else {
                serde_json::from_slice(&body).unwrap_or(Value::Null)
            };
            Ok::<_, ApiError>((status, value))
        };
        timeout(self.timeout, fut)
            .await
            .map_err(|_| ApiError::transport("request timed out"))?
    }

    async fn request_json(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
    ) -> Result<(StatusCode, Value), ApiError> {
        let token = self.token().await?;
        let builder = Request::builder()
            .method(method)
            .uri(format!("{}{}", self.api_base, path))
            .header(AUTHORIZATION, format!("Bearer {token}"))
            .header(USER_AGENT, user_agent());
        let req = match body {
            Some(value) => {
                let bytes = serde_json::to_vec(&value)
                    .map_err(|e| ApiError::transport(format!("failed to encode request: {e}")))?;
                builder
                    .header(CONTENT_TYPE, "application/json")
                    .body(Full::new(Bytes::from(bytes)))
            }
            None => builder.body(Full::new(Bytes::new())),
        }
        .map_err(|e| ApiError::transport(format!("failed to build request: {e}")))?;
        self.send(req).await
    }

    fn http_error(status: StatusCode, value: &Value) -> ApiError {
        let message = value
            .get("message")
            .and_then(Value::as_str)
            .or_else(|| value.get("error").and_then(Value::as_str))
            .unwrap_or("request failed");
        ApiError::http(status, truncate_message(message, 300))
    }
}

impl TailscaleApi for ApiClient {
    fn get_service<'a>(
        &'a self,
        service: &'a str,
    ) -> BoxFut<'a, Result<Option<ServiceInfo>, ApiError>> {
        Box::pin(async move {
            let (status, value) = self
                .request_json(
                    Method::GET,
                    &format!("/tailnet/-/services/{}", path_segment(service)),
                    None,
                )
                .await?;
            match status {
                StatusCode::OK => serde_json::from_value(value)
                    .map(Some)
                    .map_err(|e| ApiError::transport(format!("invalid service JSON: {e}"))),
                StatusCode::NOT_FOUND => Ok(None),
                _ => Err(Self::http_error(status, &value)),
            }
        })
    }

    fn list_services<'a>(&'a self) -> BoxFut<'a, Result<Vec<ServiceInfo>, ApiError>> {
        Box::pin(async move {
            let (status, value) = self
                .request_json(Method::GET, "/tailnet/-/services", None)
                .await?;
            if status != StatusCode::OK {
                return Err(Self::http_error(status, &value));
            }
            let items = value
                .get("vipServices")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            items
                .into_iter()
                .map(|v| {
                    serde_json::from_value(v)
                        .map_err(|e| ApiError::transport(format!("invalid service JSON: {e}")))
                })
                .collect()
        })
    }

    fn put_service<'a>(
        &'a self,
        service: &'a str,
        put: &'a ServicePut,
    ) -> BoxFut<'a, Result<ServiceInfo, ApiError>> {
        Box::pin(async move {
            let body = serde_json::to_value(put)
                .map_err(|e| ApiError::transport(format!("failed to encode service: {e}")))?;
            let (status, value) = self
                .request_json(
                    Method::PUT,
                    &format!("/tailnet/-/services/{}", path_segment(service)),
                    Some(body),
                )
                .await?;
            if !status.is_success() {
                return Err(Self::http_error(status, &value));
            }
            serde_json::from_value(value)
                .map_err(|e| ApiError::transport(format!("invalid service JSON: {e}")))
        })
    }

    fn list_users<'a>(&'a self) -> BoxFut<'a, Result<Vec<TailscaleUser>, ApiError>> {
        Box::pin(async move {
            let (status, value) = self
                .request_json(Method::GET, "/tailnet/-/users", None)
                .await?;
            if status != StatusCode::OK {
                return Err(Self::http_error(status, &value));
            }
            let items = value
                .get("users")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            items
                .into_iter()
                .map(|v| {
                    serde_json::from_value(v)
                        .map_err(|e| ApiError::transport(format!("invalid user JSON: {e}")))
                })
                .collect()
        })
    }
}

/// Extract active Tailscale admin logins (`owner`, `admin`, `it-admin`, `network-admin`)
/// from a `GET /tailnet/-/users` response.
pub fn extract_admin_logins(users: &[TailscaleUser]) -> BTreeSet<String> {
    users
        .iter()
        .filter(|u| u.is_active_admin())
        .map(|u| u.login_name.trim().to_ascii_lowercase())
        .collect()
}

/// Convenience helper for `alakir tailscale setup`: verify an API key against
/// `GET /tailnet/-/users` and return discovered tailnet admin logins.
pub async fn fetch_admin_logins(cfg: &TailscaleConfig) -> Result<BTreeSet<String>, String> {
    let api = ApiClient::new(cfg).map_err(|e| e.to_string())?;
    let users = api.list_users().await.map_err(|e| e.to_string())?;
    Ok(extract_admin_logins(&users))
}

/// `tailscale` CLI client. Commands never receive OAuth credentials as arguments.
pub struct CliClient {
    bin: String,
    timeout: Duration,
}

impl CliClient {
    pub fn new(bin: impl Into<String>, timeout: Duration) -> Self {
        Self {
            bin: bin.into(),
            timeout,
        }
    }

    async fn run(&self, args: &[String]) -> Result<Vec<u8>, String> {
        let mut cmd = Command::new(&self.bin);
        cmd.args(args)
            .kill_on_drop(true)
            .stdin(std::process::Stdio::null());
        let output = match timeout(self.timeout, cmd.output()).await {
            Ok(Ok(output)) => output,
            Ok(Err(e)) => return Err(format!("failed to run {}: {e}", self.bin)),
            Err(_) => return Err(format!("{} timed out", self.bin)),
        };
        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            let stderr = truncate_message(stderr.trim(), 500);
            return Err(format!(
                "{} {:?} exited {}: {stderr}",
                self.bin,
                args.first().map(String::as_str).unwrap_or(""),
                output.status.code().unwrap_or(-1)
            ));
        }
        Ok(output.stdout)
    }
}

impl TailscaleCli for CliClient {
    fn status<'a>(&'a self) -> BoxFut<'a, Result<StatusInfo, String>> {
        Box::pin(async move {
            let args = vec!["status".to_string(), "--json".to_string()];
            let out = self.run(&args).await?;
            parse_status_json(&out)
        })
    }

    fn serve_config<'a>(&'a self) -> BoxFut<'a, Result<ServeConfig, String>> {
        Box::pin(async move {
            let args = vec![
                "serve".to_string(),
                "get-config".to_string(),
                "--all".to_string(),
            ];
            let out = self.run(&args).await?;
            parse_serve_config_json(&out)
        })
    }

    fn set_endpoint<'a>(
        &'a self,
        service: &'a str,
        port: u16,
        target: &'a str,
    ) -> BoxFut<'a, Result<(), String>> {
        let service = service.to_string();
        let target = target.to_string();
        Box::pin(async move {
            let args = vec![
                "serve".to_string(),
                format!("--service={service}"),
                format!("--https={port}"),
                "--bg=true".to_string(),
                "--yes".to_string(),
                target,
            ];
            self.run(&args).await.map(|_| ())
        })
    }

    fn advertise<'a>(&'a self, service: &'a str) -> BoxFut<'a, Result<(), String>> {
        let service = service.to_string();
        Box::pin(async move {
            let args = vec!["serve".to_string(), "advertise".to_string(), service];
            self.run(&args).await.map(|_| ())
        })
    }

    fn drain<'a>(&'a self, service: &'a str) -> BoxFut<'a, Result<(), String>> {
        let service = service.to_string();
        Box::pin(async move {
            let args = vec!["serve".to_string(), "drain".to_string(), service];
            self.run(&args).await.map(|_| ())
        })
    }
}

fn user_agent() -> String {
    format!("alakir/{}", env!("CARGO_PKG_VERSION"))
}

fn truncate_message(msg: &str, max: usize) -> String {
    let mut out = msg.chars().take(max).collect::<String>();
    if msg.chars().count() > max {
        out.push('…');
    }
    out
}

fn form_encode(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for b in value.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                out.push(b as char);
            }
            b' ' => out.push_str("%20"),
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

fn path_segment(value: &str) -> String {
    form_encode(value)
}

// ---------------------------------------------------------------------------
// Reconciler
// ---------------------------------------------------------------------------

/// Result of one reconciliation cycle.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct CycleReport {
    /// Route-derived services found for this tailnet.
    pub desired: BTreeSet<String>,
    /// Services this node owns and configured/adopted.
    pub managed: BTreeSet<String>,
    /// Route-derived services skipped because they are externally managed.
    pub skipped: BTreeSet<String>,
    /// Local endpoints configured on this cycle (live change).
    pub configured: BTreeSet<String>,
    /// Services advertised on this cycle (live change).
    pub advertised: BTreeSet<String>,
    /// Services drained because their route disappeared.
    pub drained: BTreeSet<String>,
    /// Whether this node is untagged, so no service can be hosted.
    pub untagged_node: bool,
    /// Sanitized, non-fatal errors. Empty means the cycle was fully healthy.
    pub errors: Vec<String>,
}

impl CycleReport {
    pub fn is_ok(&self) -> bool {
        self.errors.is_empty()
    }

    fn error(&mut self, secret_redactor: impl Fn(&str) -> String, msg: String) {
        self.errors.push(secret_redactor(&msg));
    }
}

/// Reconciles exact tailnet route hosts with node-local Tailscale Services.
pub struct Reconciler {
    cfg: TailscaleConfig,
    api: Arc<dyn TailscaleApi>,
    cli: Arc<dyn TailscaleCli>,
    /// Services this process has adopted or configured on this node.
    owned: BTreeSet<String>,
    initialized: bool,
    warned_untagged: bool,
    warned_host_tag: bool,
}

impl Reconciler {
    pub fn new(
        cfg: TailscaleConfig,
        api: Arc<dyn TailscaleApi>,
        cli: Arc<dyn TailscaleCli>,
    ) -> Self {
        Self {
            cfg,
            api,
            cli,
            owned: BTreeSet::new(),
            initialized: false,
            warned_untagged: false,
            warned_host_tag: false,
        }
    }

    /// Services currently tracked as owned on this node.
    pub fn owned(&self) -> &BTreeSet<String> {
        &self.owned
    }

    fn redact(&self, text: &str) -> String {
        let mut secrets = vec![
            self.cfg.oauth_client_secret.as_str(),
            self.cfg.oauth_client_id.as_str(),
        ];
        if let Some(k) = self.cfg.api_key.as_deref() {
            secrets.push(k);
        }
        redact_secrets(text, &secrets)
    }

    /// Run one reconciliation cycle. Never panics and never aborts the caller.
    pub async fn reconcile(&mut self, route_hosts: &BTreeSet<String>) -> CycleReport {
        let mut report = CycleReport::default();

        let status = match self.cli.status().await {
            Ok(status) => status,
            Err(err) => {
                report.error(
                    |s| self.redact(s),
                    format!("tailscale status failed: {err}"),
                );
                return report;
            }
        };

        if !status.tagged {
            if !self.warned_untagged {
                self.warned_untagged = true;
                eprintln!(
                    "alakir: tailscale-ingress: this node is untagged; Tailscale Services require a tagged service host — skipping reconciliation"
                );
            }
            report.untagged_node = true;
            return report;
        }
        if !status.tags.iter().any(|tag| tag == DEFAULT_HOST_TAG) && !self.warned_host_tag {
            self.warned_host_tag = true;
            eprintln!(
                "alakir: tailscale-ingress: this node is not tagged {DEFAULT_HOST_TAG}; the reference tailnet autoApprovers policy will not approve its Service hosts"
            );
        }

        let use_api = self.cfg.has_api_credentials();

        // On first successful API contact, adopt Services that we previously created
        // (identified by the ownership tag) and that this node still hosts locally.
        if use_api && !self.initialized {
            match self.api.list_services().await {
                Ok(services) => {
                    let local = self.cli.serve_config().await.unwrap_or_default();
                    for info in services {
                        if is_owned(&info, &self.cfg.service_tag)
                            && (local.services.contains_key(&info.name)
                                || status.advertised.contains(&info.name))
                        {
                            self.owned.insert(info.name);
                        }
                    }
                    self.initialized = true;
                }
                Err(err) => {
                    report.error(
                        |s| self.redact(s),
                        format!("could not list Tailscale Services for adoption: {err}"),
                    );
                }
            }
        }

        let desired = desired_services(route_hosts, &status.suffix);
        report.desired = desired.keys().cloned().collect();
        let self_service = self.cfg.self_service.clone();
        if let Some(ref self_svc) = self_service {
            report.desired.insert(self_svc.service_name.clone());
        }

        let local = match self.cli.serve_config().await {
            Ok(local) => local,
            Err(err) => {
                report.error(
                    |s| self.redact(s),
                    format!("could not read Tailscale Serve config: {err}"),
                );
                return report;
            }
        };

        // 1. Reconcile Alakir's own dashboard/API self-service (`svc:alakir` -> control API) if configured.
        if let Some(ref self_svc) = self_service {
            self.reconcile_self_service(self_svc, use_api, &status, &local, &mut report)
                .await;
        }

        // 2. Reconcile every route-derived workload service (`svc:<app>` -> loopback HTTP ingress).
        for service in desired.keys() {
            if self_service
                .as_ref()
                .is_some_and(|s| s.service_name == *service)
            {
                continue;
            }
            self.reconcile_service(service, use_api, &status, &local, &mut report)
                .await;
        }

        // Drain only workload Services this process previously adopted and whose route is gone.
        // Never drain `self_service`, and never delete Tailscale Service definitions.
        let mut next_owned = BTreeSet::new();
        for service in self.owned.iter() {
            if self_service
                .as_ref()
                .is_some_and(|s| s.service_name == *service)
            {
                next_owned.insert(service.clone());
                continue;
            }
            if desired.contains_key(service) {
                if !report.skipped.contains(service) {
                    next_owned.insert(service.clone());
                }
                continue;
            }
            let hosted =
                local.services.contains_key(service) || status.advertised.contains(service);
            if !hosted {
                continue;
            }
            match self.cli.drain(service).await {
                Ok(()) => {
                    report.drained.insert(service.clone());
                    report.configured.remove(service);
                }
                Err(err) => {
                    report.error(
                        |s| self.redact(s),
                        format!("{service}: drain failed: {err}"),
                    );
                    // Retry next cycle.
                    next_owned.insert(service.clone());
                }
            }
        }
        for service in &report.managed {
            next_owned.insert(service.clone());
        }
        self.owned = next_owned;
        report
    }

    async fn reconcile_self_service(
        &mut self,
        self_svc: &SelfServiceTarget,
        use_api: bool,
        status: &StatusInfo,
        local: &ServeConfig,
        report: &mut CycleReport,
    ) {
        let service = self_svc.service_name.as_str();
        if use_api {
            match self.api.get_service(service).await {
                Ok(None) => {
                    let put = create_service_put(service, &self.cfg.service_tag, SERVICE_PORT);
                    if let Err(err) = self.api.put_service(service, &put).await {
                        report.error(
                            |s| self.redact(s),
                            format!("{service}: could not create self Tailscale Service: {err}"),
                        );
                    }
                }
                Ok(Some(info)) => {
                    if is_owned(&info, &self.cfg.service_tag)
                        && let Some(put) =
                            merge_service_put(&info, &self.cfg.service_tag, SERVICE_PORT)
                        && let Err(err) = self.api.put_service(service, &put).await
                    {
                        report.error(
                            |s| self.redact(s),
                            format!("{service}: could not update self Tailscale Service: {err}"),
                        );
                    }
                }
                Err(err) => {
                    report.error(|s| self.redact(s), format!("{service}: {err}"));
                }
            }
        }

        report.managed.insert(service.to_string());
        if local.endpoint(service, SERVICE_PORT) != Some(self_svc.target.as_str()) {
            match self
                .cli
                .set_endpoint(service, SERVICE_PORT, &self_svc.target)
                .await
            {
                Ok(()) => {
                    report.configured.insert(service.to_string());
                }
                Err(err) => {
                    report.error(
                        |s| self.redact(s),
                        format!("{service}: could not configure Serve endpoint: {err}"),
                    );
                }
            }
        }
        if !status.advertised.contains(service) {
            match self.cli.advertise(service).await {
                Ok(()) => {
                    report.advertised.insert(service.to_string());
                }
                Err(err) => {
                    report.error(
                        |s| self.redact(s),
                        format!("{service}: could not advertise Service: {err}"),
                    );
                }
            }
        }
    }

    async fn reconcile_service(
        &mut self,
        service: &str,
        use_api: bool,
        status: &StatusInfo,
        local: &ServeConfig,
        report: &mut CycleReport,
    ) {
        if use_api {
            let info = match self.api.get_service(service).await {
                Ok(info) => info,
                Err(err) => {
                    report.error(|s| self.redact(s), format!("{service}: {err}"));
                    return;
                }
            };

            match info {
                None => {
                    let put = create_service_put(service, &self.cfg.service_tag, SERVICE_PORT);
                    match self.api.put_service(service, &put).await {
                        Ok(_) => report.managed.insert(service.to_string()),
                        Err(err) => {
                            report.error(
                                |s| self.redact(s),
                                format!("{service}: could not create Tailscale Service: {err}"),
                            );
                            return;
                        }
                    };
                }
                Some(info) if !is_owned(&info, &self.cfg.service_tag) => {
                    // Externally managed: never mutate its definition or Serve config.
                    report.skipped.insert(service.to_string());
                    return;
                }
                Some(info) => {
                    report.managed.insert(service.to_string());
                    if let Some(put) = merge_service_put(&info, &self.cfg.service_tag, SERVICE_PORT)
                        && let Err(err) = self.api.put_service(service, &put).await
                    {
                        report.error(
                            |s| self.redact(s),
                            format!("{service}: could not update Tailscale Service: {err}"),
                        );
                    }
                }
            }
        } else {
            report.managed.insert(service.to_string());
        }

        let target = self.cfg.target();
        if local.endpoint(service, SERVICE_PORT) != Some(target.as_str()) {
            match self.cli.set_endpoint(service, SERVICE_PORT, &target).await {
                Ok(()) => {
                    report.configured.insert(service.to_string());
                }
                Err(err) => {
                    report.error(
                        |s| self.redact(s),
                        format!("{service}: could not configure Serve endpoint: {err}"),
                    );
                }
            }
        }

        if !status.advertised.contains(service) {
            match self.cli.advertise(service).await {
                Ok(()) => {
                    report.advertised.insert(service.to_string());
                }
                Err(err) => {
                    report.error(
                        |s| self.redact(s),
                        format!("{service}: could not advertise Service: {err}"),
                    );
                }
            }
        }
    }
}

/// Spawn the long-running reconciler (and optional admin-list refresher for `TailscaleAuthGate`):
/// reconciles on startup, on every route change, and periodically to heal out-of-band edits.
pub async fn run_reconciler(
    cfg: TailscaleConfig,
    auth_gate: Option<Arc<TailscaleAuthGate>>,
    mut snapshot_rx: watch::Receiver<Arc<IngressSnapshot>>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let redact = {
        let key = cfg.api_key.clone().unwrap_or_default();
        let secret = cfg.oauth_client_secret.clone();
        let id = cfg.oauth_client_id.clone();
        move |text: &str| redact_secrets(text, &[key.as_str(), secret.as_str(), id.as_str()])
    };

    let api: Arc<dyn TailscaleApi> = match ApiClient::new(&cfg) {
        Ok(api) => Arc::new(api),
        Err(err) => {
            eprintln!(
                "alakir: tailscale-ingress: disabled: {}",
                redact(&format!("could not initialize API client: {err}"))
            );
            return;
        }
    };
    let cli =
        Arc::new(CliClient::new(cfg.cli_path.clone(), cfg.cli_timeout)) as Arc<dyn TailscaleCli>;
    let mut reconciler = Reconciler::new(cfg.clone(), api.clone(), cli);

    let auth_summary = match &auth_gate {
        Some(gate) if gate.has_explicit_owners() => format!(
            "owners={:?}",
            gate.owners().iter().cloned().collect::<Vec<_>>()
        ),
        Some(_) => "admins-from-tailscale-api".to_string(),
        None => "token-only".to_string(),
    };
    eprintln!(
        "alakir: tailscale-ingress: active (routes -> {}, self={:?}, tag={}, auth={})",
        cfg.target(),
        cfg.self_service
            .as_ref()
            .map(|s| (&s.service_name, &s.target)),
        cfg.service_tag,
        auth_summary
    );

    let mut ticker = tokio::time::interval(cfg.reconcile_interval);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut last_cycle: Option<Instant> = None;
    let mut last_admin_refresh: Option<Instant> = None;

    loop {
        tokio::select! {
            biased;
            _ = shutdown_rx.changed() => break,
            _ = ticker.tick() => {}
            changed = snapshot_rx.changed() => {
                if changed.is_err() {
                    break;
                }
            }
        }

        // Refresh tailnet admin logins when no explicit owners list is configured.
        if let Some(gate) = &auth_gate
            && !gate.has_explicit_owners()
            && cfg.has_api_credentials()
            && last_admin_refresh.is_none_or(|t| t.elapsed() >= DEFAULT_ADMIN_REFRESH_INTERVAL)
        {
            match api.list_users().await {
                Ok(users) => {
                    let admins = extract_admin_logins(&users);
                    eprintln!(
                        "alakir: tailscale-auth: refreshed {} tailnet admin(s)",
                        admins.len()
                    );
                    gate.set_admins(admins);
                    last_admin_refresh = Some(Instant::now());
                }
                Err(err) => {
                    eprintln!(
                        "alakir: tailscale-auth: could not fetch tailnet admins (fail-closed): {}",
                        redact(&err.to_string())
                    );
                }
            }
        }

        // Collapse bursts of Raft route updates into at most one cycle every few seconds.
        if let Some(last) = last_cycle {
            let earliest = last + MIN_CYCLE_GAP;
            let now = Instant::now();
            if now < earliest {
                tokio::select! {
                    biased;
                    _ = shutdown_rx.changed() => break,
                    _ = tokio::time::sleep(earliest - now) => {}
                }
            }
        }
        last_cycle = Some(Instant::now());

        let route_hosts = snapshot_rx.borrow().route_hosts();
        match timeout(CYCLE_TIMEOUT, reconciler.reconcile(&route_hosts)).await {
            Ok(report) => {
                if !report.is_ok() {
                    for error in &report.errors {
                        eprintln!("alakir: tailscale-ingress: {}", redact(error));
                    }
                }
            }
            Err(_) => {
                eprintln!(
                    "alakir: tailscale-ingress: reconcile cycle exceeded {}s; retrying next interval",
                    CYCLE_TIMEOUT.as_secs()
                );
            }
        }
    }
}
