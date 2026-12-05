pub mod proxy;
pub mod router;
pub mod tls;

use std::sync::Arc;

use crate::ingress::tls::CertIssuer;
use crate::tailscale::TailscaleConfig;

#[derive(Clone, Default)]
pub struct IngressConfig {
    /// HTTP edge listener (e.g. `0.0.0.0:80`). Required for ACME HTTP-01 and plain HTTP.
    pub http_addr: Option<String>,
    /// HTTPS edge listener (e.g. `0.0.0.0:443`).
    pub https_addr: Option<String>,
    /// Redirect non-ACME HTTP traffic to HTTPS with 308 when HTTPS is enabled.
    pub redirect_https: bool,
    /// Optional override for backend IP (e.g. `"127.0.0.1"` in localhost tests without kernel WG).
    pub backend_host_override: Option<String>,
    /// Optional leader-side certificate issuer (self-signed or ACME HTTP-01).
    pub cert_issuer: Option<Arc<dyn CertIssuer>>,
    /// Optional Temporal gRPC HTTP/2 listener (e.g. `127.0.0.1:7233`).
    pub temporal_addr: Option<String>,
    /// Optional native Tailscale Services reconciler (opt-in edge integration).
    pub tailscale: Option<TailscaleConfig>,
}
