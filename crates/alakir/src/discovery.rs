use std::collections::BTreeMap;
use std::io;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use alakir_core::diff::{Backend, ServiceEndpoint, derive_service_map};
use alakir_core::state::ClusterState;
use alakir_core::types::{ServiceName, WgIp};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::sync::watch;

/// Configuration for the embedded `<service>.alakir` DNS server & L4 TCP VIP forwarder.
#[derive(Debug, Clone, Default)]
pub struct DiscoveryConfig {
    /// Optional UDP bind address for embedded DNS (e.g. `127.0.0.1:5353` or `10.100.0.1:53`).
    pub dns_addr: Option<String>,
    /// Enable per-service L4 TCP VIP listeners (`10.101.x.y:<internal_port>`).
    pub enable_vip_forwarder: bool,
    /// Override VIP bind IP (with ephemeral port 0) for local/macOS tests without `lo` `/32` VIPs.
    pub vip_bind_override: Option<Ipv4Addr>,
    /// Override upstream backend host (e.g. `127.0.0.1`) for mock-runtime tests.
    pub backend_host_override: Option<String>,
}

/// Atomic snapshot of cluster internal service VIPs and healthy backends.
pub struct DiscoverySnapshot {
    endpoints: BTreeMap<ServiceName, ServiceEndpoint>,
    by_lower: BTreeMap<String, ServiceName>,
    cursors: BTreeMap<ServiceName, AtomicUsize>,
}

impl DiscoverySnapshot {
    pub fn from_state(state: &ClusterState) -> Self {
        let endpoints = derive_service_map(state);
        let by_lower = endpoints
            .keys()
            .map(|n| (n.0.to_ascii_lowercase(), n.clone()))
            .collect();
        let cursors = endpoints
            .keys()
            .map(|n| (n.clone(), AtomicUsize::new(0)))
            .collect();
        Self {
            endpoints,
            by_lower,
            cursors,
        }
    }

    pub fn endpoints(&self) -> &BTreeMap<ServiceName, ServiceEndpoint> {
        &self.endpoints
    }

    /// Resolve `<service>.alakir` or `<service>.alakir.internal` (case-insensitive).
    pub fn resolve_name(&self, qname: &str) -> Option<&ServiceEndpoint> {
        let trimmed = qname.trim_end_matches('.').to_ascii_lowercase();
        let svc_lower = trimmed
            .strip_suffix(".alakir.internal")
            .or_else(|| trimmed.strip_suffix(".alakir"))?;
        if svc_lower.is_empty() || svc_lower.contains('.') {
            return None;
        }
        let canonical = self.by_lower.get(svc_lower)?;
        self.endpoints.get(canonical)
    }

    /// Round-robin pick a healthy backend for `service`.
    pub fn pick_backend(&self, service: &ServiceName) -> Option<Backend> {
        let ep = self.endpoints.get(service)?;
        if ep.backends.is_empty() {
            return None;
        }
        let idx = self
            .cursors
            .get(service)
            .map(|c| c.fetch_add(1, Ordering::Relaxed))
            .unwrap_or(0);
        Some(ep.backends[idx % ep.backends.len()].clone())
    }
}

#[derive(Debug, Clone)]
pub struct DiscoveryHandle {
    pub dns_addr: Option<SocketAddr>,
    pub bound_vips: Arc<Mutex<BTreeMap<ServiceName, SocketAddr>>>,
}

/// Spawn the embedded UDP DNS responder and/or dynamic L4 TCP VIP forwarder.
pub async fn spawn_discovery(
    cfg: &DiscoveryConfig,
    snapshot_rx: watch::Receiver<Arc<DiscoverySnapshot>>,
    shutdown_rx: watch::Receiver<bool>,
) -> io::Result<DiscoveryHandle> {
    let dns_addr = match &cfg.dns_addr {
        Some(addr) => {
            let sock = UdpSocket::bind(addr).await?;
            let local = sock.local_addr()?;
            let snap = snapshot_rx.clone();
            let mut shut = shutdown_rx.clone();
            tokio::spawn(async move {
                let mut buf = [0u8; 512];
                loop {
                    tokio::select! {
                        _ = shut.changed() => break,
                        res = sock.recv_from(&mut buf) => {
                            let Ok((n, peer)) = res else { continue };
                            let current = snap.borrow().clone();
                            if let Some(reply) = handle_dns_packet(&buf[..n], &current) {
                                let _ = sock.send_to(&reply, peer).await;
                            }
                        }
                    }
                }
            });
            Some(local)
        }
        None => None,
    };

    let bound_vips = Arc::new(Mutex::new(BTreeMap::new()));

    if cfg.enable_vip_forwarder {
        let vip_override = cfg.vip_bind_override;
        let backend_override = cfg.backend_host_override.clone();
        let bound_map = bound_vips.clone();
        let mut snap_rx = snapshot_rx;
        let mut shut_rx = shutdown_rx;
        tokio::spawn(async move {
            let mut active: BTreeMap<ServiceName, (WgIp, u16, watch::Sender<bool>)> =
                BTreeMap::new();
            reconcile_vip_listeners(
                &snap_rx,
                &mut active,
                &bound_map,
                vip_override,
                backend_override.as_deref(),
            )
            .await;
            loop {
                tokio::select! {
                    _ = shut_rx.changed() => break,
                    changed = snap_rx.changed() => {
                        if changed.is_err() {
                            break;
                        }
                        reconcile_vip_listeners(
                            &snap_rx,
                            &mut active,
                            &bound_map,
                            vip_override,
                            backend_override.as_deref(),
                        )
                        .await;
                    }
                }
            }
            for (_svc, (vip, _port, stop_tx)) in active {
                let _ = stop_tx.send(true);
                if vip_override.is_none() {
                    remove_loopback_vip(vip);
                }
            }
            bound_map.lock().unwrap().clear();
        });
    }

    Ok(DiscoveryHandle {
        dns_addr,
        bound_vips,
    })
}

async fn reconcile_vip_listeners(
    snap_rx: &watch::Receiver<Arc<DiscoverySnapshot>>,
    active: &mut BTreeMap<ServiceName, (WgIp, u16, watch::Sender<bool>)>,
    bound_map: &Arc<Mutex<BTreeMap<ServiceName, SocketAddr>>>,
    vip_override: Option<Ipv4Addr>,
    backend_override: Option<&str>,
) {
    let desired: BTreeMap<ServiceName, (WgIp, u16)> = snap_rx
        .borrow()
        .endpoints()
        .iter()
        .map(|(k, ep)| (k.clone(), (ep.vip, ep.port)))
        .collect();

    // Stop listeners for removed services or changed (vip, port).
    let to_remove: Vec<ServiceName> = active
        .iter()
        .filter(|(svc, (vip, port, _))| desired.get(*svc) != Some(&(*vip, *port)))
        .map(|(svc, _)| svc.clone())
        .collect();
    for svc in to_remove {
        if let Some((vip, _port, stop_tx)) = active.remove(&svc) {
            let _ = stop_tx.send(true);
            bound_map.lock().unwrap().remove(&svc);
            if vip_override.is_none() {
                remove_loopback_vip(vip);
            }
        }
    }

    // Start listeners for newly added services.
    for (svc, (vip, port)) in desired {
        if active.contains_key(&svc) {
            continue;
        }
        let bind_addr: SocketAddr = match vip_override {
            Some(ip) => SocketAddr::from((ip, 0)),
            None => {
                if let Err(e) = ensure_loopback_vip(vip) {
                    eprintln!("alakir: discovery vip {vip} setup failed: {e}");
                    continue;
                }
                SocketAddr::from((Ipv4Addr::from(vip.0), port))
            }
        };
        let listener = match TcpListener::bind(bind_addr).await {
            Ok(l) => l,
            Err(e) => {
                eprintln!(
                    "alakir: discovery bind {} ({bind_addr}) failed: {e}",
                    svc.0
                );
                continue;
            }
        };
        let actual_addr = match listener.local_addr() {
            Ok(a) => a,
            Err(_) => continue,
        };
        let (stop_tx, mut stop_rx) = watch::channel(false);
        let svc_name = svc.clone();
        let snap_clone = snap_rx.clone();
        let host_override = backend_override.map(str::to_string);
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = stop_rx.changed() => break,
                    accepted = listener.accept() => {
                        let Ok((mut client, _)) = accepted else { continue };
                        let snap = snap_clone.borrow().clone();
                        let Some(backend) = snap.pick_backend(&svc_name) else {
                            continue;
                        };
                        let target_host = host_override
                            .clone()
                            .unwrap_or_else(|| backend.wg_ip.to_string());
                        let target = format!("{target_host}:{}", backend.port);
                        tokio::spawn(async move {
                            if let Ok(mut upstream) = TcpStream::connect(&target).await {
                                let _ = tokio::io::copy_bidirectional(&mut client, &mut upstream).await;
                            }
                        });
                    }
                }
            }
        });
        bound_map.lock().unwrap().insert(svc.clone(), actual_addr);
        active.insert(svc, (vip, port, stop_tx));
    }
}

fn ensure_loopback_vip(vip: WgIp) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        let ip_bin = crate::runtime::resolve_bin("ip");
        let cidr = format!("{vip}/32");
        let status = std::process::Command::new(ip_bin)
            .args(["addr", "replace", &cidr, "dev", "lo"])
            .status()?;
        if !status.success() {
            return Err(io::Error::other(format!(
                "ip addr replace {cidr} dev lo failed"
            )));
        }
        Ok(())
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = vip;
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "loopback VIPs require Linux",
        ))
    }
}

fn remove_loopback_vip(vip: WgIp) {
    #[cfg(target_os = "linux")]
    {
        let ip_bin = crate::runtime::resolve_bin("ip");
        let cidr = format!("{vip}/32");
        let _ = std::process::Command::new(ip_bin)
            .args(["addr", "del", &cidr, "dev", "lo"])
            .status();
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = vip;
    }
}

/// Pure zero-dependency RFC 1035 UDP DNS query handler for `<service>.alakir`.
pub fn handle_dns_packet(query: &[u8], snap: &DiscoverySnapshot) -> Option<Vec<u8>> {
    if query.len() < 12 {
        return None;
    }
    let qdcount = u16::from_be_bytes([query[4], query[5]]);
    if qdcount == 0 {
        return None;
    }
    let (qname, qend) = decode_qname(query, 12)?;
    if qend + 4 > query.len() {
        return None;
    }
    let qtype = u16::from_be_bytes([query[qend], query[qend + 1]]);
    let qclass = u16::from_be_bytes([query[qend + 2], query[qend + 3]]);
    let question_slice = &query[12..qend + 4];

    let rd = query[2] & 0x01;
    let mut resp = Vec::with_capacity(12 + question_slice.len() + 16);
    // ID
    resp.extend_from_slice(&query[0..2]);

    let resolved = snap.resolve_name(&qname);
    let answer_vip = if qtype == 1 && qclass == 1 {
        resolved.map(|ep| ep.vip)
    } else {
        None
    };

    let (rcode, ancount): (u8, u16) = match (resolved, answer_vip) {
        (Some(_), Some(_)) => (0, 1), // NOERROR with A record
        (Some(_), None) => (0, 0),    // NOERROR NODATA (e.g. AAAA for IPv4-only VIP)
        (None, _) => (3, 0),          // NXDOMAIN
    };

    // Flags: QR=1, AA=1, RD copied; RA=0, RCODE
    resp.push(0x84 | rd);
    resp.push(rcode);
    // QDCOUNT=1, ANCOUNT, NSCOUNT=0, ARCOUNT=0
    resp.extend_from_slice(&1u16.to_be_bytes());
    resp.extend_from_slice(&ancount.to_be_bytes());
    resp.extend_from_slice(&0u16.to_be_bytes());
    resp.extend_from_slice(&0u16.to_be_bytes());
    // Echo Question section verbatim
    resp.extend_from_slice(question_slice);

    if let Some(vip) = answer_vip {
        // Answer RR: pointer to QNAME at offset 12 (0xC00C), TYPE=A(1), CLASS=IN(1), TTL=5s, RDLEN=4
        resp.extend_from_slice(&[0xC0, 0x0C]);
        resp.extend_from_slice(&1u16.to_be_bytes());
        resp.extend_from_slice(&1u16.to_be_bytes());
        resp.extend_from_slice(&5u32.to_be_bytes());
        resp.extend_from_slice(&4u16.to_be_bytes());
        resp.extend_from_slice(&vip.0);
    }

    Some(resp)
}

fn decode_qname(packet: &[u8], mut pos: usize) -> Option<(String, usize)> {
    let mut labels = Vec::new();
    loop {
        let &len = packet.get(pos)?;
        pos += 1;
        if len == 0 {
            break;
        }
        // Reject compression pointers in questions for simplicity & safety.
        if len & 0xC0 != 0 {
            return None;
        }
        let end = pos.checked_add(len as usize)?;
        let slice = packet.get(pos..end)?;
        labels.push(std::str::from_utf8(slice).ok()?);
        pos = end;
    }
    Some((labels.join("."), pos))
}
