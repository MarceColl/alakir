use std::collections::BTreeMap;
use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::process::Command;

use alakir_core::diff::WgPeer;
use alakir_core::types::WgIp;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use wireguard_uapi::linux::set::{AllowedIp, Device, Peer};
use wireguard_uapi::{DeviceInterface, RouteSocket, WgSocket};

use super::WgRuntime;

/// Real Linux kernel WireGuard (`alakir0`) adapter talking directly over Generic Netlink.
pub struct KernelWgRuntime {
    iface: String,
}

impl KernelWgRuntime {
    pub fn new(iface: impl Into<String>) -> Self {
        Self {
            iface: iface.into(),
        }
    }

    fn decode_key(b64: &str) -> io::Result<[u8; 32]> {
        let bytes = STANDARD
            .decode(b64.trim())
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
        bytes
            .try_into()
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "expected 32-byte WG key"))
    }
}

impl Default for KernelWgRuntime {
    fn default() -> Self {
        Self::new("alakir0")
    }
}

impl WgRuntime for KernelWgRuntime {
    fn ensure_interface(&self, wg_ip: WgIp, listen_port: u16, privkey_b64: &str) -> io::Result<()> {
        let mut route = RouteSocket::connect().map_err(io::Error::other)?;
        // Ignore EEXIST if interface already exists.
        let _ = route.add_device(&self.iface);

        // Assign mesh IP (/16) and bring link UP.
        let ip_bin = crate::runtime::resolve_bin("ip");
        let cidr = format!("{wg_ip}/16");
        let addr_status = Command::new(&ip_bin)
            .args(["addr", "replace", &cidr, "dev", &self.iface])
            .status()?;
        if !addr_status.success() {
            return Err(io::Error::other(format!(
                "failed to assign {cidr} to {}",
                self.iface
            )));
        }
        let status = Command::new(&ip_bin)
            .args(["link", "set", "up", "dev", &self.iface])
            .status()?;
        if !status.success() {
            return Err(io::Error::other(format!(
                "failed to bring {} up",
                self.iface
            )));
        }

        let key = Self::decode_key(privkey_b64)?;
        let mut wg = WgSocket::connect().map_err(io::Error::other)?;
        let mut dev = Device::from_ifname(&self.iface);
        dev.private_key = Some(&key);
        dev.listen_port = Some(listen_port);
        wg.set_device(dev).map_err(io::Error::other)?;
        Ok(())
    }

    fn list_peers(&self) -> io::Result<BTreeMap<String, WgPeer>> {
        let mut wg = WgSocket::connect().map_err(io::Error::other)?;
        let dev = wg
            .get_device(DeviceInterface::from_name(&self.iface))
            .map_err(io::Error::other)?;

        let mut peers = BTreeMap::new();
        for p in dev.peers {
            let pubkey = STANDARD.encode(p.public_key);
            let wg_ip = p
                .allowed_ips
                .iter()
                .find_map(|ip| match ip.ipaddr {
                    IpAddr::V4(v4) => Some(WgIp(v4.octets())),
                    IpAddr::V6(_) => None,
                })
                .unwrap_or(WgIp([0, 0, 0, 0]));
            let endpoint = p.endpoint.map(|s| s.to_string()).unwrap_or_default();
            peers.insert(
                pubkey.clone(),
                WgPeer {
                    pubkey,
                    wg_ip,
                    endpoint,
                },
            );
        }
        Ok(peers)
    }

    fn upsert_peer(&self, peer: &WgPeer) -> io::Result<()> {
        let pubkey = Self::decode_key(&peer.pubkey)?;
        let endpoint: Option<SocketAddr> = peer.endpoint.parse().ok();

        let ip = IpAddr::V4(Ipv4Addr::from(peer.wg_ip.0));
        let mut wg_peer = Peer::from_public_key(&pubkey);
        wg_peer.endpoint = endpoint.as_ref();
        wg_peer.allowed_ips = vec![AllowedIp {
            ipaddr: &ip,
            cidr_mask: Some(32),
        }];
        wg_peer.persistent_keepalive_interval = Some(25);
        wg_peer
            .flags
            .push(wireguard_uapi::linux::set::WgPeerF::ReplaceAllowedIps);

        let mut dev = Device::from_ifname(&self.iface);
        dev.peers = vec![wg_peer];

        let mut wg = WgSocket::connect().map_err(io::Error::other)?;
        wg.set_device(dev).map_err(io::Error::other)?;
        Ok(())
    }

    fn remove_peer(&self, pubkey_b64: &str) -> io::Result<()> {
        let pubkey = Self::decode_key(pubkey_b64)?;
        let mut wg_peer = Peer::from_public_key(&pubkey);
        wg_peer
            .flags
            .push(wireguard_uapi::linux::set::WgPeerF::RemoveMe);

        let mut dev = Device::from_ifname(&self.iface);
        dev.peers = vec![wg_peer];

        let mut wg = WgSocket::connect().map_err(io::Error::other)?;
        wg.set_device(dev).map_err(io::Error::other)?;
        Ok(())
    }
}
