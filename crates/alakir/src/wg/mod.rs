#[cfg(target_os = "linux")]
pub mod linux;
pub mod mock;

use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::Path;

use alakir_core::diff::WgPeer;
use alakir_core::types::WgIp;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use x25519_dalek::{PublicKey, StaticSecret};

use crate::tls::write_secret_file;

pub const DEFAULT_WG_PORT: u16 = 51820;

#[derive(Debug, Clone)]
pub struct WgKeypair {
    pub privkey_b64: String,
    pub pubkey_b64: String,
}

impl WgKeypair {
    pub fn generate() -> io::Result<Self> {
        let mut raw = [0u8; 32];
        getrandom::getrandom(&mut raw).map_err(|e| io::Error::other(e.to_string()))?;
        let secret = StaticSecret::from(raw);
        let public = PublicKey::from(&secret);
        Ok(Self {
            privkey_b64: STANDARD.encode(secret.to_bytes()),
            pubkey_b64: STANDARD.encode(public.to_bytes()),
        })
    }

    pub fn save_privkey(&self, dir: &Path) -> io::Result<()> {
        fs::create_dir_all(dir)?;
        write_secret_file(&dir.join("wg.key"), self.privkey_b64.as_bytes())
    }

    pub fn load_privkey(dir: &Path) -> io::Result<String> {
        Ok(fs::read_to_string(dir.join("wg.key"))?.trim().to_string())
    }
}

/// Stateless host adapter for the cluster WireGuard mesh (`alakir0`).
pub trait WgRuntime: Send + Sync {
    fn ensure_interface(&self, wg_ip: WgIp, listen_port: u16, privkey_b64: &str) -> io::Result<()>;
    fn list_peers(&self) -> io::Result<BTreeMap<String, WgPeer>>;
    fn upsert_peer(&self, peer: &WgPeer) -> io::Result<()>;
    fn remove_peer(&self, pubkey: &str) -> io::Result<()>;
    /// True when the WireGuard `alakir0` interface actually routes `10.100.x.y` mesh traffic
    /// (false for `MockWgRuntime`, where services/Postgres communicate over peer control hosts).
    fn is_mesh_routable(&self) -> bool {
        true
    }
}

pub use alakir_core::diff::wg_endpoint_from_control;
