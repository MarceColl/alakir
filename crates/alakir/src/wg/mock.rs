use std::collections::BTreeMap;
use std::io;
use std::sync::Mutex;

use alakir_core::diff::WgPeer;
use alakir_core::types::WgIp;

use super::WgRuntime;

#[derive(Debug, Clone, Default)]
pub struct MockWgState {
    pub wg_ip: Option<WgIp>,
    pub listen_port: Option<u16>,
    pub peers: BTreeMap<String, WgPeer>,
}

/// In-memory WireGuard runtime for macOS dev and localhost multi-node E2E tests.
#[derive(Default)]
pub struct MockWgRuntime {
    state: Mutex<MockWgState>,
}

impl MockWgRuntime {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn snapshot(&self) -> MockWgState {
        self.state.lock().unwrap().clone()
    }
}

impl WgRuntime for MockWgRuntime {
    fn ensure_interface(
        &self,
        wg_ip: WgIp,
        listen_port: u16,
        _privkey_b64: &str,
    ) -> io::Result<()> {
        let mut guard = self.state.lock().unwrap();
        guard.wg_ip = Some(wg_ip);
        guard.listen_port = Some(listen_port);
        Ok(())
    }

    fn list_peers(&self) -> io::Result<BTreeMap<String, WgPeer>> {
        Ok(self.state.lock().unwrap().peers.clone())
    }

    fn upsert_peer(&self, peer: &WgPeer) -> io::Result<()> {
        self.state
            .lock()
            .unwrap()
            .peers
            .insert(peer.pubkey.clone(), peer.clone());
        Ok(())
    }

    fn remove_peer(&self, pubkey: &str) -> io::Result<()> {
        self.state.lock().unwrap().peers.remove(pubkey);
        Ok(())
    }

    fn is_mesh_routable(&self) -> bool {
        false
    }
}
