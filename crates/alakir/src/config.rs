use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::Path;

use alakir_core::types::{NodeId, NodeRole};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeConfig {
    pub node_id: NodeId,
    pub role: NodeRole,
    pub api_addr: String,
    pub wg_pubkey: String,
    pub binary_cache: Option<String>,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    pub initial_voters: Vec<NodeId>,
}

impl NodeConfig {
    pub fn single_node(
        api_addr: String,
        binary_cache: Option<String>,
        labels: BTreeMap<String, String>,
    ) -> Self {
        Self {
            node_id: NodeId(1),
            role: NodeRole::Voter,
            api_addr,
            wg_pubkey: "node-1-placeholder-key".into(),
            binary_cache,
            labels,
            initial_voters: vec![NodeId(1)],
        }
    }

    pub fn save_new(&self, data_dir: &Path) -> io::Result<()> {
        fs::create_dir_all(data_dir)?;
        let path = data_dir.join("node.json");
        if path.exists() {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!("node already initialized at {}", path.display()),
            ));
        }
        let bytes = serde_json::to_vec_pretty(self).map_err(io::Error::other)?;
        fs::write(&path, bytes)
    }

    pub fn load(data_dir: &Path) -> io::Result<Self> {
        let path = data_dir.join("node.json");
        let bytes = fs::read(&path)?;
        serde_json::from_slice(&bytes).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
    }
}
