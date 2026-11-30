use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::Path;

use alakir_core::types::{NodeId, NodeRole};
use serde::{Deserialize, Serialize};

use crate::api::JoinResponse;
use crate::crypto::SecretKey;
use crate::tls::{ClusterCa, generate_join_token, save_ca_cert_only};
use crate::wg::{DEFAULT_WG_PORT, WgKeypair};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeConfig {
    pub node_id: NodeId,
    pub role: NodeRole,
    pub api_addr: String,
    pub peer_addr: String,
    #[serde(default = "default_wg_port")]
    pub wg_port: u16,
    pub wg_pubkey: String,
    #[serde(default)]
    pub join_token: Option<String>,
    /// Optional bearer token protecting `/v1/*` HTTP API and `/ui`.
    #[serde(default)]
    pub api_token: Option<String>,
    pub binary_cache: Option<String>,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    pub initial_voters: Vec<NodeId>,
    #[serde(default)]
    pub initial_learners: Vec<NodeId>,
    #[serde(default)]
    pub initial_peers: BTreeMap<NodeId, String>,
}

fn default_wg_port() -> u16 {
    DEFAULT_WG_PORT
}

impl NodeConfig {
    /// Bootstrap a new cluster's first node (creates Root CA, leaf cert, WG keypair, join token).
    pub fn init_cluster(
        data_dir: &Path,
        api_addr: String,
        peer_addr: String,
        binary_cache: Option<String>,
        labels: BTreeMap<String, String>,
    ) -> io::Result<Self> {
        fs::create_dir_all(data_dir)?;
        let node_json = data_dir.join("node.json");
        if node_json.exists() {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!("node already initialized at {}", node_json.display()),
            ));
        }

        let ca = ClusterCa::generate()?;
        let cert = ca.issue_node_cert(NodeId(1))?;
        let wg = WgKeypair::generate()?;
        let secret_key = SecretKey::generate()?;
        let join_token = generate_join_token()?;
        let api_token = generate_join_token()?;

        ca.save_to_dir(data_dir)?;
        cert.save_to_dir(data_dir)?;
        wg.save_privkey(data_dir)?;
        secret_key.save_to_dir(data_dir)?;

        let cfg = Self {
            node_id: NodeId(1),
            role: NodeRole::Voter,
            api_addr,
            peer_addr,
            wg_port: DEFAULT_WG_PORT,
            wg_pubkey: wg.pubkey_b64,
            join_token: Some(join_token),
            api_token: Some(api_token),
            binary_cache,
            labels,
            initial_voters: vec![NodeId(1)],
            initial_learners: Vec::new(),
            initial_peers: BTreeMap::new(),
        };
        cfg.save(data_dir)?;
        Ok(cfg)
    }

    /// Persist material received from `POST /v1/join` for a joining voter or worker.
    pub fn save_joined(
        data_dir: &Path,
        joined: &JoinResponse,
        wg: &WgKeypair,
        cfg: &Self,
    ) -> io::Result<()> {
        fs::create_dir_all(data_dir)?;
        if let Some(key) = &joined.ca_key {
            ClusterCa {
                cert_pem: joined.ca_pem.clone(),
                key_pem: key.clone(),
            }
            .save_to_dir(data_dir)?;
        } else {
            save_ca_cert_only(data_dir, &joined.ca_pem)?;
        }
        joined.node_cert.save_to_dir(data_dir)?;
        wg.save_privkey(data_dir)?;
        SecretKey::from_b64(&joined.secrets_key_b64)?.save_to_dir(data_dir)?;
        cfg.save(data_dir)
    }

    pub fn save(&self, data_dir: &Path) -> io::Result<()> {
        fs::create_dir_all(data_dir)?;
        let bytes = serde_json::to_vec_pretty(self).map_err(io::Error::other)?;
        fs::write(data_dir.join("node.json"), bytes)
    }

    pub fn load(data_dir: &Path) -> io::Result<Self> {
        let bytes = fs::read(data_dir.join("node.json"))?;
        serde_json::from_slice(&bytes).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
    }
}
