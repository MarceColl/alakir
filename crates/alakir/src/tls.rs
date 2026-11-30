use std::fs;
use std::io::{self, BufReader};
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::Arc;

use alakir_core::types::NodeId;
use rcgen::{
    BasicConstraints, CertificateParams, DistinguishedName, DnType, ExtendedKeyUsagePurpose, IsCa,
    KeyIdMethod, KeyPair, KeyUsagePurpose,
};
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::WebPkiClientVerifier;
use rustls::{ClientConfig, RootCertStore, ServerConfig};
use serde::{Deserialize, Serialize};

pub const PEER_SERVER_NAME: &str = "alakir-peer";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterCa {
    pub cert_pem: String,
    pub key_pem: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeCert {
    pub cert_pem: String,
    pub key_pem: String,
}

impl ClusterCa {
    /// Deterministic CA parameters so `issue_node_cert` reconstructs an issuer certificate with
    /// the exact same subject DN, serial number, and SHA-256 SubjectKeyIdentifier as `cert_pem`
    /// (rcgen 0.13 without `x509-parser` signs against a `Certificate` + `KeyPair`).
    fn ca_params() -> CertificateParams {
        let mut params = CertificateParams::default();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
        params.serial_number = Some(1u64.into());
        params.key_identifier_method = KeyIdMethod::Sha256;
        let mut dn = DistinguishedName::new();
        dn.push(DnType::CommonName, "alakir-cluster-ca");
        params.distinguished_name = dn;
        params
    }

    pub fn generate() -> io::Result<Self> {
        let params = Self::ca_params();
        let key_pair = KeyPair::generate().map_err(io::Error::other)?;
        let cert = params.self_signed(&key_pair).map_err(io::Error::other)?;
        Ok(Self {
            cert_pem: cert.pem(),
            key_pem: key_pair.serialize_pem(),
        })
    }

    pub fn issue_node_cert(&self, node_id: NodeId) -> io::Result<NodeCert> {
        let ca_key = KeyPair::from_pem(&self.key_pem).map_err(io::Error::other)?;
        // Reconstruct CA cert from deterministic `ca_params()` + `ca_key` so issuer DN and
        // AuthorityKeyIdentifier match the persisted `self.cert_pem`.
        let ca_cert = Self::ca_params()
            .self_signed(&ca_key)
            .map_err(io::Error::other)?;

        let mut leaf_params = CertificateParams::new(vec![
            PEER_SERVER_NAME.to_string(),
            format!("node-{}.alakir", node_id.0),
        ])
        .map_err(io::Error::other)?;
        leaf_params.is_ca = IsCa::NoCa;
        leaf_params.extended_key_usages = vec![
            ExtendedKeyUsagePurpose::ServerAuth,
            ExtendedKeyUsagePurpose::ClientAuth,
        ];
        let mut dn = DistinguishedName::new();
        dn.push(DnType::CommonName, format!("node-{}", node_id.0));
        leaf_params.distinguished_name = dn;

        let leaf_key = KeyPair::generate().map_err(io::Error::other)?;
        let leaf_cert = leaf_params
            .signed_by(&leaf_key, &ca_cert, &ca_key)
            .map_err(io::Error::other)?;

        Ok(NodeCert {
            cert_pem: leaf_cert.pem(),
            key_pem: leaf_key.serialize_pem(),
        })
    }

    pub fn save_to_dir(&self, dir: &Path) -> io::Result<()> {
        fs::create_dir_all(dir)?;
        fs::write(dir.join("ca.pem"), &self.cert_pem)?;
        write_secret_file(&dir.join("ca.key"), self.key_pem.as_bytes())
    }

    pub fn load_from_dir(dir: &Path) -> io::Result<Option<Self>> {
        let cert_path = dir.join("ca.pem");
        let key_path = dir.join("ca.key");
        if !cert_path.exists() || !key_path.exists() {
            return Ok(None);
        }
        Ok(Some(Self {
            cert_pem: fs::read_to_string(cert_path)?,
            key_pem: fs::read_to_string(key_path)?,
        }))
    }
}

impl NodeCert {
    pub fn save_to_dir(&self, dir: &Path) -> io::Result<()> {
        fs::create_dir_all(dir)?;
        fs::write(dir.join("node.pem"), &self.cert_pem)?;
        write_secret_file(&dir.join("node.key"), self.key_pem.as_bytes())
    }

    pub fn load_from_dir(dir: &Path) -> io::Result<Self> {
        Ok(Self {
            cert_pem: fs::read_to_string(dir.join("node.pem"))?,
            key_pem: fs::read_to_string(dir.join("node.key"))?,
        })
    }
}

pub fn save_ca_cert_only(dir: &Path, ca_pem: &str) -> io::Result<()> {
    fs::create_dir_all(dir)?;
    fs::write(dir.join("ca.pem"), ca_pem)
}

pub fn load_ca_cert(dir: &Path) -> io::Result<String> {
    fs::read_to_string(dir.join("ca.pem"))
}

pub fn build_mtls_server_config(
    ca_pem: &str,
    node_cert: &NodeCert,
) -> io::Result<Arc<ServerConfig>> {
    ensure_crypto_provider();
    let roots = parse_root_store(ca_pem)?;
    let verifier = WebPkiClientVerifier::builder(Arc::new(roots))
        .build()
        .map_err(io::Error::other)?;
    let certs = parse_certs(node_cert.cert_pem.as_bytes())?;
    let key = parse_private_key(node_cert.key_pem.as_bytes())?;

    let cfg = ServerConfig::builder()
        .with_client_cert_verifier(verifier)
        .with_single_cert(certs, key)
        .map_err(io::Error::other)?;
    Ok(Arc::new(cfg))
}

pub fn build_mtls_client_config(
    ca_pem: &str,
    node_cert: &NodeCert,
) -> io::Result<Arc<ClientConfig>> {
    ensure_crypto_provider();
    let roots = parse_root_store(ca_pem)?;
    let certs = parse_certs(node_cert.cert_pem.as_bytes())?;
    let key = parse_private_key(node_cert.key_pem.as_bytes())?;

    let cfg = ClientConfig::builder()
        .with_root_certificates(roots)
        .with_client_auth_cert(certs, key)
        .map_err(io::Error::other)?;
    Ok(Arc::new(cfg))
}

pub fn generate_join_token() -> io::Result<String> {
    let mut buf = [0u8; 32];
    getrandom::getrandom(&mut buf).map_err(|e| io::Error::other(e.to_string()))?;
    let mut hex = String::with_capacity(64);
    for b in buf {
        hex.push_str(&format!("{b:02x}"));
    }
    Ok(hex)
}

pub(crate) fn ensure_crypto_provider() {
    let _ = rustls::crypto::ring::default_provider().install_default();
}

pub(crate) fn parse_certs(pem: &[u8]) -> io::Result<Vec<CertificateDer<'static>>> {
    let mut reader = BufReader::new(pem);
    let certs: Vec<_> = rustls_pemfile::certs(&mut reader).collect::<Result<_, _>>()?;
    if certs.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "empty certificate chain",
        ));
    }
    Ok(certs)
}

pub(crate) fn parse_private_key(pem: &[u8]) -> io::Result<PrivateKeyDer<'static>> {
    let mut reader = BufReader::new(pem);
    rustls_pemfile::private_key(&mut reader)?
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "no private key in PEM"))
}

fn parse_root_store(ca_pem: &str) -> io::Result<RootCertStore> {
    let mut roots = RootCertStore::empty();
    for cert in parse_certs(ca_pem.as_bytes())? {
        roots.add(cert).map_err(io::Error::other)?;
    }
    Ok(roots)
}

pub fn write_secret_file(path: &Path, bytes: &[u8]) -> io::Result<()> {
    fs::write(path, bytes)?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o600))
}
