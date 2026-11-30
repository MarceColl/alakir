use std::collections::BTreeMap;
use std::future::Future;
use std::io::{self, BufReader};
use std::pin::Pin;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use alakir_core::state::Command;
use alakir_core::types::{Domain, TlsCert};
use instant_acme::{
    Account, AuthorizationStatus, ChallengeType, Identifier, LetsEncrypt, NewAccount, NewOrder,
    OrderStatus,
};
use rcgen::{CertificateParams, DistinguishedName, DnType, KeyPair};
use rustls::ServerConfig;
use rustls::crypto::ring::sign::any_supported_type;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::{ClientHello, ResolvesServerCert};
use rustls::sign::CertifiedKey;
use tokio::sync::mpsc;

pub const DEFAULT_RENEW_BEFORE_MS: u64 = 30 * 24 * 60 * 60 * 1000; // 30 days
const CERT_VALIDITY_MS: u64 = 90 * 24 * 60 * 60 * 1000; // 90 days

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Dynamic SNI certificate resolver fed directly from Raft `ClusterState.certs`.
///
/// Updates atomically with zero daemon restart whenever Raft replicates a new `TlsCert`.
#[derive(Debug, Default)]
pub struct ClusterCertResolver {
    certs: RwLock<BTreeMap<String, Arc<CertifiedKey>>>,
}

impl ClusterCertResolver {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn sync_from_state(&self, state_certs: &BTreeMap<Domain, TlsCert>) {
        let mut parsed = BTreeMap::new();
        for (domain, tls_cert) in state_certs {
            if let Ok(ck) = parse_certified_key(&tls_cert.cert_pem, &tls_cert.key_encrypted) {
                parsed.insert(domain.0.to_ascii_lowercase(), Arc::new(ck));
            }
        }
        *self.certs.write().unwrap() = parsed;
    }

    pub fn has_cert(&self, domain: &str) -> bool {
        self.certs
            .read()
            .unwrap()
            .contains_key(&domain.to_ascii_lowercase())
    }
}

impl ResolvesServerCert for ClusterCertResolver {
    fn resolve(&self, client_hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        let sni = client_hello.server_name()?.to_ascii_lowercase();
        self.certs.read().unwrap().get(&sni).cloned()
    }
}

pub fn build_ingress_tls_config(resolver: Arc<ClusterCertResolver>) -> Arc<ServerConfig> {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let mut cfg = ServerConfig::builder()
        .with_no_client_auth()
        .with_cert_resolver(resolver);
    cfg.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Arc::new(cfg)
}

fn parse_certified_key(cert_pem: &[u8], key_pem: &[u8]) -> io::Result<CertifiedKey> {
    let mut cert_reader = BufReader::new(cert_pem);
    let chain: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut cert_reader)
        .collect::<Result<_, _>>()?;
    if chain.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "empty certificate chain",
        ));
    }

    let mut key_reader = BufReader::new(key_pem);
    let key: PrivateKeyDer<'static> = rustls_pemfile::private_key(&mut key_reader)?
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing private key"))?;

    let signing_key = any_supported_type(&key)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
    Ok(CertifiedKey::new(chain, signing_key))
}

/// Pluggable certificate issuer run ONLY on the Raft leader.
pub trait CertIssuer: Send + Sync {
    fn issue<'a>(
        &'a self,
        domain: &'a Domain,
        now_ms: u64,
        raft_tx: mpsc::Sender<Command>,
    ) -> BoxFuture<'a, io::Result<TlsCert>>;
}

/// Zero-network self-signed issuer (for `.local`/homelab domains and E2E testing).
#[derive(Debug, Default)]
pub struct SelfSignedIssuer;

impl CertIssuer for SelfSignedIssuer {
    fn issue<'a>(
        &'a self,
        domain: &'a Domain,
        now_ms: u64,
        _raft_tx: mpsc::Sender<Command>,
    ) -> BoxFuture<'a, io::Result<TlsCert>> {
        Box::pin(async move {
            let mut params = CertificateParams::new(vec![domain.0.clone()])
                .map_err(io::Error::other)?;
            let mut dn = DistinguishedName::new();
            dn.push(DnType::CommonName, domain.0.clone());
            params.distinguished_name = dn;
            let key = KeyPair::generate().map_err(io::Error::other)?;
            let cert = params.self_signed(&key).map_err(io::Error::other)?;
            Ok(TlsCert {
                domain: Domain(domain.0.to_ascii_lowercase()),
                cert_pem: cert.pem().into_bytes(),
                key_encrypted: key.serialize_pem().into_bytes(),
                expires_at_ms: now_ms.saturating_add(CERT_VALIDITY_MS),
            })
        })
    }
}

/// Real ACME HTTP-01 certificate issuer backed by `instant-acme` (Let's Encrypt prod/staging).
///
/// Publishes HTTP-01 challenge tokens into Raft (`Command::SetAcmeChallenge`) so *any* edge node
/// in the cluster can answer `/.well-known/acme-challenge/<token>` from local memory.
pub struct AcmeHttp01Issuer {
    pub email: String,
    pub directory_url: String,
}

impl AcmeHttp01Issuer {
    pub fn lets_encrypt(email: String, staging: bool) -> Self {
        let directory_url = if staging {
            LetsEncrypt::Staging.url().to_string()
        } else {
            LetsEncrypt::Production.url().to_string()
        };
        Self {
            email,
            directory_url,
        }
    }
}

impl CertIssuer for AcmeHttp01Issuer {
    fn issue<'a>(
        &'a self,
        domain: &'a Domain,
        now_ms: u64,
        raft_tx: mpsc::Sender<Command>,
    ) -> BoxFuture<'a, io::Result<TlsCert>> {
        Box::pin(async move {
            let contact = format!("mailto:{}", self.email);
            let (account, _creds) = Account::create(
                &NewAccount {
                    contact: &[&contact],
                    terms_of_service_agreed: true,
                    only_return_existing: false,
                },
                &self.directory_url,
                None,
            )
            .await
            .map_err(|e| io::Error::other(format!("acme account create: {e}")))?;

            let mut order = account
                .new_order(&NewOrder {
                    identifiers: &[Identifier::Dns(domain.0.clone())],
                })
                .await
                .map_err(|e| io::Error::other(format!("acme new_order: {e}")))?;

            let auths = order
                .authorizations()
                .await
                .map_err(|e| io::Error::other(format!("acme authorizations: {e}")))?;

            let mut active_tokens = Vec::new();
            for auth in &auths {
                if auth.status == AuthorizationStatus::Valid {
                    continue;
                }
                let challenge = auth
                    .challenges
                    .iter()
                    .find(|c| c.r#type == ChallengeType::Http01)
                    .ok_or_else(|| io::Error::other("acme: no http-01 challenge offered"))?;

                let token = challenge.token.clone();
                let key_auth = order.key_authorization(challenge).as_str().to_string();
                let _ = raft_tx
                    .send(Command::SetAcmeChallenge {
                        token: token.clone(),
                        key_auth,
                    })
                    .await;
                active_tokens.push(token);

                // Give Raft a brief moment to replicate the challenge token across edge nodes.
                tokio::time::sleep(Duration::from_millis(300)).await;
                order
                    .set_challenge_ready(&challenge.url)
                    .await
                    .map_err(|e| io::Error::other(format!("acme set_challenge_ready: {e}")))?;
            }

            // Poll order until Ready or Invalid.
            let mut ready = false;
            for _ in 0..30 {
                tokio::time::sleep(Duration::from_secs(2)).await;
                let state = order
                    .refresh()
                    .await
                    .map_err(|e| io::Error::other(format!("acme refresh: {e}")))?;
                match state.status {
                    OrderStatus::Ready | OrderStatus::Valid => {
                        ready = true;
                        break;
                    }
                    OrderStatus::Invalid => {
                        for tok in &active_tokens {
                            let _ = raft_tx
                                .send(Command::ClearAcmeChallenge { token: tok.clone() })
                                .await;
                        }
                        return Err(io::Error::other(format!(
                            "acme order for {} became invalid",
                            domain.0
                        )));
                    }
                    _ => {}
                }
            }

            for tok in &active_tokens {
                let _ = raft_tx
                    .send(Command::ClearAcmeChallenge { token: tok.clone() })
                    .await;
            }
            if !ready {
                return Err(io::Error::other(format!(
                    "acme order for {} timed out",
                    domain.0
                )));
            }

            let mut params = CertificateParams::new(vec![domain.0.clone()])
                .map_err(io::Error::other)?;
            params.distinguished_name = DistinguishedName::new();
            let key = KeyPair::generate().map_err(io::Error::other)?;
            let csr = params.serialize_request(&key).map_err(io::Error::other)?;

            order
                .finalize(csr.der())
                .await
                .map_err(|e| io::Error::other(format!("acme finalize: {e}")))?;

            let mut cert_pem = None;
            for _ in 0..15 {
                if let Some(pem) = order
                    .certificate()
                    .await
                    .map_err(|e| io::Error::other(format!("acme certificate: {e}")))?
                {
                    cert_pem = Some(pem);
                    break;
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            let cert_pem = cert_pem.ok_or_else(|| io::Error::other("acme cert download timeout"))?;

            Ok(TlsCert {
                domain: Domain(domain.0.to_ascii_lowercase()),
                cert_pem: cert_pem.into_bytes(),
                key_encrypted: key.serialize_pem().into_bytes(),
                expires_at_ms: now_ms.saturating_add(CERT_VALIDITY_MS),
            })
        })
    }
}
