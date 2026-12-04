//! GitHub App integration for Alakir CI:
//! - Constant-time HMAC-SHA256 webhook verification (`X-Hub-Signature-256`)
//! - Zero-extra-dep RS256 JWT minting (`ring` + `rustls-pemfile`) from encrypted Alakir Secrets
//! - Cached GitHub App installation tokens + per-target Check Runs (`POST`/`PATCH`)
//! - Webhook dispatch for `push`, `pull_request`, and `check_run` (`rerequested` -> invalidate & retry!)

use std::collections::BTreeMap;
use std::io::{self, Cursor};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use alakir_core::ci::parse_check_external_id;
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::Request;
use hyper_rustls::{HttpsConnector, HttpsConnectorBuilder};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use ring::hmac;
use ring::rand::SystemRandom;
use ring::signature::{RSA_PKCS1_SHA256, RsaKeyPair};
use rustls_pemfile::Item;
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

use crate::ci::BoxFuture;
use crate::pg_archive::system_tls_client_config;

/// Encrypted Alakir Secret keys used by built-in CI GitHub integration.
pub const SECRET_GH_APP_ID: &str = "ci/github_app_id";
pub const SECRET_GH_APP_PRIVATE_KEY: &str = "ci/github_app_private_key";
pub const SECRET_GH_WEBHOOK_SECRET: &str = "ci/github_webhook_secret";
pub const SECRET_GH_INSTALLATION_ID: &str = "ci/github_installation_id";
pub const SECRET_GH_TOKEN: &str = "ci/github_token";

/// Decrypted cluster-level GitHub credentials snapshot (read on demand from encrypted Secrets).
#[derive(Debug, Clone, Default)]
pub struct GitHubCreds {
    pub app_id: Option<String>,
    pub private_key_pem: Option<String>,
    pub webhook_secret: Option<String>,
    pub default_installation_id: Option<u64>,
    pub pat_token: Option<String>,
}

impl GitHubCreds {
    pub fn app_creds(&self) -> Option<GitHubAppCreds> {
        Some(GitHubAppCreds {
            app_id: self.app_id.as_ref()?.trim().to_string(),
            private_key_pem: self.private_key_pem.clone()?,
        })
    }
}

#[derive(Debug, Clone)]
pub struct GitHubAppCreds {
    pub app_id: String,
    pub private_key_pem: String,
}

/// Pure parsed action from a verified GitHub webhook delivery.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GitHubWebhookAction {
    StartRun {
        repo: String,
        flake_ref: String,
        git_rev: String,
        git_ref: Option<String>,
        trigger: String,
        installation_id: Option<u64>,
    },
    RerunCheckNode {
        repo: String,
        run_id: String,
        node_id: String,
    },
    Ignored {
        reason: String,
    },
}

/// Compute `sha256=<hex>` header value for a webhook body (used for tests & tooling).
pub fn sign_github_webhook_body(secret: &[u8], body: &[u8]) -> String {
    let key = hmac::Key::new(hmac::HMAC_SHA256, secret);
    let tag = hmac::sign(&key, body);
    let mut hex = String::with_capacity(7 + tag.as_ref().len() * 2);
    hex.push_str("sha256=");
    for b in tag.as_ref() {
        hex.push_str(&format!("{b:02x}"));
    }
    hex
}

/// Constant-time verification of GitHub's `X-Hub-Signature-256` header (`sha256=<64-hex>`).
pub fn verify_github_webhook_signature(secret: &[u8], body: &[u8], signature_header: &str) -> bool {
    let Some(hex_sig) = signature_header.trim().strip_prefix("sha256=") else {
        return false;
    };
    if hex_sig.len() != 64 {
        return false;
    }
    let mut expected = [0u8; 32];
    for i in 0..32 {
        let Ok(byte) = u8::from_str_radix(&hex_sig[i * 2..i * 2 + 2], 16) else {
            return false;
        };
        expected[i] = byte;
    }
    let key = hmac::Key::new(hmac::HMAC_SHA256, secret);
    hmac::verify(&key, body, &expected).is_ok()
}

/// Parse a verified GitHub webhook payload into a pure `GitHubWebhookAction`.
pub fn parse_github_webhook(event: &str, body: &[u8]) -> io::Result<GitHubWebhookAction> {
    let v: serde_json::Value = serde_json::from_slice(body)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("webhook json: {e}")))?;

    let installation_id = v
        .get("installation")
        .and_then(|i| i.get("id"))
        .and_then(|id| id.as_u64());
    let repo = v
        .get("repository")
        .and_then(|r| r.get("full_name"))
        .and_then(|s| s.as_str())
        .map(str::to_string);

    match event {
        "ping" => Ok(GitHubWebhookAction::Ignored {
            reason: "ping".into(),
        }),
        "push" => {
            if v.get("deleted").and_then(|b| b.as_bool()).unwrap_or(false) {
                return Ok(GitHubWebhookAction::Ignored {
                    reason: "branch/tag deletion".into(),
                });
            }
            let Some(repo) = repo else {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "push payload missing repository.full_name",
                ));
            };
            let Some(after) = v.get("after").and_then(|s| s.as_str()) else {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "push payload missing after sha",
                ));
            };
            if after.is_empty() || after.chars().all(|c| c == '0') {
                return Ok(GitHubWebhookAction::Ignored {
                    reason: "zero after sha".into(),
                });
            }
            let git_ref = v.get("ref").and_then(|s| s.as_str()).map(str::to_string);
            Ok(GitHubWebhookAction::StartRun {
                flake_ref: format!("github:{repo}/{after}"),
                repo,
                git_rev: after.to_string(),
                git_ref,
                trigger: "github:push".into(),
                installation_id,
            })
        }
        "pull_request" => {
            let action = v.get("action").and_then(|s| s.as_str()).unwrap_or("");
            if !matches!(action, "opened" | "synchronize" | "reopened") {
                return Ok(GitHubWebhookAction::Ignored {
                    reason: format!("pull_request action={action}"),
                });
            }
            let Some(repo) = repo else {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "pull_request payload missing repository.full_name",
                ));
            };
            let Some(sha) = v
                .get("pull_request")
                .and_then(|p| p.get("head"))
                .and_then(|h| h.get("sha"))
                .and_then(|s| s.as_str())
            else {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "pull_request payload missing head.sha",
                ));
            };
            let pr_num = v
                .get("pull_request")
                .and_then(|p| p.get("number"))
                .and_then(|n| n.as_u64())
                .or_else(|| v.get("number").and_then(|n| n.as_u64()))
                .unwrap_or(0);
            Ok(GitHubWebhookAction::StartRun {
                flake_ref: format!("github:{repo}/{sha}"),
                repo,
                git_rev: sha.to_string(),
                git_ref: Some(format!("refs/pull/{pr_num}/head")),
                trigger: format!("github:pr#{pr_num}"),
                installation_id,
            })
        }
        "check_run" => {
            let action = v.get("action").and_then(|s| s.as_str()).unwrap_or("");
            if action != "rerequested" {
                return Ok(GitHubWebhookAction::Ignored {
                    reason: format!("check_run action={action}"),
                });
            }
            let Some(repo) = repo else {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "check_run payload missing repository.full_name",
                ));
            };
            let Some(ext_id) = v
                .get("check_run")
                .and_then(|c| c.get("external_id"))
                .and_then(|s| s.as_str())
            else {
                return Ok(GitHubWebhookAction::Ignored {
                    reason: "check_run missing external_id".into(),
                });
            };
            let Some((run_id, node_id)) = parse_check_external_id(ext_id) else {
                return Ok(GitHubWebhookAction::Ignored {
                    reason: format!("unrecognized external_id: {ext_id}"),
                });
            };
            Ok(GitHubWebhookAction::RerunCheckNode {
                repo,
                run_id: run_id.to_string(),
                node_id: node_id.to_string(),
            })
        }
        other => Ok(GitHubWebhookAction::Ignored {
            reason: format!("unsupported event={other}"),
        }),
    }
}

/// Mint a GitHub App RS256 JWT valid for 9 minutes (GitHub allows max 10 minutes).
/// Supports both PKCS#1 (`BEGIN RSA PRIVATE KEY`) and PKCS#8 (`BEGIN PRIVATE KEY`) PEM keys.
pub fn mint_github_app_jwt(
    app_id: &str,
    private_key_pem: &str,
    now_secs: u64,
) -> io::Result<String> {
    let mut cursor = Cursor::new(private_key_pem.as_bytes());
    let key_pair = loop {
        match rustls_pemfile::read_one(&mut cursor)? {
            Some(Item::Pkcs8Key(der)) => {
                break RsaKeyPair::from_pkcs8(der.secret_pkcs8_der()).map_err(|e| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("invalid PKCS#8 RSA key: {e}"),
                    )
                })?;
            }
            Some(Item::Pkcs1Key(der)) => {
                break RsaKeyPair::from_der(der.secret_pkcs1_der()).map_err(|e| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("invalid PKCS#1 RSA key: {e}"),
                    )
                })?;
            }
            Some(_) => continue,
            None => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "no RSA private key found in PEM",
                ));
            }
        }
    };

    let header = r#"{"alg":"RS256","typ":"JWT"}"#;
    let payload = serde_json::json!({
        "iat": now_secs.saturating_sub(60),
        "exp": now_secs.saturating_add(540),
        "iss": app_id.trim(),
    })
    .to_string();

    let signing_input = format!(
        "{}.{}",
        URL_SAFE_NO_PAD.encode(header.as_bytes()),
        URL_SAFE_NO_PAD.encode(payload.as_bytes())
    );
    let rng = SystemRandom::new();
    let mut sig = vec![0u8; key_pair.public().modulus_len()];
    key_pair
        .sign(&RSA_PKCS1_SHA256, &rng, signing_input.as_bytes(), &mut sig)
        .map_err(|_| io::Error::other("RS256 JWT signing failed"))?;

    Ok(format!("{signing_input}.{}", URL_SAFE_NO_PAD.encode(&sig)))
}

/// Payload for creating or updating a GitHub Check Run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckRunUpdate {
    pub name: String,
    pub head_sha: String,
    pub external_id: String,
    pub status: String,
    pub conclusion: Option<String>,
    pub title: String,
    pub summary: String,
    pub details_url: Option<String>,
}

/// Pluggable GitHub REST client (`RealGitHubClient` in production, mock in `ci_e2e`).
pub trait GitHubClient: Send + Sync + 'static {
    fn installation_token<'a>(
        &'a self,
        creds: &'a GitHubAppCreds,
        installation_id: u64,
    ) -> BoxFuture<'a, io::Result<String>>;

    fn upsert_check_run<'a>(
        &'a self,
        creds: &'a GitHubAppCreds,
        repo: &'a str,
        installation_id: u64,
        existing_check_id: Option<u64>,
        update: &'a CheckRunUpdate,
    ) -> BoxFuture<'a, io::Result<u64>>;
}

enum GhHttpClient {
    Https(Client<HttpsConnector<HttpConnector>, Full<Bytes>>),
    HttpOnly(Client<HttpConnector, Full<Bytes>>),
}

impl GhHttpClient {
    fn build() -> Self {
        let mut http = HttpConnector::new();
        http.enforce_http(false);
        if let Ok(tls_cfg) = system_tls_client_config() {
            let https = HttpsConnectorBuilder::new()
                .with_tls_config((*tls_cfg).clone())
                .https_or_http()
                .enable_http1()
                .enable_http2()
                .wrap_connector(http);
            return Self::Https(Client::builder(TokioExecutor::new()).build(https));
        }
        Self::HttpOnly(Client::builder(TokioExecutor::new()).build(http))
    }

    async fn request(
        &self,
        req: Request<Full<Bytes>>,
    ) -> Result<hyper::Response<hyper::body::Incoming>, hyper_util::client::legacy::Error> {
        match self {
            Self::Https(c) => c.request(req).await,
            Self::HttpOnly(c) => c.request(req).await,
        }
    }
}

/// Production GitHub API client using `hyper-rustls` + cached installation tokens.
pub struct RealGitHubClient {
    base_url: String,
    http: GhHttpClient,
    /// `installation_id -> (token, expires_at)` (cached for 50 minutes; GitHub TTL is 60m).
    token_cache: Arc<Mutex<BTreeMap<u64, (String, Instant)>>>,
}

impl Default for RealGitHubClient {
    fn default() -> Self {
        let base = std::env::var("ALAKIR_CI_GITHUB_API_URL")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "https://api.github.com".to_string());
        Self::new(base)
    }
}

impl RealGitHubClient {
    pub fn new(base_url: impl Into<String>) -> Self {
        Self {
            base_url: base_url.into().trim_end_matches('/').to_string(),
            http: GhHttpClient::build(),
            token_cache: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    async fn send_json(
        &self,
        method: &str,
        url: &str,
        bearer: &str,
        body: Option<Vec<u8>>,
    ) -> io::Result<(u16, Vec<u8>)> {
        let req = Request::builder()
            .method(method)
            .uri(url)
            .header("Authorization", format!("Bearer {bearer}"))
            .header("Accept", "application/vnd.github+json")
            .header("X-GitHub-Api-Version", "2022-11-28")
            .header("User-Agent", "alakir-ci")
            .header("Content-Type", "application/json")
            .body(Full::new(Bytes::from(body.unwrap_or_default())))
            .map_err(io::Error::other)?;
        let resp = tokio::time::timeout(Duration::from_secs(15), self.http.request(req))
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "github api request timed out"))?
            .map_err(io::Error::other)?;
        let status = resp.status().as_u16();
        let bytes = resp
            .into_body()
            .collect()
            .await
            .map_err(io::Error::other)?
            .to_bytes()
            .to_vec();
        Ok((status, bytes))
    }
}

impl GitHubClient for RealGitHubClient {
    fn installation_token<'a>(
        &'a self,
        creds: &'a GitHubAppCreds,
        installation_id: u64,
    ) -> BoxFuture<'a, io::Result<String>> {
        Box::pin(async move {
            {
                let guard = self.token_cache.lock().await;
                if let Some((tok, exp)) = guard.get(&installation_id)
                    && *exp > Instant::now()
                {
                    return Ok(tok.clone());
                }
            }

            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs();
            let jwt = mint_github_app_jwt(&creds.app_id, &creds.private_key_pem, now)?;
            let url = format!(
                "{}/app/installations/{installation_id}/access_tokens",
                self.base_url
            );
            let (status, body) = self
                .send_json("POST", &url, &jwt, Some(b"{}".to_vec()))
                .await?;
            if !(200..300).contains(&status) {
                return Err(io::Error::other(format!(
                    "github installation token failed (HTTP {status}): {}",
                    String::from_utf8_lossy(&body)
                )));
            }
            let val: serde_json::Value = serde_json::from_slice(&body)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            let Some(token) = val.get("token").and_then(|t| t.as_str()) else {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "github installation token response missing `token`",
                ));
            };
            let tok = token.to_string();
            self.token_cache.lock().await.insert(
                installation_id,
                (tok.clone(), Instant::now() + Duration::from_secs(50 * 60)),
            );
            Ok(tok)
        })
    }

    fn upsert_check_run<'a>(
        &'a self,
        creds: &'a GitHubAppCreds,
        repo: &'a str,
        installation_id: u64,
        existing_check_id: Option<u64>,
        update: &'a CheckRunUpdate,
    ) -> BoxFuture<'a, io::Result<u64>> {
        Box::pin(async move {
            let token = self.installation_token(creds, installation_id).await?;
            let mut payload = serde_json::json!({
                "name": update.name,
                "head_sha": update.head_sha,
                "external_id": update.external_id,
                "status": update.status,
                "output": {
                    "title": update.title,
                    "summary": update.summary,
                }
            });
            if let Some(conc) = &update.conclusion {
                payload["conclusion"] = serde_json::Value::String(conc.clone());
            }
            if let Some(url) = &update.details_url {
                payload["details_url"] = serde_json::Value::String(url.clone());
            }
            let body_bytes = serde_json::to_vec(&payload).map_err(io::Error::other)?;

            let (method, url) = match existing_check_id {
                Some(id) => (
                    "PATCH",
                    format!("{}/repos/{repo}/check-runs/{id}", self.base_url),
                ),
                None => ("POST", format!("{}/repos/{repo}/check-runs", self.base_url)),
            };
            let (status, resp_body) = self
                .send_json(method, &url, &token, Some(body_bytes))
                .await?;
            if !(200..300).contains(&status) {
                return Err(io::Error::other(format!(
                    "github check-run {method} failed (HTTP {status}): {}",
                    String::from_utf8_lossy(&resp_body)
                )));
            }
            let val: serde_json::Value = serde_json::from_slice(&resp_body)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            val.get("id").and_then(|v| v.as_u64()).ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "check-run response missing id")
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn webhook_hmac_verification_is_strict() {
        let secret = b"super-secret-webhook-key";
        let body = br#"{"zen":"keep it pure"}"#;
        let sig = sign_github_webhook_body(secret, body);
        assert!(verify_github_webhook_signature(secret, body, &sig));
        assert!(!verify_github_webhook_signature(secret, b"tampered", &sig));
        assert!(!verify_github_webhook_signature(
            b"wrong-secret",
            body,
            &sig
        ));
        assert!(!verify_github_webhook_signature(
            secret,
            body,
            "sha1=deadbeef"
        ));
        assert!(!verify_github_webhook_signature(
            secret,
            body,
            "sha256=zzzz"
        ));
    }

    #[test]
    fn parses_push_pr_and_check_run_rerequested_webhooks() {
        let push_body = serde_json::json!({
            "ref": "refs/heads/main",
            "after": "abcdef1234567890",
            "deleted": false,
            "repository": { "full_name": "kinoko-sh/kinoko-dst" },
            "installation": { "id": 9901 }
        });
        let act = parse_github_webhook("push", &serde_json::to_vec(&push_body).unwrap()).unwrap();
        assert_eq!(
            act,
            GitHubWebhookAction::StartRun {
                repo: "kinoko-sh/kinoko-dst".into(),
                flake_ref: "github:kinoko-sh/kinoko-dst/abcdef1234567890".into(),
                git_rev: "abcdef1234567890".into(),
                git_ref: Some("refs/heads/main".into()),
                trigger: "github:push".into(),
                installation_id: Some(9901),
            }
        );

        let pr_body = serde_json::json!({
            "action": "synchronize",
            "number": 42,
            "pull_request": { "number": 42, "head": { "sha": "11223344" } },
            "repository": { "full_name": "kinoko-sh/kinoko-dst" },
            "installation": { "id": 9901 }
        });
        let act =
            parse_github_webhook("pull_request", &serde_json::to_vec(&pr_body).unwrap()).unwrap();
        assert_eq!(
            act,
            GitHubWebhookAction::StartRun {
                repo: "kinoko-sh/kinoko-dst".into(),
                flake_ref: "github:kinoko-sh/kinoko-dst/11223344".into(),
                git_rev: "11223344".into(),
                git_ref: Some("refs/pull/42/head".into()),
                trigger: "github:pr#42".into(),
                installation_id: Some(9901),
            }
        );

        let rerun_body = serde_json::json!({
            "action": "rerequested",
            "repository": { "full_name": "kinoko-sh/kinoko-dst" },
            "check_run": { "external_id": "run-7|drv:abc-flaky" }
        });
        let act =
            parse_github_webhook("check_run", &serde_json::to_vec(&rerun_body).unwrap()).unwrap();
        assert_eq!(
            act,
            GitHubWebhookAction::RerunCheckNode {
                repo: "kinoko-sh/kinoko-dst".into(),
                run_id: "run-7".into(),
                node_id: "drv:abc-flaky".into(),
            }
        );
    }
}
