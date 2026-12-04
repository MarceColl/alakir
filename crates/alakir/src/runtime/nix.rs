use std::fs;
use std::io;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Path, PathBuf};

use alakir_core::types::{AllocId, StorePath};
use tokio::process::Command;

/// Manages Nix closure fetching from a binary cache and pinning `gcroots` symlinks
/// so `nix-collect-garbage` never deletes a live workload.
#[derive(Debug, Clone)]
pub struct NixCache {
    pub cache_url: Option<String>,
    pub cache_pubkey: Option<String>,
    pub api_token: Option<String>,
    pub gcroots_dir: PathBuf,
}

impl NixCache {
    pub fn new(cache_url: Option<String>, gcroots_dir: PathBuf) -> Self {
        Self {
            cache_url,
            cache_pubkey: None,
            api_token: None,
            gcroots_dir,
        }
    }

    pub fn with_auth(mut self, pubkey: Option<String>, api_token: Option<String>) -> Self {
        self.cache_pubkey = pubkey;
        self.api_token = api_token;
        self
    }

    pub fn gcroot_path(&self, alloc_id: AllocId) -> PathBuf {
        self.gcroots_dir.join(format!("alakir-{}", alloc_id.0))
    }

    /// Ensure `store_path` exists locally (pulling from `cache_url` + `cache.nixos.org` if absent)
    /// and pin a gcroot.
    pub async fn realise_and_pin(
        &self,
        alloc_id: AllocId,
        store_path: &StorePath,
    ) -> io::Result<()> {
        let target = Path::new(&store_path.0);
        if !target.exists() {
            let Some(cache) = &self.cache_url else {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    format!(
                        "store path {} not present locally and no binary cache configured",
                        store_path.0
                    ),
                ));
            };
            let netrc_path = std::env::temp_dir().join(format!(
                "alakir-nix-realise-{}-{}.netrc",
                std::process::id(),
                alloc_id.0
            ));
            let mut has_netrc = false;
            if let Some(tok) = &self.api_token {
                let host = cache
                    .strip_prefix("http://")
                    .or_else(|| cache.strip_prefix("https://"))
                    .unwrap_or(cache)
                    .split('/')
                    .next()
                    .unwrap_or("127.0.0.1")
                    .split(':')
                    .next()
                    .unwrap_or("127.0.0.1");
                let content = format!("machine {host} login alakir password {tok}\n");
                fs::write(&netrc_path, content.as_bytes())?;
                fs::set_permissions(&netrc_path, fs::Permissions::from_mode(0o600))?;
                has_netrc = true;
            }
            let mut args = vec![
                "--realise".to_string(),
                store_path.0.clone(),
                "--option".to_string(),
                "extra-substituters".to_string(),
                cache.clone(),
            ];
            if let Some(pk) = &self.cache_pubkey {
                args.push("--option".to_string());
                args.push("extra-trusted-public-keys".to_string());
                args.push(pk.clone());
            }
            if has_netrc {
                args.push("--option".to_string());
                args.push("netrc-file".to_string());
                args.push(netrc_path.to_string_lossy().into_owned());
            }
            let status = Command::new(super::resolve_bin("nix-store"))
                .args(&args)
                .status()
                .await;
            if has_netrc {
                let _ = fs::remove_file(&netrc_path);
            }
            let status = status?;
            if !status.success() {
                return Err(io::Error::other(format!(
                    "nix-store --realise {} (cache {cache}) failed with {status}",
                    store_path.0
                )));
            }
        }
        self.pin_gcroot(alloc_id, target)
    }

    pub fn pin_gcroot(&self, alloc_id: AllocId, target: &Path) -> io::Result<()> {
        fs::create_dir_all(&self.gcroots_dir)?;
        let dst = self.gcroot_path(alloc_id);
        let tmp = self.gcroots_dir.join(format!(".alakir-{}.tmp", alloc_id.0));
        let _ = fs::remove_file(&tmp);
        symlink(target, &tmp)?;
        fs::rename(&tmp, &dst)?;
        Ok(())
    }

    pub fn unpin_gcroot(&self, alloc_id: AllocId) -> io::Result<()> {
        match fs::remove_file(self.gcroot_path(alloc_id)) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e),
        }
    }
}
