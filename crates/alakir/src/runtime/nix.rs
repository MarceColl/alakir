use std::fs;
use std::io;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};

use alakir_core::types::{AllocId, StorePath};
use tokio::process::Command;

/// Manages Nix closure fetching from a binary cache and pinning `gcroots` symlinks
/// so `nix-collect-garbage` never deletes a live workload.
#[derive(Debug, Clone)]
pub struct NixCache {
    pub cache_url: Option<String>,
    pub gcroots_dir: PathBuf,
}

impl NixCache {
    pub fn new(cache_url: Option<String>, gcroots_dir: PathBuf) -> Self {
        Self {
            cache_url,
            gcroots_dir,
        }
    }

    pub fn gcroot_path(&self, alloc_id: AllocId) -> PathBuf {
        self.gcroots_dir.join(format!("alakir-{}", alloc_id.0))
    }

    /// Ensure `store_path` exists locally (pulling from `cache_url` if absent) and pin a gcroot.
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
            let status = Command::new(super::resolve_bin("nix"))
                .args(["copy", "--from", cache, &store_path.0])
                .status()
                .await?;
            if !status.success() {
                return Err(io::Error::other(format!(
                    "nix copy --from {cache} {} failed with {status}",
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
