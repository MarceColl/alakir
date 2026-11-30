pub mod health;
pub mod mock;
pub mod nix;
#[cfg(target_os = "linux")]
pub mod systemd;

use std::collections::BTreeMap;
use std::future::Future;
use std::io;
use std::pin::Pin;

use alakir_core::types::{Alloc, AllocId, Resources, SecretName};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UnitState {
    Active,
    Failed(String),
    Inactive,
}

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Stateless host adapter for managing workload units (`systemd` + Nix on Linux,
/// `MockRuntime` for local/macOS testing).
pub trait UnitRuntime: Send + Sync {
    fn list_units(&self) -> BoxFuture<'_, io::Result<BTreeMap<AllocId, UnitState>>>;

    fn start_unit<'a>(
        &'a self,
        alloc: &'a Alloc,
        secrets: &'a BTreeMap<SecretName, Vec<u8>>,
        bind_host: &'a str,
    ) -> BoxFuture<'a, io::Result<()>>;

    fn stop_unit(&self, id: AllocId) -> BoxFuture<'_, io::Result<()>>;

    fn probe_unit<'a>(&'a self, alloc: &'a Alloc, bind_host: &'a str) -> BoxFuture<'a, Result<(), String>>;

    fn read_logs(&self, id: AllocId, lines: usize) -> BoxFuture<'_, io::Result<String>>;
}

pub fn unit_name(id: AllocId) -> String {
    format!("alakir-{}.service", id.0)
}

pub fn parse_unit_name(name: &str) -> Option<AllocId> {
    let rest = name.strip_prefix("alakir-")?.strip_suffix(".service")?;
    rest.parse::<u64>().ok().map(AllocId)
}

/// Resolve a system binary (`ip`, `nix`, `journalctl`) across `PATH` plus standard
/// NixOS/Linux locations so `systemd` units with a minimal `PATH` still find them.
pub fn resolve_bin(name: &str) -> std::path::PathBuf {
    let fallback_dirs = [
        "/run/current-system/sw/bin",
        "/usr/sbin",
        "/usr/bin",
        "/sbin",
        "/bin",
    ];
    if let Some(path_var) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&path_var) {
            let candidate = dir.join(name);
            if candidate.is_file() {
                return candidate;
            }
        }
    }
    for dir in fallback_dirs {
        let candidate = std::path::Path::new(dir).join(name);
        if candidate.is_file() {
            return candidate;
        }
    }
    std::path::PathBuf::from(name)
}

/// Detect host allocatable CPU & memory (90% of RAM on Linux `/proc/meminfo`).
pub fn detect_host_capacity() -> Resources {
    let cpus = std::thread::available_parallelism()
        .map(|n| n.get() as u32)
        .unwrap_or(2);
    let cpu_millicores = cpus.saturating_mul(1000);
    let memory_mb = detect_memory_mb().unwrap_or(4096);
    Resources::new(memory_mb, cpu_millicores)
}

fn detect_memory_mb() -> Option<u64> {
    let meminfo = std::fs::read_to_string("/proc/meminfo").ok()?;
    for line in meminfo.lines() {
        if let Some(rest) = line.strip_prefix("MemTotal:") {
            let kb: u64 = rest.split_whitespace().next()?.parse().ok()?;
            // Reserve 10% for OS / kernel.
            return Some((kb / 1024) * 9 / 10);
        }
    }
    None
}
