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
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UnitState {
    Active,
    Succeeded,
    Failed(String),
    Inactive,
}

/// Live cgroup v2 + systemd resource counters for a running allocation.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnitMetrics {
    pub pid: u32,
    pub memory_bytes: u64,
    pub memory_peak_bytes: u64,
    pub cpu_usage_ns: u64,
    pub tasks: u64,
    pub restarts: u32,
    pub started_at_ms: u64,
}

/// Live host-level OS resource counters (from `/proc` on Linux).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct HostMetrics {
    pub mem_total_bytes: u64,
    pub mem_used_bytes: u64,
    pub load_avg: [f64; 3],
    pub uptime_secs: u64,
    pub cpu_cores: u32,
}

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Async handler invoked by in-process mock runtimes for internal `ALAKIR_CI_JOB` one-shot jobs.
pub type CiJobHandler =
    std::sync::Arc<dyn Fn(Alloc) -> BoxFuture<'static, Result<String, String>> + Send + Sync>;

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

    fn probe_unit<'a>(
        &'a self,
        alloc: &'a Alloc,
        bind_host: &'a str,
    ) -> BoxFuture<'a, Result<(), String>>;

    fn read_logs(&self, id: AllocId, lines: usize) -> BoxFuture<'_, io::Result<String>>;

    fn unit_metrics(&self, _id: AllocId) -> BoxFuture<'_, io::Result<Option<UnitMetrics>>> {
        Box::pin(async { Ok(None) })
    }

    /// Optional hook for in-process mock runtimes (`--mock-runtime` / macOS E2E) to execute
    /// internal `ALAKIR_CI_JOB` allocations through the daemon's `NixCommandRunner` + CAS.
    fn set_ci_job_handler(&self, _handler: CiJobHandler) {}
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
    let (total_bytes, _) = read_meminfo_bytes()?;
    // Reserve 10% for OS / kernel.
    Some((total_bytes / (1024 * 1024)) * 9 / 10)
}

/// Collect live host memory, load average, and uptime from Linux `/proc`.
pub fn collect_host_metrics() -> HostMetrics {
    let cpu_cores = std::thread::available_parallelism()
        .map(|n| n.get() as u32)
        .unwrap_or(1);
    let (mem_total_bytes, mem_used_bytes) = read_meminfo_bytes().unwrap_or((0, 0));
    let load_avg = std::fs::read_to_string("/proc/loadavg")
        .ok()
        .and_then(|s| {
            let mut it = s.split_whitespace();
            Some([
                it.next()?.parse().ok()?,
                it.next()?.parse().ok()?,
                it.next()?.parse().ok()?,
            ])
        })
        .unwrap_or([0.0; 3]);
    let uptime_secs = std::fs::read_to_string("/proc/uptime")
        .ok()
        .and_then(|s| s.split_whitespace().next()?.parse::<f64>().ok())
        .map(|v| v as u64)
        .unwrap_or(0);
    HostMetrics {
        mem_total_bytes,
        mem_used_bytes,
        load_avg,
        uptime_secs,
        cpu_cores,
    }
}

fn read_meminfo_bytes() -> Option<(u64, u64)> {
    let meminfo = std::fs::read_to_string("/proc/meminfo").ok()?;
    let mut total_kb = None;
    let mut avail_kb = None;
    for line in meminfo.lines() {
        if let Some(rest) = line.strip_prefix("MemTotal:") {
            total_kb = rest.split_whitespace().next()?.parse::<u64>().ok();
        } else if let Some(rest) = line.strip_prefix("MemAvailable:") {
            avail_kb = rest.split_whitespace().next()?.parse::<u64>().ok();
        }
    }
    let total = total_kb? * 1024;
    let used = total.saturating_sub(avail_kb.unwrap_or(0) * 1024);
    Some((total, used))
}
