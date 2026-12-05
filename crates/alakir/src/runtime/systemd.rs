use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::io;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

use alakir_core::types::{Alloc, AllocId, AllocKind, SecretName};
use tokio::process::Command;
use zbus::Connection;
use zbus::zvariant::{OwnedObjectPath, OwnedValue, Value};

use super::health::probe_health;
use super::nix::NixCache;
use super::{
    BoxFuture, UnitMetrics, UnitRuntime, UnitState, parse_unit_name, resolve_bin, unit_name,
};

type UnitTuple = (
    String,
    String,
    String,
    String,
    String,
    String,
    OwnedObjectPath,
    u32,
    String,
    OwnedObjectPath,
);

type WrittenCredentials = (Vec<(String, String)>, Option<String>);

/// Real Linux `systemd` D-Bus + Nix binary cache runtime.
///
/// Delegates cgroups v2, sandboxing (`DynamicUser`, `ProtectSystem=strict`, `PrivateTmp`),
/// secret delivery (`LoadCredential=`), restarts, and logging (`journald`) directly to PID 1.
pub struct SystemdRuntime {
    conn: Connection,
    nix: NixCache,
    creds_dir: PathBuf,
}

impl SystemdRuntime {
    pub async fn connect_system(nix: NixCache, creds_dir: PathBuf) -> io::Result<Self> {
        let conn = Connection::system()
            .await
            .map_err(|e| io::Error::other(format!("systemd D-Bus connect: {e}")))?;
        Ok(Self {
            conn,
            nix,
            creds_dir,
        })
    }

    fn alloc_creds_dir(&self, id: AllocId) -> PathBuf {
        self.creds_dir.join(format!("alakir-{}", id.0))
    }

    fn write_credentials(
        &self,
        alloc: &Alloc,
        secrets: &BTreeMap<SecretName, Vec<u8>>,
    ) -> io::Result<WrittenCredentials> {
        let eff_secret_env = alloc.spec.effective_secret_env();
        let has_files = alloc.spec.secrets.iter().any(|s| secrets.contains_key(s));
        let has_env = eff_secret_env.values().any(|s| secrets.contains_key(s));
        if !has_files && !has_env {
            return Ok((Vec::new(), None));
        }

        let dir = self.alloc_creds_dir(alloc.id);
        fs::create_dir_all(&dir)?;
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o700))?;

        let mut pairs = Vec::new();
        for name in &alloc.spec.secrets {
            if let Some(bytes) = secrets.get(name) {
                let file_path = dir.join(&name.0);
                fs::write(&file_path, bytes)?;
                fs::set_permissions(&file_path, fs::Permissions::from_mode(0o400))?;
                pairs.push((name.0.clone(), file_path.to_string_lossy().into_owned()));
            }
        }

        let env_file = if has_env {
            let mut lines = String::new();
            for (env_var, sec_name) in &eff_secret_env {
                if let Some(bytes) = secrets.get(sec_name) {
                    let val = String::from_utf8_lossy(bytes);
                    let escaped = val
                        .replace('\\', "\\\\")
                        .replace('"', "\\\"")
                        .replace('\n', "\\n");
                    lines.push_str(&format!("{env_var}=\"{escaped}\"\n"));
                }
            }
            let env_path = dir.join(".env");
            fs::write(&env_path, lines.as_bytes())?;
            fs::set_permissions(&env_path, fs::Permissions::from_mode(0o400))?;
            Some(env_path.to_string_lossy().into_owned())
        } else {
            None
        };

        Ok((pairs, env_file))
    }

    fn cleanup_credentials(&self, id: AllocId) {
        let _ = fs::remove_dir_all(self.alloc_creds_dir(id));
    }
}

impl UnitRuntime for SystemdRuntime {
    fn list_units(&self) -> BoxFuture<'_, io::Result<BTreeMap<AllocId, UnitState>>> {
        Box::pin(async move {
            let reply = self
                .conn
                .call_method(
                    Some("org.freedesktop.systemd1"),
                    "/org/freedesktop/systemd1",
                    Some("org.freedesktop.systemd1.Manager"),
                    "ListUnitsByPatterns",
                    &(Vec::<String>::new(), vec!["alakir-*.service".to_string()]),
                )
                .await
                .map_err(|e| io::Error::other(format!("ListUnitsByPatterns: {e}")))?;

            let rows: Vec<UnitTuple> = reply
                .body()
                .deserialize()
                .map_err(|e| io::Error::other(format!("deserialize ListUnits: {e}")))?;

            let mut out = BTreeMap::new();
            for (name, _desc, _load, active, sub, ..) in rows {
                let Some(id) = parse_unit_name(&name) else {
                    continue;
                };
                let state = match (active.as_str(), sub.as_str()) {
                    ("active", "exited") => UnitState::Succeeded,
                    ("active" | "activating" | "reloading", _) => UnitState::Active,
                    ("failed", _) => UnitState::Failed(format!("systemd {active}/{sub}")),
                    _ => UnitState::Inactive,
                };
                out.insert(id, state);
            }
            Ok(out)
        })
    }

    fn start_unit<'a>(
        &'a self,
        alloc: &'a Alloc,
        secrets: &'a BTreeMap<SecretName, Vec<u8>>,
        bind_host: &'a str,
    ) -> BoxFuture<'a, io::Result<()>> {
        Box::pin(async move {
            // 1. Pull Nix closure from binary cache (if specified) and pin a gcroot.
            //    Only daemon-internal CI `alakir _ci-exec` jobs may omit `store_path`;
            //    all user services/jobs MUST specify a Nix store path and relative `exec[0]`.
            let is_internal_ci = alloc.is_internal_ci();
            if !is_internal_ci && alloc.spec.store_path.0.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "service/job spec has empty store_path",
                ));
            }
            if !alloc.spec.store_path.0.is_empty() {
                self.nix
                    .realise_and_pin(alloc.id, &alloc.spec.store_path)
                    .await?;
            }

            // 2. Resolve ExecStart binary.
            //    For internal CI jobs, always execute THIS worker's own `current_exe()` so
            //    mixed-version rolling upgrades across Nix store hashes never fail with ENOENT.
            let Some(rel_bin) = alloc.spec.exec.first() else {
                let _ = self.nix.unpin_gcroot(alloc.id);
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "service spec has empty exec",
                ));
            };
            let bin_path = if is_internal_ci {
                std::env::current_exe()
                    .map(|p| p.to_string_lossy().into_owned())
                    .unwrap_or_else(|_| rel_bin.clone())
            } else if Path::new(rel_bin).is_absolute() {
                let _ = self.nix.unpin_gcroot(alloc.id);
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("absolute exec path '{rel_bin}' is not allowed for user workloads"),
                ));
            } else {
                Path::new(&alloc.spec.store_path.0)
                    .join(rel_bin)
                    .to_string_lossy()
                    .into_owned()
            };
            let mut argv = vec![bin_path.clone()];
            argv.extend(alloc.spec.exec.iter().skip(1).cloned());

            let is_oneshot = matches!(alloc.kind, AllocKind::OneShot { .. });

            // 3. Environment: PORT (services only), HOST, + user env.
            let mut env: Vec<String> = if is_oneshot {
                let mut e = vec![format!("HOST={bind_host}")];
                if !alloc.spec.env.contains_key("HOME") {
                    e.push("HOME=/tmp".into());
                }
                if !alloc.spec.env.contains_key("XDG_CACHE_HOME") {
                    e.push("XDG_CACHE_HOME=/tmp/.cache".into());
                }
                e
            } else {
                vec![format!("PORT={}", alloc.port), format!("HOST={bind_host}")]
            };
            for (k, v) in &alloc.spec.env {
                env.push(format!("{k}={v}"));
            }

            // 4. Write private LoadCredential files + 0400 EnvironmentFiles for secret_env on tmpfs.
            let (creds, env_file) = match self.write_credentials(alloc, secrets) {
                Ok(v) => v,
                Err(e) => {
                    self.cleanup_credentials(alloc.id);
                    let _ = self.nix.unpin_gcroot(alloc.id);
                    return Err(e);
                }
            };

            // 5. Build systemd transient unit properties.
            let mem_bytes = alloc.spec.resources.memory_mb.saturating_mul(1024 * 1024);
            let cpu_quota_usec = (alloc.spec.resources.cpu_millicores as u64).saturating_mul(1_000);
            let exec_start: Vec<(String, Vec<String>, bool)> = vec![(bin_path, argv, false)];

            let mut props: Vec<(&str, Value<'_>)> = vec![
                (
                    "Description",
                    Value::from(format!(
                        "Alakir {} {} (gen {}, alloc {})",
                        if is_oneshot { "job" } else { "service" },
                        alloc.service.0,
                        alloc.generation,
                        alloc.id.0
                    )),
                ),
                ("ExecStart", Value::from(exec_start)),
                ("Environment", Value::from(env)),
                ("DynamicUser", Value::from(true)),
                ("ProtectSystem", Value::from("strict")),
                ("PrivateTmp", Value::from(true)),
                ("NoNewPrivileges", Value::from(true)),
                ("MemoryAccounting", Value::from(true)),
                ("CPUAccounting", Value::from(true)),
                ("TasksAccounting", Value::from(true)),
                ("MemoryMax", Value::from(mem_bytes)),
                ("CPUQuotaPerSecUSec", Value::from(cpu_quota_usec)),
            ];
            if is_oneshot {
                props.push(("Type", Value::from("oneshot")));
                props.push(("RemainAfterExit", Value::from(true)));
                props.push(("Restart", Value::from("no")));
            } else {
                props.push(("Restart", Value::from("on-failure")));
                props.push(("RestartUSec", Value::from(1_000_000u64)));
            }
            if !creds.is_empty() {
                props.push(("LoadCredential", Value::from(creds)));
            }
            if let Some(env_path) = env_file {
                props.push(("EnvironmentFiles", Value::from(vec![(env_path, false)])));
            }

            let aux: Vec<(String, Vec<(String, Value<'_>)>)> = Vec::new();
            let uname = unit_name(alloc.id);

            if let Err(e) = self
                .conn
                .call_method(
                    Some("org.freedesktop.systemd1"),
                    "/org/freedesktop/systemd1",
                    Some("org.freedesktop.systemd1.Manager"),
                    "StartTransientUnit",
                    &(uname.as_str(), "replace", props, aux),
                )
                .await
            {
                self.cleanup_credentials(alloc.id);
                let _ = self.nix.unpin_gcroot(alloc.id);
                return Err(io::Error::other(format!(
                    "StartTransientUnit({uname}): {e}"
                )));
            }

            Ok(())
        })
    }

    fn stop_unit(&self, id: AllocId) -> BoxFuture<'_, io::Result<()>> {
        Box::pin(async move {
            let uname = unit_name(id);
            let _ = self
                .conn
                .call_method(
                    Some("org.freedesktop.systemd1"),
                    "/org/freedesktop/systemd1",
                    Some("org.freedesktop.systemd1.Manager"),
                    "StopUnit",
                    &(uname.as_str(), "replace"),
                )
                .await;
            let _ = self
                .conn
                .call_method(
                    Some("org.freedesktop.systemd1"),
                    "/org/freedesktop/systemd1",
                    Some("org.freedesktop.systemd1.Manager"),
                    "ResetFailedUnit",
                    &(uname.as_str(),),
                )
                .await;
            self.cleanup_credentials(id);
            self.nix.unpin_gcroot(id)?;
            Ok(())
        })
    }

    fn probe_unit<'a>(
        &'a self,
        alloc: &'a Alloc,
        bind_host: &'a str,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            probe_health(
                bind_host,
                alloc.port,
                alloc.spec.healthcheck.as_ref(),
                std::time::Duration::from_secs(2),
            )
            .await
        })
    }

    fn read_logs(&self, id: AllocId, lines: usize) -> BoxFuture<'_, io::Result<String>> {
        Box::pin(async move {
            let uname = unit_name(id);
            let output = Command::new(resolve_bin("journalctl"))
                .args(["-u", &uname, "-n", &lines.to_string(), "--no-pager"])
                .output()
                .await?;
            Ok(String::from_utf8_lossy(&output.stdout).into_owned())
        })
    }

    fn unit_metrics(&self, id: AllocId) -> BoxFuture<'_, io::Result<Option<UnitMetrics>>> {
        Box::pin(async move {
            let obj_path = format!("/org/freedesktop/systemd1/unit/alakir_2d{}_2eservice", id.0);
            let Ok(reply) = self
                .conn
                .call_method(
                    Some("org.freedesktop.systemd1"),
                    obj_path.as_str(),
                    Some("org.freedesktop.DBus.Properties"),
                    "GetAll",
                    &("org.freedesktop.systemd1.Service",),
                )
                .await
            else {
                return Ok(None);
            };
            let props: HashMap<String, OwnedValue> = match reply.body().deserialize() {
                Ok(m) => m,
                Err(_) => return Ok(None),
            };
            let prop_u64 = |k: &str| -> u64 {
                props
                    .get(k)
                    .and_then(|v| u64::try_from(v).ok())
                    .filter(|&n| n != u64::MAX)
                    .unwrap_or(0)
            };
            let prop_u32 = |k: &str| -> u32 {
                props
                    .get(k)
                    .and_then(|v| u32::try_from(v).ok())
                    .unwrap_or(0)
            };
            let started_at_ms = match self
                .conn
                .call_method(
                    Some("org.freedesktop.systemd1"),
                    obj_path.as_str(),
                    Some("org.freedesktop.DBus.Properties"),
                    "Get",
                    &("org.freedesktop.systemd1.Unit", "ActiveEnterTimestamp"),
                )
                .await
            {
                Ok(r) => r
                    .body()
                    .deserialize::<OwnedValue>()
                    .ok()
                    .and_then(|v| u64::try_from(&v).ok())
                    .map(|us| us / 1_000)
                    .unwrap_or(0),
                Err(_) => 0,
            };
            Ok(Some(UnitMetrics {
                pid: prop_u32("MainPID"),
                memory_bytes: prop_u64("MemoryCurrent"),
                memory_peak_bytes: prop_u64("MemoryPeak"),
                cpu_usage_ns: prop_u64("CPUUsageNSec"),
                tasks: prop_u64("TasksCurrent"),
                restarts: prop_u32("NRestarts"),
                started_at_ms,
            }))
        })
    }
}
