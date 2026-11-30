use std::collections::BTreeMap;
use std::io;
use std::sync::Mutex;

use alakir_core::types::{Alloc, AllocId, AllocKind, SecretName};

use super::{BoxFuture, UnitRuntime, UnitState};

#[derive(Debug, Clone)]
pub struct MockUnit {
    pub alloc: Alloc,
    pub bind_host: String,
    pub secrets: BTreeMap<SecretName, Vec<u8>>,
    pub logs: Vec<String>,
}

/// In-memory runtime for local development on macOS and localhost E2E tests.
///
/// Store paths containing `"broken"` report `UnitState::Failed` to test bad-deploy safety.
#[derive(Default)]
pub struct MockRuntime {
    units: Mutex<BTreeMap<AllocId, MockUnit>>,
}

impl MockRuntime {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn snapshot(&self) -> BTreeMap<AllocId, MockUnit> {
        self.units.lock().unwrap().clone()
    }
}

impl UnitRuntime for MockRuntime {
    fn list_units(&self) -> BoxFuture<'_, io::Result<BTreeMap<AllocId, UnitState>>> {
        Box::pin(async move {
            let guard = self.units.lock().unwrap();
            let mut out = BTreeMap::new();
            for (&id, u) in guard.iter() {
                let st = if u.alloc.spec.store_path.0.contains("broken") {
                    UnitState::Failed("mock crash (broken store path)".into())
                } else if matches!(u.alloc.kind, AllocKind::OneShot { .. }) {
                    UnitState::Succeeded
                } else {
                    UnitState::Active
                };
                out.insert(id, st);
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
            let mut guard = self.units.lock().unwrap();
            let logs = vec![format!(
                "started {} ({}) on {}:{}",
                alloc.service.0, alloc.spec.store_path.0, bind_host, alloc.port
            )];
            guard.insert(
                alloc.id,
                MockUnit {
                    alloc: alloc.clone(),
                    bind_host: bind_host.to_string(),
                    secrets: secrets.clone(),
                    logs,
                },
            );
            Ok(())
        })
    }

    fn stop_unit(&self, id: AllocId) -> BoxFuture<'_, io::Result<()>> {
        Box::pin(async move {
            self.units.lock().unwrap().remove(&id);
            Ok(())
        })
    }

    fn probe_unit<'a>(
        &'a self,
        alloc: &'a Alloc,
        _bind_host: &'a str,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            if alloc.spec.store_path.0.contains("broken") {
                Err("mock unhealthy (broken store path)".into())
            } else {
                Ok(())
            }
        })
    }

    fn read_logs(&self, id: AllocId, lines: usize) -> BoxFuture<'_, io::Result<String>> {
        Box::pin(async move {
            let guard = self.units.lock().unwrap();
            let Some(unit) = guard.get(&id) else {
                return Ok(String::new());
            };
            let start = unit.logs.len().saturating_sub(lines);
            Ok(unit.logs[start..].join("\n"))
        })
    }
}
