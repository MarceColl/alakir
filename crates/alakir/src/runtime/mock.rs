use std::collections::BTreeMap;
use std::io;
use std::sync::{Arc, Mutex};

use alakir_core::types::{Alloc, AllocId, AllocKind, SecretName};

use super::{BoxFuture, CiJobHandler, UnitRuntime, UnitState};

#[derive(Debug, Clone)]
pub struct MockUnit {
    pub alloc: Alloc,
    pub bind_host: String,
    pub secrets: BTreeMap<SecretName, Vec<u8>>,
    pub logs: Vec<String>,
    pub state: UnitState,
}

/// In-memory runtime for local development on macOS and localhost E2E tests.
///
/// Store paths containing `"broken"` report `UnitState::Failed` to test bad-deploy safety.
/// One-shot allocations tagged with `ALAKIR_CI_JOB` execute asynchronously via the registered
/// `CiJobHandler` so isolated CI eval/build Jobs run end-to-end under `--mock-runtime`.
#[derive(Default)]
pub struct MockRuntime {
    units: Arc<Mutex<BTreeMap<AllocId, MockUnit>>>,
    tasks: Mutex<BTreeMap<AllocId, tokio::task::JoinHandle<()>>>,
    ci_job_handler: Mutex<Option<CiJobHandler>>,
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
    fn set_ci_job_handler(&self, handler: CiJobHandler) {
        *self.ci_job_handler.lock().unwrap() = Some(handler);
    }

    fn list_units(&self) -> BoxFuture<'_, io::Result<BTreeMap<AllocId, UnitState>>> {
        Box::pin(async move {
            let guard = self.units.lock().unwrap();
            let mut out = BTreeMap::new();
            for (&id, u) in guard.iter() {
                out.insert(id, u.state.clone());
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
            let is_ci_job = alloc.spec.env.contains_key("ALAKIR_CI_JOB");
            let handler = if is_ci_job {
                self.ci_job_handler.lock().unwrap().clone()
            } else {
                None
            };
            let initial_state = if alloc.spec.store_path.0.contains("broken") {
                UnitState::Failed("mock crash (broken store path)".into())
            } else if is_ci_job && handler.is_some() {
                UnitState::Active
            } else if matches!(alloc.kind, AllocKind::OneShot { .. }) {
                UnitState::Succeeded
            } else {
                UnitState::Active
            };
            let logs = vec![format!(
                "started {} ({}) on {}:{}",
                alloc.service.0, alloc.spec.store_path.0, bind_host, alloc.port
            )];
            {
                let mut guard = self.units.lock().unwrap();
                guard.insert(
                    alloc.id,
                    MockUnit {
                        alloc: alloc.clone(),
                        bind_host: bind_host.to_string(),
                        secrets: secrets.clone(),
                        logs,
                        state: initial_state,
                    },
                );
            }
            if let Some(h) = handler {
                let units = self.units.clone();
                let alloc_owned = alloc.clone();
                let alloc_id = alloc.id;
                let jh = tokio::spawn(async move {
                    let res = h(alloc_owned).await;
                    let mut guard = units.lock().unwrap();
                    if let Some(u) = guard.get_mut(&alloc_id) {
                        match res {
                            Ok(line) => {
                                if !line.is_empty() {
                                    u.logs.push(line);
                                }
                                u.state = UnitState::Succeeded;
                            }
                            Err(err) => {
                                u.logs.push(format!("ci-job failed: {err}"));
                                u.state = UnitState::Failed(err);
                            }
                        }
                    }
                });
                if let Some(prev) = self.tasks.lock().unwrap().insert(alloc.id, jh) {
                    prev.abort();
                }
            }
            Ok(())
        })
    }

    fn stop_unit(&self, id: AllocId) -> BoxFuture<'_, io::Result<()>> {
        Box::pin(async move {
            if let Some(jh) = self.tasks.lock().unwrap().remove(&id) {
                jh.abort();
            }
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
