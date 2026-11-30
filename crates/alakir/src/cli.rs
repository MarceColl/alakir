use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use alakir_core::engine::EngineConfig;
use alakir_core::types::{ServiceName, ServiceSpec};
use clap::{Parser, Subcommand};
use tokio::process::Command as TokioCommand;

use crate::config::NodeConfig;
use crate::daemon::{LogsResponse, RollbackRequest, SetSecretRequest, StateResponse, spawn_daemon};
use crate::http::http_request;
use crate::runtime::UnitRuntime;
use crate::runtime::mock::MockRuntime;

#[derive(Parser, Debug)]
#[command(name = "alakir", about = "Tiny Nix + systemd orchestrator")]
pub struct Cli {
    #[command(subcommand)]
    pub command: Commands,
}

#[derive(Subcommand, Debug)]
pub enum Commands {
    /// Bootstrap a new single-node cluster in `--data-dir`.
    Init {
        #[arg(long, default_value = "/var/lib/alakir")]
        data_dir: PathBuf,
        #[arg(long, default_value = "127.0.0.1:7400")]
        addr: String,
        #[arg(long)]
        cache: Option<String>,
        /// Node labels as `key=value` (repeatable).
        #[arg(long = "label")]
        labels: Vec<String>,
    },
    /// Run the Alakir node daemon.
    Daemon {
        #[arg(long, default_value = "/var/lib/alakir")]
        data_dir: PathBuf,
        /// Use in-memory mock runtime instead of systemd (for local dev / macOS).
        #[arg(long)]
        mock_runtime: bool,
    },
    /// Deploy a service from a JSON spec file or Nix flake attribute (e.g. `.#alakir.api`).
    Deploy {
        /// Path to JSON file or Nix flake installable evaluating to a ServiceSpec.
        target: String,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
        /// Binary cache URL to push the Nix closure to before deploying.
        #[arg(long)]
        cache: Option<String>,
    },
    /// Show cluster nodes, services, allocations, and routes.
    Status {
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
        #[arg(long)]
        json: bool,
    },
    /// Roll a service back to a previous generation.
    Rollback {
        service: String,
        #[arg(long = "gen")]
        generation: Option<u64>,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
    /// Delete a service and drain its allocations.
    Delete {
        service: String,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
    /// Manage cluster secrets delivered via systemd LoadCredential=.
    Secret {
        #[command(subcommand)]
        action: SecretAction,
    },
    /// Read recent logs for a service.
    Logs {
        service: String,
        #[arg(long, default_value_t = 100)]
        lines: usize,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
    /// Drain workloads off a node.
    Drain {
        node_id: u64,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
    /// Mark a drained node Ready again.
    Undrain {
        node_id: u64,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
}

#[derive(Subcommand, Debug)]
pub enum SecretAction {
    Set {
        name: String,
        value: String,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
    Delete {
        name: String,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
    },
}

pub async fn run(cli: Cli) -> io::Result<()> {
    match cli.command {
        Commands::Init {
            data_dir,
            addr,
            cache,
            labels,
        } => {
            let label_map = parse_labels(&labels)?;
            let cfg = NodeConfig::single_node(addr, cache, label_map);
            cfg.save_new(&data_dir)?;
            println!(
                "Initialized node {} at {} (api: {})",
                cfg.node_id.0,
                data_dir.display(),
                cfg.api_addr
            );
            Ok(())
        }
        Commands::Daemon {
            data_dir,
            mock_runtime,
        } => {
            let cfg = NodeConfig::load(&data_dir)?;
            let runtime = build_runtime(&data_dir, &cfg, mock_runtime).await?;
            let handle = spawn_daemon(&data_dir, runtime, EngineConfig::default()).await?;
            println!("alakir daemon listening on {}", handle.api_addr);
            tokio::signal::ctrl_c().await?;
            println!("shutting down...");
            handle.shutdown().await
        }
        Commands::Deploy { target, api, cache } => {
            let spec = load_or_eval_spec(&target, cache.as_deref()).await?;
            let body = serde_json::to_vec(&spec).map_err(io::Error::other)?;
            let resp = http_request(&api, "POST", "/v1/deploy", Some(&body)).await?;
            check_ok(&resp)?;
            println!(
                "Deployed {} ({}, replicas={})",
                spec.name.0, spec.store_path.0, spec.replicas
            );
            Ok(())
        }
        Commands::Status { api, json } => {
            let resp = http_request(&api, "GET", "/v1/state", None).await?;
            check_ok(&resp)?;
            if json {
                println!("{}", String::from_utf8_lossy(&resp.body));
                return Ok(());
            }
            let st: StateResponse =
                serde_json::from_slice(&resp.body).map_err(io::Error::other)?;
            print_status(&st);
            Ok(())
        }
        Commands::Rollback {
            service,
            generation,
            api,
        } => {
            let body = serde_json::to_vec(&RollbackRequest {
                name: ServiceName(service.clone()),
                target_generation: generation,
            })
            .map_err(io::Error::other)?;
            let resp = http_request(&api, "POST", "/v1/rollback", Some(&body)).await?;
            check_ok(&resp)?;
            println!("Rolled back {service}");
            Ok(())
        }
        Commands::Delete { service, api } => {
            let resp =
                http_request(&api, "DELETE", &format!("/v1/services/{service}"), None).await?;
            check_ok(&resp)?;
            println!("Deleted {service}");
            Ok(())
        }
        Commands::Secret { action } => match action {
            SecretAction::Set { name, value, api } => {
                let body = serde_json::to_vec(&SetSecretRequest {
                    value: value.into_bytes(),
                })
                .map_err(io::Error::other)?;
                let resp =
                    http_request(&api, "PUT", &format!("/v1/secrets/{name}"), Some(&body)).await?;
                check_ok(&resp)?;
                println!("Set secret {name}");
                Ok(())
            }
            SecretAction::Delete { name, api } => {
                let resp =
                    http_request(&api, "DELETE", &format!("/v1/secrets/{name}"), None).await?;
                check_ok(&resp)?;
                println!("Deleted secret {name}");
                Ok(())
            }
        },
        Commands::Logs {
            service,
            lines,
            api,
        } => {
            let resp = http_request(
                &api,
                "GET",
                &format!("/v1/logs/{service}?lines={lines}"),
                None,
            )
            .await?;
            check_ok(&resp)?;
            let parsed: LogsResponse =
                serde_json::from_slice(&resp.body).map_err(io::Error::other)?;
            for (alloc_id, text) in parsed.logs {
                println!("=== alloc {} ===\n{}", alloc_id.0, text);
            }
            Ok(())
        }
        Commands::Drain { node_id, api } => {
            let resp =
                http_request(&api, "POST", &format!("/v1/nodes/{node_id}/drain"), None).await?;
            check_ok(&resp)?;
            println!("Draining node {node_id}");
            Ok(())
        }
        Commands::Undrain { node_id, api } => {
            let resp =
                http_request(&api, "POST", &format!("/v1/nodes/{node_id}/undrain"), None).await?;
            check_ok(&resp)?;
            println!("Node {node_id} marked Ready");
            Ok(())
        }
    }
}

async fn build_runtime(
    data_dir: &Path,
    cfg: &NodeConfig,
    mock_runtime: bool,
) -> io::Result<Arc<dyn UnitRuntime>> {
    if mock_runtime {
        return Ok(Arc::new(MockRuntime::new()));
    }
    #[cfg(target_os = "linux")]
    {
        let nix = crate::runtime::nix::NixCache::new(
            cfg.binary_cache.clone(),
            data_dir.join("gcroots"),
        );
        let rt = crate::runtime::systemd::SystemdRuntime::connect_system(
            nix,
            data_dir.join("creds"),
        )
        .await?;
        Ok(Arc::new(rt))
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (data_dir, cfg);
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "systemd runtime requires Linux (pass --mock-runtime on macOS)",
        ))
    }
}

async fn load_or_eval_spec(target: &str, cache: Option<&str>) -> io::Result<ServiceSpec> {
    let as_path = Path::new(target);
    if as_path.exists() {
        let bytes = std::fs::read(as_path)?;
        return serde_json::from_slice(&bytes)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e));
    }

    // Evaluate Nix flake attribute directly to JSON ServiceSpec!
    let eval = TokioCommand::new("nix")
        .args(["eval", "--json", target])
        .output()
        .await?;
    if !eval.status.success() {
        return Err(io::Error::other(format!(
            "nix eval --json {target} failed: {}",
            String::from_utf8_lossy(&eval.stderr)
        )));
    }
    let spec: ServiceSpec = serde_json::from_slice(&eval.stdout)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;

    // Realise store path locally and push to binary cache if requested.
    let build = TokioCommand::new("nix")
        .args(["build", "--no-link", &spec.store_path.0])
        .status()
        .await?;
    if !build.success() {
        return Err(io::Error::other(format!(
            "nix build {} failed",
            spec.store_path.0
        )));
    }
    if let Some(cache_url) = cache {
        let copy = TokioCommand::new("nix")
            .args(["copy", "--to", cache_url, &spec.store_path.0])
            .status()
            .await?;
        if !copy.success() {
            return Err(io::Error::other(format!(
                "nix copy --to {cache_url} {} failed",
                spec.store_path.0
            )));
        }
    }

    Ok(spec)
}

fn parse_labels(raw: &[String]) -> io::Result<BTreeMap<String, String>> {
    let mut map = BTreeMap::new();
    for item in raw {
        let Some((k, v)) = item.split_once('=') else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("invalid label '{item}', expected key=value"),
            ));
        };
        map.insert(k.to_string(), v.to_string());
    }
    Ok(map)
}

fn check_ok(resp: &crate::http::HttpResponse) -> io::Result<()> {
    if (200..300).contains(&resp.status) {
        Ok(())
    } else {
        Err(io::Error::other(format!(
            "HTTP {}: {}",
            resp.status,
            String::from_utf8_lossy(&resp.body)
        )))
    }
}

fn print_status(st: &StateResponse) {
    println!(
        "Cluster: node={} leader={:?} term={} applied={}",
        st.node_id.0, st.leader_id, st.term, st.applied_index
    );
    println!("\nNodes ({}):", st.state.nodes.len());
    for n in st.state.nodes.values() {
        let free = st.state.free_resources(n.id);
        println!(
            "  node-{}  {:?}  {:?}  wg={}  free={}MB/{}mCPU",
            n.id.0, n.role, n.status, n.wg_ip, free.memory_mb, free.cpu_millicores
        );
    }
    println!("\nServices ({}):", st.state.services.len());
    for s in st.state.services.values() {
        println!(
            "  {}  gen={}  replicas={}  path={}",
            s.name.0, s.generation, s.spec.replicas, s.spec.store_path.0
        );
    }
    println!("\nAllocations ({}):", st.state.allocs.len());
    for a in st.state.allocs.values() {
        println!(
            "  alloc-{}  {}@gen{}  node-{}  port={}  desired={:?}  observed={:?}",
            a.id.0, a.service.0, a.generation, a.node_id.0, a.port, a.desired, a.observed
        );
    }
    if !st.routes.is_empty() {
        println!("\nRoutes ({}):", st.routes.len());
        for r in &st.routes {
            let targets: Vec<String> = r
                .backends
                .iter()
                .map(|b| format!("{}:{}", b.wg_ip, b.port))
                .collect();
            println!("  {}{} -> [{}]", r.host.0, r.path_prefix, targets.join(", "));
        }
    }
}
