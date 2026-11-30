use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use alakir_core::engine::EngineConfig;
use alakir_core::types::{NodeRole, ServiceName, ServiceSpec};
use clap::{Parser, Subcommand, ValueEnum};
use tokio::process::Command as TokioCommand;

use crate::config::NodeConfig;
use crate::daemon::{
    JoinRequest, JoinResponse, LogsResponse, RollbackRequest, SetSecretRequest, StateResponse,
    spawn_daemon_with_ingress,
};
use crate::http::http_request;
use crate::ingress::IngressConfig;
use crate::ingress::tls::{AcmeHttp01Issuer, CertIssuer, SelfSignedIssuer};
use crate::runtime::mock::MockRuntime;
use crate::runtime::{UnitRuntime, detect_host_capacity};
use crate::wg::mock::MockWgRuntime;
use crate::wg::{DEFAULT_WG_PORT, WgKeypair, WgRuntime};

#[derive(Parser, Debug)]
#[command(name = "alakir", about = "Tiny Nix + systemd orchestrator")]
pub struct Cli {
    #[command(subcommand)]
    pub command: Commands,
}

#[derive(ValueEnum, Debug, Clone, Copy)]
pub enum CliRole {
    Voter,
    Worker,
}

impl From<CliRole> for NodeRole {
    fn from(r: CliRole) -> Self {
        match r {
            CliRole::Voter => NodeRole::Voter,
            CliRole::Worker => NodeRole::Worker,
        }
    }
}

#[derive(Subcommand, Debug)]
pub enum Commands {
    /// Bootstrap a new cluster's first node in `--data-dir`.
    Init {
        #[arg(long, default_value = "/var/lib/alakir")]
        data_dir: PathBuf,
        #[arg(long, default_value = "127.0.0.1:7400")]
        addr: String,
        #[arg(long, default_value = "0.0.0.0:7401")]
        peer_addr: String,
        #[arg(long)]
        cache: Option<String>,
        /// Node labels as `key=value` (repeatable).
        #[arg(long = "label")]
        labels: Vec<String>,
    },
    /// Join an existing cluster as a voter or stateless worker.
    Join {
        /// Control API address of the cluster leader (e.g. `198.51.100.1:7400`).
        #[arg(long)]
        peer: String,
        #[arg(long)]
        token: String,
        #[arg(long, value_enum, default_value_t = CliRole::Worker)]
        role: CliRole,
        #[arg(long, default_value = "/var/lib/alakir")]
        data_dir: PathBuf,
        #[arg(long, default_value = "127.0.0.1:7400")]
        addr: String,
        /// Reachable mTLS peer address for this node (e.g. `198.51.100.2:7401`).
        #[arg(long)]
        peer_addr: String,
        #[arg(long)]
        cache: Option<String>,
        #[arg(long = "label")]
        labels: Vec<String>,
    },
    /// Print this voter node's cluster join token.
    Token {
        #[arg(long, default_value = "/var/lib/alakir")]
        data_dir: PathBuf,
    },
    /// Run the Alakir node daemon.
    Daemon {
        #[arg(long, default_value = "/var/lib/alakir")]
        data_dir: PathBuf,
        /// Use in-memory mock systemd + WireGuard runtimes (for local dev / macOS).
        #[arg(long)]
        mock_runtime: bool,
        /// Enable in-process HTTP edge ingress (e.g. `0.0.0.0:80`).
        #[arg(long)]
        ingress_http: Option<String>,
        /// Enable in-process HTTPS edge ingress (e.g. `0.0.0.0:443`).
        #[arg(long)]
        ingress_https: Option<String>,
        /// Redirect HTTP ingress requests to HTTPS (except ACME HTTP-01 challenges).
        #[arg(long)]
        redirect_https: bool,
        /// Enable automatic Let's Encrypt ACME HTTP-01 certs on the leader with this contact email.
        #[arg(long)]
        acme_email: Option<String>,
        /// Use Let's Encrypt staging directory instead of production.
        #[arg(long)]
        acme_staging: bool,
        /// Issue self-signed TLS certs on the leader (for homelab / local dev).
        #[arg(long)]
        self_signed_certs: bool,
    },
    /// Deploy a service from a JSON spec file or Nix flake attribute (e.g. `.#alakir.api`).
    Deploy {
        target: String,
        #[arg(long, default_value = "127.0.0.1:7400")]
        api: String,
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

/// Reusable join helper used by both `alakir join` CLI and multi-node integration tests.
#[allow(clippy::too_many_arguments)]
pub async fn join_cluster(
    leader_api: &str,
    token: String,
    role: NodeRole,
    data_dir: &Path,
    api_addr: String,
    peer_addr: String,
    binary_cache: Option<String>,
    labels: BTreeMap<String, String>,
) -> io::Result<NodeConfig> {
    let wg = WgKeypair::generate()?;
    let req = JoinRequest {
        token,
        role,
        peer_addr: peer_addr.clone(),
        wg_pubkey: wg.pubkey_b64.clone(),
        capacity: detect_host_capacity(),
        labels: labels.clone(),
    };
    let body = serde_json::to_vec(&req).map_err(io::Error::other)?;
    let resp = http_request(leader_api, "POST", "/v1/join", Some(&body)).await?;
    check_ok(&resp)?;
    let joined: JoinResponse = serde_json::from_slice(&resp.body).map_err(io::Error::other)?;

    let cfg = NodeConfig {
        node_id: joined.node_id,
        role,
        api_addr,
        peer_addr,
        wg_port: DEFAULT_WG_PORT,
        wg_pubkey: wg.pubkey_b64.clone(),
        join_token: joined.join_token,
        binary_cache,
        labels,
        initial_voters: joined.voters,
        initial_learners: joined.learners,
        initial_peers: joined.peer_addrs,
    };
    NodeConfig::save_joined(
        data_dir,
        &joined.ca_pem,
        joined.ca_key.as_deref(),
        &joined.node_cert,
        &wg,
        &cfg,
    )?;
    Ok(cfg)
}

pub async fn run(cli: Cli) -> io::Result<()> {
    match cli.command {
        Commands::Init {
            data_dir,
            addr,
            peer_addr,
            cache,
            labels,
        } => {
            let label_map = parse_labels(&labels)?;
            let cfg = NodeConfig::init_cluster(&data_dir, addr, peer_addr, cache, label_map)?;
            println!(
                "Initialized cluster node {} at {} (api: {}, peer: {})",
                cfg.node_id.0,
                data_dir.display(),
                cfg.api_addr,
                cfg.peer_addr
            );
            if let Some(tok) = &cfg.join_token {
                println!("Join token: {tok}");
            }
            Ok(())
        }
        Commands::Join {
            peer,
            token,
            role,
            data_dir,
            addr,
            peer_addr,
            cache,
            labels,
        } => {
            let label_map = parse_labels(&labels)?;
            let cfg = join_cluster(
                &peer,
                token,
                role.into(),
                &data_dir,
                addr,
                peer_addr,
                cache,
                label_map,
            )
            .await?;
            println!(
                "Joined cluster as node-{} ({:?}) at {}",
                cfg.node_id.0,
                cfg.role,
                data_dir.display()
            );
            Ok(())
        }
        Commands::Token { data_dir } => {
            let cfg = NodeConfig::load(&data_dir)?;
            match cfg.join_token {
                Some(tok) => {
                    println!("{tok}");
                    Ok(())
                }
                None => Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    "no join token on this node (run on a voter node)",
                )),
            }
        }
        Commands::Daemon {
            data_dir,
            mock_runtime,
            ingress_http,
            ingress_https,
            redirect_https,
            acme_email,
            acme_staging,
            self_signed_certs,
        } => {
            let cfg = NodeConfig::load(&data_dir)?;
            let (runtime, wg_runtime) = build_runtimes(&data_dir, &cfg, mock_runtime).await?;
            let cert_issuer: Option<Arc<dyn CertIssuer>> = if let Some(email) = acme_email {
                Some(Arc::new(AcmeHttp01Issuer::lets_encrypt(
                    email,
                    acme_staging,
                )))
            } else if self_signed_certs {
                Some(Arc::new(SelfSignedIssuer))
            } else {
                None
            };
            let ingress_cfg = IngressConfig {
                http_addr: ingress_http,
                https_addr: ingress_https,
                redirect_https,
                backend_host_override: mock_runtime.then(|| "127.0.0.1".into()),
                cert_issuer,
            };
            let handle = spawn_daemon_with_ingress(
                &data_dir,
                runtime,
                wg_runtime,
                EngineConfig::default(),
                ingress_cfg,
            )
            .await?;
            println!(
                "alakir daemon node-{} ({:?}) api={} peer={} http={:?} https={:?}",
                cfg.node_id.0,
                cfg.role,
                handle.api_addr,
                handle.peer_addr,
                handle.ingress_http_addr,
                handle.ingress_https_addr
            );
            shutdown_signal().await?;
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

async fn build_runtimes(
    data_dir: &Path,
    cfg: &NodeConfig,
    mock_runtime: bool,
) -> io::Result<(Arc<dyn UnitRuntime>, Arc<dyn WgRuntime>)> {
    if mock_runtime {
        return Ok((Arc::new(MockRuntime::new()), Arc::new(MockWgRuntime::new())));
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
        let wg = crate::wg::linux::KernelWgRuntime::new("alakir0");
        Ok((Arc::new(rt), Arc::new(wg)))
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (data_dir, cfg);
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "systemd + WireGuard runtimes require Linux (pass --mock-runtime on macOS)",
        ))
    }
}

async fn shutdown_signal() -> io::Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm = signal(SignalKind::terminate())?;
        tokio::select! {
            res = tokio::signal::ctrl_c() => res,
            _ = sigterm.recv() => Ok(()),
        }
    }
    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c().await
    }
}

async fn load_or_eval_spec(target: &str, cache: Option<&str>) -> io::Result<ServiceSpec> {
    let as_path = Path::new(target);
    if as_path.exists() {
        let bytes = std::fs::read(as_path)?;
        return serde_json::from_slice(&bytes)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e));
    }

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
            "  node-{}  {:?}  {:?}  wg={}  peer={}  free={}MB/{}mCPU",
            n.id.0, n.role, n.status, n.wg_ip, n.control_addr, free.memory_mb, free.cpu_millicores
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
