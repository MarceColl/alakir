{
  description = "Alakir — Nix + systemd orchestrator in Rust";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    crane.url = "github:ipetkov/crane";
    rust-overlay = {
      url = "github:oxalica/rust-overlay";
      inputs.nixpkgs.follows = "nixpkgs";
    };
  };

  outputs = { self, nixpkgs, crane, rust-overlay }:
    let
      systems = [ "x86_64-linux" "aarch64-linux" "aarch64-darwin" ];
      linuxSystems = [ "x86_64-linux" "aarch64-linux" ];
      pkgsFor = system: import nixpkgs {
        inherit system;
        overlays = [ (import rust-overlay) ];
      };
      forAllSystems = f: nixpkgs.lib.genAttrs systems (system: f (pkgsFor system));
      forLinuxSystems = f: nixpkgs.lib.genAttrs linuxSystems (system: f (pkgsFor system));

      mkAlakirBuilds = pkgs:
        let
          rustToolchain = pkgs.rust-bin.stable.latest.minimal.override {
            extensions = [ "rustfmt" "clippy" ];
            targets = [ "wasm32-unknown-unknown" ];
          };
          craneLib = (crane.mkLib pkgs).overrideToolchain (_: rustToolchain);
          htmlFilter = path: _type: builtins.match ".*\\.html$" path != null;
          sltFilter = path: _type: builtins.match ".*\\.slt$" path != null;
          src = pkgs.lib.cleanSourceWith {
            src = ./.;
            filter = path: type:
              (htmlFilter path type)
              || (sltFilter path type)
              || (craneLib.filterCargoSources path type);
          };
          workspaceCommon = {
            pname = "alakir";
            version = "0.1.0";
            inherit src;
            strictDeps = true;
            CARGO_INCREMENTAL = "0";
            RUSTFLAGS = "-C debuginfo=0";
          };
          # Shared workspace dependency cut-point cached purely by Cargo.toml + Cargo.lock:
          # Alakir CI detects this as the dominating shared .drv cut-point, builds it once,
          # caches it in `/nix-cache`, and fans out `clippy`, `tests`, `build`, `canary` in parallel!
          cargoArtifacts = craneLib.buildDepsOnly (workspaceCommon // {
            cargoExtraArgs = "--workspace";
            doCheck = false;
          });
          # Separate dev-profile dependency cache for `checks.*.tests` & `checks.*.clippy` so
          # ~20 integration test binaries compile at opt-level=0 in seconds instead of 20+ min
          # at opt-level=3 (built once per Cargo.lock and cached in `/nix-cache`).
          cargoArtifactsDev = craneLib.buildDepsOnly (workspaceCommon // {
            pname = "alakir-deps-dev";
            CARGO_PROFILE = "";
            cargoExtraArgs = "--workspace";
          });
          doActorsWasm = craneLib.buildPackage (workspaceCommon // {
            pname = "alakir-do-actors";
            cargoExtraArgs = "-p alakir-do-actors --target wasm32-unknown-unknown";
            doCheck = false;
            installPhaseCommand = ''
              mkdir -p "$out/lib"
              cp target/wasm32-unknown-unknown/release/alakir_do_actors.wasm "$out/lib/alakir_do_actors.wasm"
            '';
          });
          defaultPkg = craneLib.buildPackage (workspaceCommon // {
            inherit cargoArtifacts;
            cargoExtraArgs = "--workspace --bin alakir";
            doCheck = false;
          });
          canaryPkg = craneLib.buildPackage (workspaceCommon // {
            pname = "alakir-canary";
            inherit cargoArtifacts;
            cargoExtraArgs = "--workspace --bin alakir-canary";
            doCheck = false;
          });
          deployAwsPkg = pkgs.writeShellApplication {
            name = "alakir-deploy-aws";
            runtimeInputs = [
              pkgs.openssh
              pkgs.curl
              pkgs.coreutils
              pkgs.gawk
              pkgs.gnugrep
              pkgs.iproute2
            ];
            text = ''
              set -euo pipefail
              STORE_PATH="''${ALAKIR_CI_OUT_BUILD:?ALAKIR_CI_OUT_BUILD must be set}"
              REPO="''${ALAKIR_CI_REPO:-kinoko-sh/alakir}"
              REV="''${ALAKIR_CI_REV:?ALAKIR_CI_REV must be set}"
              FLAKE_REF="github:''${REPO}/''${REV}"
              NODES="''${AWS_NODES:-10.20.1.10 10.20.3.10 10.20.2.10}"

              KEY_FILE=$(mktemp /tmp/alakir-deploy-key.XXXXXX)
              LOCK_FILE=$(mktemp /tmp/alakir-deploy-flake.XXXXXX)
              KNOWN_HOSTS=$(mktemp /tmp/alakir-deploy-known-hosts.XXXXXX)
              trap 'rm -f "$KEY_FILE" "$LOCK_FILE" "$KNOWN_HOSTS"' EXIT
              chmod 600 "$KEY_FILE"
              # systemd EnvironmentFile passes literal `\n` for multiline secrets; `%b` decodes cleanly.
              printf '%b\n' "''${AWS_DEPLOY_SSH_KEY:?AWS_DEPLOY_SSH_KEY secret missing}" | tr -d '\r' > "$KEY_FILE"

              SSH_OPTS=(-i "$KEY_FILE" -o BatchMode=yes -o StrictHostKeyChecking=no -o "UserKnownHostsFile=$KNOWN_HOSTS" -o ConnectTimeout=15 -o ServerAliveInterval=30 -o ServerAliveCountMax=60)

              LOCAL_IPS=$(ip -4 -o addr show | awk '{print $4}' | cut -d/ -f1)
              PEERS=()
              LOCAL_NODE=""
              for n in $NODES; do
                if printf '%s\n' "$LOCAL_IPS" | grep -Fxq "$n"; then
                  LOCAL_NODE="$n"
                else
                  PEERS+=("$n")
                fi
              done

              echo "==> Rolling deploy of $FLAKE_REF ($STORE_PATH)"
              echo "==> Peers first: ''${PEERS[*]:-none} | Local last: ''${LOCAL_NODE:-none}"

              LOCK_HOST="''${PEERS[0]:-$LOCAL_NODE}"
              if [ -n "$LOCK_HOST" ]; then
                ssh "''${SSH_OPTS[@]}" "root@$LOCK_HOST" bash -s -- "$FLAKE_REF" <<'REMOTE_LOCK'
set -euo pipefail
cd /etc/nixos
nix flake lock --override-input alakir "$1"
REMOTE_LOCK
                scp "''${SSH_OPTS[@]}" "root@$LOCK_HOST:/etc/nixos/flake.lock" "$LOCK_FILE"
              fi

              for NODE in "''${PEERS[@]}"; do
                echo "==> Realising closure from /nix-cache & switching peer $NODE..."
                scp "''${SSH_OPTS[@]}" "$LOCK_FILE" "root@$NODE:/etc/nixos/flake.lock"
                ssh "''${SSH_OPTS[@]}" "root@$NODE" bash -s -- "$STORE_PATH" "$NODE" <<'REMOTE_SWITCH'
set -euo pipefail
expected_store="$1"
node_ip="$2"
if [ ! -e "$expected_store" ]; then
  TOKEN=$(sed -n 's/.*"api_token"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' /var/lib/alakir/node.json || true)
  PUBKEY=$(curl -fsS ''${TOKEN:+-H "Authorization: Bearer $TOKEN"} http://127.0.0.1:7400/nix-cache/pubkey | sed -n 's/.*"public_key"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p')
  NETRC=$(mktemp /tmp/alakir-deploy-netrc.XXXXXX)
  trap 'rm -f "$NETRC"' EXIT
  chmod 600 "$NETRC"
  if [ -n "$TOKEN" ]; then
    printf 'machine 127.0.0.1 login alakir password %s\n' "$TOKEN" > "$NETRC"
  fi
  nix-store --realise "$expected_store" \
    --option extra-substituters http://127.0.0.1:7400/nix-cache \
    --option extra-trusted-public-keys "$PUBKEY" \
    --option netrc-file "$NETRC"
fi
rc=0
nixos-rebuild switch --flake /etc/nixos#alakir || rc=$?
if [ "$rc" -ne 0 ] && [ "$rc" -ne 4 ]; then exit "$rc"; fi
actual=$(dirname "$(dirname "$(readlink -f "$(which alakir)")")")
if [ "$actual" != "$expected_store" ]; then
  echo "store path mismatch on $node_ip: got $actual expected $expected_store" >&2
  exit 1
fi
for _ in $(seq 1 30); do
  if systemctl is-active --quiet alakir && curl -fsS http://127.0.0.1:7400/ui >/dev/null; then
    exit 0
  fi
  sleep 1
done
echo "peer $node_ip failed health check" >&2
exit 1
REMOTE_SWITCH
              done

              # Switch the local node 3s AFTER this JobRun exits 0 so Alakir commits Succeeded
              # and posts the green GitHub Check Run before restarting local alakir.service!
              # Executed over SSH as root because Alakir runs one-shot jobs under DynamicUser=yes.
              if [ -n "$LOCAL_NODE" ]; then
                echo "==> Scheduling delayed self-switch on local node $LOCAL_NODE..."
                scp "''${SSH_OPTS[@]}" "$LOCK_FILE" "root@$LOCAL_NODE:/etc/nixos/flake.lock"
                ssh "''${SSH_OPTS[@]}" "root@$LOCAL_NODE" bash -s -- "$STORE_PATH" <<'REMOTE_SELF'
set -euo pipefail
expected_store="$1"
if [ ! -e "$expected_store" ]; then
  TOKEN=$(sed -n 's/.*"api_token"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' /var/lib/alakir/node.json || true)
  PUBKEY=$(curl -fsS ''${TOKEN:+-H "Authorization: Bearer $TOKEN"} http://127.0.0.1:7400/nix-cache/pubkey | sed -n 's/.*"public_key"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p')
  NETRC=$(mktemp /tmp/alakir-deploy-netrc.XXXXXX)
  trap 'rm -f "$NETRC"' EXIT
  chmod 600 "$NETRC"
  if [ -n "$TOKEN" ]; then
    printf 'machine 127.0.0.1 login alakir password %s\n' "$TOKEN" > "$NETRC"
  fi
  nix-store --realise "$expected_store" \
    --option extra-substituters http://127.0.0.1:7400/nix-cache \
    --option extra-trusted-public-keys "$PUBKEY" \
    --option netrc-file "$NETRC"
fi
systemd-run --unit="alakir-self-switch-$(date +%s)" --on-active=3 --no-block \
  -E "PATH=/run/wrappers/bin:/run/current-system/sw/bin:/nix/var/nix/profiles/default/bin:/usr/bin:/bin" \
  /bin/sh -c 'export PATH="/run/wrappers/bin:/run/current-system/sw/bin:/nix/var/nix/profiles/default/bin:/usr/bin:/bin"; rc=0; nixos-rebuild switch --flake /etc/nixos#alakir || rc=$?; [ $rc -eq 0 ] || [ $rc -eq 4 ]'
REMOTE_SELF
              fi

              if [ -n "''${INGRESS_HEALTH_URL:-}" ]; then
                curl -fsS --retry 5 --retry-delay 2 "$INGRESS_HEALTH_URL" >/dev/null
              fi
              echo "==> Rolling AWS deploy complete for $FLAKE_REF!"
            '';
          };
        in
        {
          inherit craneLib src workspaceCommon cargoArtifacts cargoArtifactsDev doActorsWasm defaultPkg canaryPkg deployAwsPkg;
        };
    in
    {
      packages = forAllSystems (pkgs:
        let
          b = mkAlakirBuilds pkgs;
        in
        {
          deps = b.cargoArtifacts;
          do-actors-wasm = b.doActorsWasm;
          default = b.defaultPkg;
          canary = b.canaryPkg;
          deploy-aws = b.deployAwsPkg;
        });

      checks = forLinuxSystems (pkgs:
        let
          b = mkAlakirBuilds pkgs;
        in
        {
          fmt = b.craneLib.cargoFmt {
            inherit (b) src;
            pname = "alakir-fmt";
            version = "0.1.0";
          };

          ui-syntax = pkgs.runCommand "alakir-ui-syntax"
            {
              nativeBuildInputs = [ pkgs.python3 pkgs.nodejs_22 ];
            }
            ''
              python3 -c '
              import re, subprocess, tempfile
              html = open("${./crates/alakir/src/ui.html}").read()
              scripts = re.findall(r"<script[^>]*>(.*?)</script>", html, re.S)
              assert scripts, "no <script> block found in ui.html"
              for s in scripts:
                  with tempfile.NamedTemporaryFile("w", suffix=".js", delete=False) as f:
                      f.write(s)
                      path = f.name
                  subprocess.run(["node", "--check", path], check=True)
              '
              touch "$out"
            '';

          clippy = b.craneLib.cargoClippy (b.workspaceCommon // {
            cargoArtifacts = b.cargoArtifactsDev;
            CARGO_PROFILE = "";
            pname = "alakir-clippy";
            cargoClippyExtraArgs = "--workspace --all-targets -- -D warnings";
          });

          tests = b.craneLib.cargoTest (b.workspaceCommon // {
            cargoArtifacts = b.cargoArtifactsDev;
            CARGO_PROFILE = "";
            pname = "alakir-tests";
            cargoTestExtraArgs = "--workspace";
            ALAKIR_DO_ACTORS_WASM = "${b.doActorsWasm}/lib/alakir_do_actors.wasm";
          });

          build = b.defaultPkg;
          canary = b.canaryPkg;
          deploy-aws = b.deployAwsPkg;
        });

      # First-class Alakir CI impure post-build CD effects (evaluated by `nix eval --json .#alakirCi.effects`).
      alakirCi.effects = [
        {
          name = "deploy-aws";
          only_ref = "refs/heads/main";
          needs = [
            "checks.aarch64-linux.fmt"
            "checks.aarch64-linux.ui-syntax"
            "checks.aarch64-linux.clippy"
            "checks.aarch64-linux.tests"
            "checks.aarch64-linux.build"
            "checks.aarch64-linux.canary"
            "checks.aarch64-linux.deploy-aws"
          ];
          store_path = "checks.aarch64-linux.deploy-aws";
          exec = [ "bin/alakir-deploy-aws" ];
          env = {
            AWS_NODES = "10.20.1.10 10.20.3.10 10.20.2.10";
            INGRESS_HEALTH_URL = "https://alakir.cheapcharminghouses.com/";
          };
          secret_env = {
            AWS_DEPLOY_SSH_KEY = "ci/aws_deploy_ssh_key";
          };
          placement = { };
          system = "aarch64-linux";
        }
      ];

      # Declarative Nix helpers for `alakir deploy` (`mkApp`, `mkService`, `mkJob`, `mkWorker`, `mkDo`, `mkWorkflow`, `mkDatabase`).
      # Every workload defaults to an explicit empty (deny-by-default) capability set unless granted.
      lib.alakir =
        let
          defaultCaps = {
            secrets = [ ];
            databases = [ ];
            dos = [ ];
            services = [ ];
            cas = [ ];
            leases = [ ];
            egress = [ ];
          };
          mkCaps = caps: defaultCaps // caps;
        in
        {
          mkDatabase =
            {
              name ? null,
              replicas ? 1,
              pg_port ? 0,
              idle_suspend_ms ? null,
              archive ? null,
              placement ? { },
            }:
            (if name != null then { inherit name; } else { })
            // {
              inherit
                replicas
                pg_port
                idle_suspend_ms
                archive
                placement
                ;
            };

          mkService =
            {
              name ? null,
              package,
              exec,
              replicas ? 1,
              routes ? [ ],
              healthcheck ? null,
              resources ? {
                memory_mb = 256;
                cpu_millicores = 250;
              },
              env ? { },
              secrets ? [ ],
              secret_env ? { },
              databases ? [ ],
              placement ? { },
              strategy ? "Rolling",
              internal_port ? null,
              pre_deploy ? null,
              capabilities ? { },
            }:
            (if name != null then { inherit name; } else { })
            // {
              store_path = "${package}";
              inherit
                exec
                replicas
                routes
                healthcheck
                resources
                env
                secrets
                secret_env
                databases
                placement
                strategy
                internal_port
                pre_deploy
                ;
              capabilities = mkCaps capabilities;
            };

          mkJob =
            {
              name ? null,
              package,
              exec,
              resources ? {
                memory_mb = 256;
                cpu_millicores = 250;
              },
              env ? { },
              secrets ? [ ],
              secret_env ? { },
              databases ? [ ],
              placement ? { },
              max_retries ? 3,
              capabilities ? { },
            }:
            (if name != null then { inherit name; } else { })
            // {
              store_path = "${package}";
              inherit
                exec
                resources
                env
                secrets
                secret_env
                databases
                placement
                max_retries
                ;
              capabilities = mkCaps capabilities;
            };

          mkDo =
            {
              name,
              idle_hibernate_ms ? 30000,
              max_fuel ? 10000000,
              max_memory_mb ? 32,
            }:
            {
              inherit
                name
                idle_hibernate_ms
                max_fuel
                max_memory_mb
                ;
              workflow = false;
            };

          mkWorkflow =
            {
              name,
              idle_hibernate_ms ? 30000,
              max_fuel ? 10000000,
              max_memory_mb ? 32,
            }:
            {
              inherit
                name
                idle_hibernate_ms
                max_fuel
                max_memory_mb
                ;
              workflow = true;
            };

          mkWorker =
            {
              name ? null,
              wasm_path,
              assets ? null,
              routes ? [ ],
              do_classes ? [ ],
              env ? { },
              secret_env ? { },
              required_secrets ? [ ],
              databases ? [ ],
              max_fuel ? null,
              max_memory_mb ? null,
              reply_timeout_ms ? null,
              capabilities ? { },
            }:
            (if name != null then { inherit name; } else { })
            // (if assets != null then { assets_dir = "${assets}"; } else { })
            // {
              wasm_path = "${wasm_path}";
              inherit
                routes
                do_classes
                env
                secret_env
                required_secrets
                databases
                max_fuel
                max_memory_mb
                reply_timeout_ms
                ;
              capabilities = mkCaps capabilities;
            };

          mkApp =
            {
              databases ? { },
              services ? { },
              workers ? { },
              jobs ? { },
              crons ? { },
            }:
            {
              kind = "app";
              inherit
                databases
                services
                workers
                jobs
                crons
                ;
            };
        };

      # Evaluatable directly via `alakir deploy .#alakir.<system>.canary`
      alakir = forAllSystems (pkgs: {
        canary = {
          name = "canary";
          store_path = "${self.packages.${pkgs.system}.canary}";
          exec = [ "bin/alakir-canary" ];
          replicas = 2;
          routes = [
            { host = "canary.alakir.local"; path_prefix = "/"; }
          ];
          healthcheck = { HttpGet = { path = "/healthz"; }; };
          resources = { memory_mb = 64; cpu_millicores = 250; };
          env = { CANARY_VERSION = "v1"; };
          secret_env = { CANARY_SECRET = "canary_secret"; };
        };
      });

      nixosModules.alakir = { config, lib, pkgs, ... }:
        let
          cfg = config.services.alakir;
        in
        {
          options.services.alakir = {
            enable = lib.mkEnableOption "Alakir orchestrator daemon";
            package = lib.mkOption {
              type = lib.types.package;
              default = self.packages.${pkgs.system}.default;
            };
            dataDir = lib.mkOption { type = lib.types.path; default = "/var/lib/alakir"; };
            ingressHttp = lib.mkOption { type = lib.types.nullOr lib.types.str; default = "0.0.0.0:80"; };
            ingressHttps = lib.mkOption { type = lib.types.nullOr lib.types.str; default = "0.0.0.0:443"; };
            redirectHttps = lib.mkOption { type = lib.types.bool; default = false; };
            acmeEmail = lib.mkOption { type = lib.types.nullOr lib.types.str; default = null; };
            acmeStaging = lib.mkOption { type = lib.types.bool; default = false; };
            selfSignedCerts = lib.mkOption { type = lib.types.bool; default = false; };
            dnsAddr = lib.mkOption { type = lib.types.nullOr lib.types.str; default = "127.0.0.1:5353"; };
            casCacheMb = lib.mkOption { type = lib.types.nullOr lib.types.int; default = null; };
            neonPageCacheMb = lib.mkOption { type = lib.types.nullOr lib.types.int; default = null; };
            neonMaxCachedLayers = lib.mkOption { type = lib.types.nullOr lib.types.int; default = null; };
            doMaxCachedLayers = lib.mkOption { type = lib.types.nullOr lib.types.int; default = null; };
            openFirewall = lib.mkOption { type = lib.types.bool; default = true; };
          };

          config = lib.mkIf cfg.enable {
            environment.systemPackages = [ cfg.package ];
            networking.firewall = lib.mkIf cfg.openFirewall {
              trustedInterfaces = [ "alakir0" ];
              allowedTCPPorts = [ 80 443 7400 7401 ];
              allowedUDPPorts = [ 51820 ];
            };
            systemd.services.alakir = {
              description = "Alakir Nix + systemd orchestrator";
              after = [ "network-online.target" ];
              wants = [ "network-online.target" ];
              wantedBy = [ "multi-user.target" ];
              path = [ pkgs.nix pkgs.git pkgs.iproute2 pkgs.systemd pkgs.util-linux ];
              environment.SSL_CERT_FILE = "${pkgs.cacert}/etc/ssl/certs/ca-bundle.crt";
              serviceConfig = {
                ExecStart = lib.concatStringsSep " " (
                  [ "${cfg.package}/bin/alakir" "daemon" "--data-dir" (toString cfg.dataDir) ]
                  ++ lib.optionals (cfg.ingressHttp != null) [ "--ingress-http" cfg.ingressHttp ]
                  ++ lib.optionals (cfg.ingressHttps != null) [ "--ingress-https" cfg.ingressHttps ]
                  ++ lib.optionals cfg.redirectHttps [ "--redirect-https" ]
                  ++ lib.optionals (cfg.acmeEmail != null) [ "--acme-email" cfg.acmeEmail ]
                  ++ lib.optionals cfg.acmeStaging [ "--acme-staging" ]
                  ++ lib.optionals cfg.selfSignedCerts [ "--self-signed-certs" ]
                  ++ lib.optionals (cfg.dnsAddr != null) [ "--dns-addr" cfg.dnsAddr ]
                  ++ lib.optionals (cfg.casCacheMb != null) [ "--cas-cache-mb" (toString cfg.casCacheMb) ]
                  ++ lib.optionals (cfg.neonPageCacheMb != null) [ "--neon-page-cache-mb" (toString cfg.neonPageCacheMb) ]
                  ++ lib.optionals (cfg.neonMaxCachedLayers != null) [ "--neon-max-cached-layers" (toString cfg.neonMaxCachedLayers) ]
                  ++ lib.optionals (cfg.doMaxCachedLayers != null) [ "--do-max-cached-layers" (toString cfg.doMaxCachedLayers) ]
                );
                Restart = "always";
                RestartSec = "2s";
              };
            };
          };
        };

      devShells = forAllSystems (pkgs: {
        default = pkgs.mkShell {
          packages = with pkgs; [
            cargo
            rustc
            rustfmt
            clippy
            jujutsu
          ];
        };
      });
    };
}
