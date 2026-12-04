{
  description = "Alakir — Nix + systemd orchestrator in Rust";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    crane.url = "github:ipetkov/crane";
  };

  outputs = { self, nixpkgs, crane }:
    let
      systems = [ "x86_64-linux" "aarch64-linux" "aarch64-darwin" "x86_64-darwin" ];
      forAllSystems = f: nixpkgs.lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});
    in
    {
      packages = forAllSystems (pkgs:
        let
          craneLib = crane.mkLib pkgs;
          htmlFilter = path: _type: builtins.match ".*\\.html$" path != null;
          src = pkgs.lib.cleanSourceWith {
            src = ./.;
            filter = path: type:
              (htmlFilter path type) || (craneLib.filterCargoSources path type);
          };
          commonArgs = {
            pname = "alakir";
            version = "0.1.0";
            inherit src;
            strictDeps = true;
            cargoExtraArgs = "-p alakir";
            doCheck = false;
          };
          # Cached purely by Cargo.toml + Cargo.lock: edits to .rs or ui.html skip
          # recompiling ~300 third-party crates (wasmtime, tokio, rustls, etc.).
          cargoArtifacts = craneLib.buildDepsOnly commonArgs;
        in
        {
          deps = cargoArtifacts;

          default = craneLib.buildPackage (commonArgs // {
            inherit cargoArtifacts;
          });

          canary = craneLib.buildPackage {
            pname = "alakir-canary";
            version = "0.1.0";
            inherit src cargoArtifacts;
            strictDeps = true;
            cargoExtraArgs = "-p alakir-canary";
            doCheck = false;
          };
        });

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
