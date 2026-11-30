{
  description = "Alakir — Nix + systemd orchestrator in Rust";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
  };

  outputs = { self, nixpkgs }:
    let
      systems = [ "x86_64-linux" "aarch64-linux" "aarch64-darwin" "x86_64-darwin" ];
      forAllSystems = f: nixpkgs.lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});
    in
    {
      packages = forAllSystems (pkgs: {
        default = pkgs.rustPlatform.buildRustPackage {
          pname = "alakir";
          version = "0.1.0";
          src = ./.;
          cargoLock.lockFile = ./Cargo.lock;
          cargoBuildFlags = [ "-p" "alakir" ];
          doCheck = false;
        };

        canary = pkgs.rustPlatform.buildRustPackage {
          pname = "alakir-canary";
          version = "0.1.0";
          src = ./.;
          cargoLock.lockFile = ./Cargo.lock;
          cargoBuildFlags = [ "-p" "alakir-canary" ];
        };
      });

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
          pkg = self.packages.${pkgs.system}.default;
        in
        {
          options.services.alakir = {
            enable = lib.mkEnableOption "Alakir orchestrator daemon";
            dataDir = lib.mkOption { type = lib.types.path; default = "/var/lib/alakir"; };
            ingressHttp = lib.mkOption { type = lib.types.nullOr lib.types.str; default = "0.0.0.0:80"; };
            ingressHttps = lib.mkOption { type = lib.types.nullOr lib.types.str; default = "0.0.0.0:443"; };
            redirectHttps = lib.mkOption { type = lib.types.bool; default = false; };
            acmeEmail = lib.mkOption { type = lib.types.nullOr lib.types.str; default = null; };
            acmeStaging = lib.mkOption { type = lib.types.bool; default = false; };
            selfSignedCerts = lib.mkOption { type = lib.types.bool; default = false; };
            openFirewall = lib.mkOption { type = lib.types.bool; default = true; };
          };

          config = lib.mkIf cfg.enable {
            environment.systemPackages = [ pkg ];
            networking.firewall = lib.mkIf cfg.openFirewall {
              allowedTCPPorts = [ 80 443 7401 ];
              allowedUDPPorts = [ 51820 ];
            };
            systemd.services.alakir = {
              description = "Alakir Nix + systemd orchestrator";
              after = [ "network-online.target" ];
              wants = [ "network-online.target" ];
              wantedBy = [ "multi-user.target" ];
              path = [ pkgs.nix pkgs.iproute2 pkgs.systemd pkgs.postgresql_16 pkgs.util-linux ];
              serviceConfig = {
                ExecStart = lib.concatStringsSep " " (
                  [ "${pkg}/bin/alakir" "daemon" "--data-dir" (toString cfg.dataDir) ]
                  ++ lib.optionals (cfg.ingressHttp != null) [ "--ingress-http" cfg.ingressHttp ]
                  ++ lib.optionals (cfg.ingressHttps != null) [ "--ingress-https" cfg.ingressHttps ]
                  ++ lib.optionals cfg.redirectHttps [ "--redirect-https" ]
                  ++ lib.optionals (cfg.acmeEmail != null) [ "--acme-email" cfg.acmeEmail ]
                  ++ lib.optionals cfg.acmeStaging [ "--acme-staging" ]
                  ++ lib.optionals cfg.selfSignedCerts [ "--self-signed-certs" ]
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
