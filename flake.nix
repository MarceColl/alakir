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
          craneLib = ((crane.mkLib pkgs).overrideToolchain (_: rustToolchain)).overrideScope (_: _: {
            stdenvSelector = p:
              if p.stdenv.isLinux
              then p.stdenvAdapters.useMoldLinker p.stdenv
              else p.stdenv;
          });
          htmlFilter = path: _type: builtins.match ".*\\.html$" path != null;
          sltFilter = path: _type: builtins.match ".*\\.slt$" path != null;
          src = pkgs.lib.cleanSourceWith {
            src = ./.;
            filter = path: type:
              (htmlFilter path type)
              || (sltFilter path type)
              || (craneLib.filterCargoSources path type);
          };
          cargoVendorDir = craneLib.vendorCargoDeps { src = ./.; };
          dummySrc = craneLib.mkDummySrc { inherit src; };
          # Build a minimal workspace source containing dummy stubs for untouched crates
          # and real files only for `cratePaths` (zero IFD because `cargoVendorDir`, `pname`,
          # and `version` are set explicitly on `workspaceCommon`).
          mkScopedSrc = name: cratePaths:
            let
              realCrateSrc = pkgs.lib.cleanSourceWith {
                src = ./.;
                filter = path: type:
                  let
                    rel = pkgs.lib.removePrefix (toString ./. + "/") (toString path);
                    inCrate = builtins.any (p: rel == p || pkgs.lib.hasPrefix (p + "/") rel) cratePaths;
                    isParentDir = type == "directory" && builtins.any (p: pkgs.lib.hasPrefix (rel + "/") p) cratePaths;
                  in
                  isParentDir
                  || (inCrate && (
                    (htmlFilter path type)
                    || (sltFilter path type)
                    || (craneLib.filterCargoSources path type)
                  ));
              };
            in
            pkgs.runCommand "alakir-src-${name}" { } ''
              cp -r "${dummySrc}" "$out"
              chmod -R u+w "$out"
              ${pkgs.lib.concatMapStringsSep "\n" (p: ''
                rm -rf "$out/${p}"
                mkdir -p "$(dirname "$out/${p}")"
                cp -r "${realCrateSrc}/${p}" "$out/${p}"
              '') cratePaths}
            '';
          canarySrc = mkScopedSrc "canary" [ "crates/alakir-canary" ];
          doActorsSrc = mkScopedSrc "do-actors" [ "crates/alakir-sdk" "crates/alakir-do-actors" ];
          coreTestSrc = mkScopedSrc "core-tests" [
            "crates/alakir-core"
            "crates/alakir-sdk"
            "crates/alakir-temporal"
          ];
          coreClippySrc = mkScopedSrc "core-clippy" [
            "crates/alakir-core"
            "crates/alakir-sdk"
            "crates/alakir-temporal"
            "crates/alakir-canary"
            "crates/alakir-do-actors"
          ];
          workspaceCommon = {
            pname = "alakir";
            version = "0.1.0";
            inherit src cargoVendorDir;
            strictDeps = true;
            CARGO_INCREMENTAL = "0";
            RUSTFLAGS = "-C debuginfo=0";
          };
          # Shared workspace dependency cut-point cached purely by Cargo.toml + Cargo.lock:
          # Alakir CI detects this as the dominating shared .drv cut-point, builds it once,
          # caches it in `/nix-cache`, and fans out `build` & `canary` in parallel.
          cargoArtifacts = craneLib.buildDepsOnly (workspaceCommon // {
            cargoExtraArgs = "--workspace";
            doCheck = false;
          });
          # Separate dev-profile dependency cache for `clippy-*` & `*-test-bins` so
          # test binaries compile at opt-level=0 (built once per Cargo.lock and cached in `/nix-cache`).
          cargoArtifactsDev = craneLib.buildDepsOnly (workspaceCommon // {
            pname = "alakir-deps-dev";
            CARGO_PROFILE = "";
            cargoExtraArgs = "--workspace";
          });
          doActorsDeps = craneLib.buildDepsOnly (workspaceCommon // {
            pname = "alakir-do-actors-deps";
            cargoExtraArgs = "-p alakir-do-actors --target wasm32-unknown-unknown";
            doCheck = false;
          });
          doActorsWasm = craneLib.buildPackage (workspaceCommon // {
            pname = "alakir-do-actors";
            src = doActorsSrc;
            cargoArtifacts = doActorsDeps;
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
            src = canarySrc;
            inherit cargoArtifacts;
            cargoExtraArgs = "-p alakir-canary --bin alakir-canary";
            doCheck = false;
          });

          # Compile test binaries once per layer (no `target.tar.zst` bloat) and assert 100%
          # coverage against the declared suites so new tests can never be silently dropped.
          mkTestBins = { pname, src, cargoTestBuildArgs, suites }:
            let
              expectedBins = pkgs.lib.flatten (builtins.attrValues suites);
            in
            craneLib.mkCargoDerivation (workspaceCommon // {
              inherit pname src;
              cargoArtifacts = cargoArtifactsDev;
              CARGO_PROFILE = "";
              doCheck = false;
              doInstallCargoArtifacts = false;
              dontStrip = true;
              nativeBuildInputs = [ pkgs.python3 ];
              buildPhaseCargoCommand = ''
                cargo test --no-run --message-format=json-render-diagnostics ${cargoTestBuildArgs} > test-artifacts.jsonl
              '';
              installPhaseCommand = ''
                python3 - "$out/bin" test-artifacts.jsonl "${pkgs.lib.concatStringsSep " " expectedBins}" <<'PY'
                import json, os, shutil, sys

                out_bin = sys.argv[1]
                artifacts_jsonl = sys.argv[2]
                expected = set(sys.argv[3].split())
                os.makedirs(out_bin, exist_ok=True)
                found = set()
                with open(artifacts_jsonl, "r", encoding="utf-8") as fh:
                    for line in fh:
                        if not line.startswith("{"):
                            continue
                        msg = json.loads(line)
                        if msg.get("reason") != "compiler-artifact":
                            continue
                        exe = msg.get("executable")
                        if not exe or not msg.get("profile", {}).get("test"):
                            continue
                        t = msg["target"]
                        kinds = t.get("kind", [])
                        if "test" in kinds:
                            kind = "test"
                        elif "bin" in kinds:
                            kind = "bin"
                        elif any(k in kinds for k in ("lib", "rlib", "cdylib")):
                            kind = "lib"
                        else:
                            kind = kinds[0] if kinds else "other"
                        pkg = os.path.basename(os.path.dirname(msg["manifest_path"]))
                        name = t["name"].replace("-", "_")
                        dest_name = f"{pkg}__{kind}__{name}"
                        shutil.copy2(exe, os.path.join(out_bin, dest_name))
                        found.add(dest_name)

                missing_from_suites = sorted(found - expected)
                missing_from_build = sorted(expected - found)
                if missing_from_suites or missing_from_build:
                    if missing_from_suites:
                        print(f"ERROR: unassigned test binaries (add to flake.nix suites): {missing_from_suites}", file=sys.stderr)
                    if missing_from_build:
                        print(f"ERROR: expected test binaries not built: {missing_from_build}", file=sys.stderr)
                    sys.exit(1)
                print(f"Packaged {len(found)} test binaries: {sorted(found)}", file=sys.stderr)
                PY
              '';
            });

          mkTestSuite = { name, testBins, bins, env ? { } }:
            pkgs.runCommand "alakir-${name}" env ''
              set -euo pipefail
              for bin in ${pkgs.lib.concatStringsSep " " bins}; do
                echo "==> Running $bin"
                "${testBins}/bin/$bin"
              done
              touch "$out"
            '';

          coreTestSuites = {
            tests-core-raft = [
              "alakir-core__test__cluster_pbt"
              "alakir-core__test__raft_pbt"
              "alakir-core__test__cluster_sim_pbt"
            ];
            tests-core-storage = [
              "alakir-core__lib__alakir_core"
              "alakir-core__test__capabilities_pbt"
              "alakir-core__test__chubby_pbt"
              "alakir-core__test__ci_pbt"
              "alakir-core__test__do_shard_pbt"
              "alakir-core__test__jobs_pbt"
              "alakir-core__test__mini_neon_pbt"
              "alakir-core__test__pack_pbt"
              "alakir-sdk__lib__alakir_sdk"
              "alakir-temporal__lib__alakir_temporal"
              "alakir-temporal__test__state_machine"
            ];
          };
          coreTestBins = mkTestBins {
            pname = "alakir-core-test-bins";
            src = coreTestSrc;
            cargoTestBuildArgs = "-p alakir-core --features alakir-core/serde -p alakir-sdk -p alakir-temporal";
            suites = coreTestSuites;
          };

          alakirTestSuites = {
            tests-e2e-do = [
              "alakir__test__do_e2e"
              "alakir__test__do_runtime_test"
              "alakir__test__do_shard_runtime_test"
              "alakir__test__temporal_e2e"
            ];
            tests-e2e-pg = [
              "alakir__test__mini_neon_e2e"
              "alakir__test__neon_index_pbt"
              "alakir__test__pg_extended_compat"
              "alakir__test__pg_sqllogictest"
              "alakir__test__wal_pbt"
            ];
            tests-e2e-cluster = [
              "alakir__lib__alakir"
              "alakir__bin__alakir"
              "alakir__test__capabilities_e2e"
              "alakir__test__chubby_e2e"
              "alakir__test__ci_e2e"
              "alakir__test__daemon_e2e"
              "alakir__test__discovery_e2e"
              "alakir__test__ingress_e2e"
              "alakir__test__ingress_test"
              "alakir__test__jobs_e2e"
              "alakir__test__multinode_e2e"
              "alakir__test__nix_cache_e2e"
              "alakir__test__peer_transport_test"
              "alakir__test__runtime_test"
              "alakir__test__tls_wg_test"
            ];
          };
          alakirTestBins = mkTestBins {
            pname = "alakir-test-bins";
            inherit src;
            cargoTestBuildArgs = "-p alakir";
            suites = alakirTestSuites;
          };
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
          inherit
            craneLib
            src
            coreClippySrc
            workspaceCommon
            cargoArtifacts
            cargoArtifactsDev
            doActorsWasm
            defaultPkg
            canaryPkg
            deployAwsPkg
            mkTestSuite
            coreTestSuites
            coreTestBins
            alakirTestSuites
            alakirTestBins
            ;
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

          clippy-core = b.craneLib.cargoClippy (b.workspaceCommon // {
            src = b.coreClippySrc;
            cargoArtifacts = b.cargoArtifactsDev;
            CARGO_PROFILE = "";
            pname = "alakir-clippy-core";
            doInstallCargoArtifacts = false;
            installPhaseCommand = ''mkdir -p "$out"'';
            cargoClippyExtraArgs = "-p alakir-core --features alakir-core/serde -p alakir-sdk -p alakir-temporal -p alakir-canary -p alakir-do-actors --all-targets -- -D warnings";
          });

          clippy-alakir = b.craneLib.cargoClippy (b.workspaceCommon // {
            cargoArtifacts = b.cargoArtifactsDev;
            CARGO_PROFILE = "";
            pname = "alakir-clippy-alakir";
            doInstallCargoArtifacts = false;
            installPhaseCommand = ''mkdir -p "$out"'';
            cargoClippyExtraArgs = "-p alakir --no-deps --all-targets -- -D warnings";
          });

          tests-core-raft = b.mkTestSuite {
            name = "tests-core-raft";
            testBins = b.coreTestBins;
            bins = b.coreTestSuites.tests-core-raft;
          };

          tests-core-storage = b.mkTestSuite {
            name = "tests-core-storage";
            testBins = b.coreTestBins;
            bins = b.coreTestSuites.tests-core-storage;
          };

          tests-e2e-do = b.mkTestSuite {
            name = "tests-e2e-do";
            testBins = b.alakirTestBins;
            bins = b.alakirTestSuites.tests-e2e-do;
            env.ALAKIR_DO_ACTORS_WASM = "${b.doActorsWasm}/lib/alakir_do_actors.wasm";
          };

          tests-e2e-pg = b.mkTestSuite {
            name = "tests-e2e-pg";
            testBins = b.alakirTestBins;
            bins = b.alakirTestSuites.tests-e2e-pg;
            env.ALAKIR_SLT_DIR = "${./crates/alakir/tests/slt}";
          };

          tests-e2e-cluster = b.mkTestSuite {
            name = "tests-e2e-cluster";
            testBins = b.alakirTestBins;
            bins = b.alakirTestSuites.tests-e2e-cluster;
            env.ALAKIR_DO_ACTORS_WASM = "${b.doActorsWasm}/lib/alakir_do_actors.wasm";
          };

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
            "checks.aarch64-linux.clippy-core"
            "checks.aarch64-linux.clippy-alakir"
            "checks.aarch64-linux.tests-core-raft"
            "checks.aarch64-linux.tests-core-storage"
            "checks.aarch64-linux.tests-e2e-do"
            "checks.aarch64-linux.tests-e2e-pg"
            "checks.aarch64-linux.tests-e2e-cluster"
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
        {
          name = "deploy-upcloud";
          only_ref = "refs/heads/main";
          needs = [
            "checks.x86_64-linux.fmt"
            "checks.x86_64-linux.ui-syntax"
            "checks.x86_64-linux.clippy-core"
            "checks.x86_64-linux.clippy-alakir"
            "checks.x86_64-linux.tests-core-raft"
            "checks.x86_64-linux.tests-core-storage"
            "checks.x86_64-linux.tests-e2e-do"
            "checks.x86_64-linux.tests-e2e-pg"
            "checks.x86_64-linux.tests-e2e-cluster"
            "checks.x86_64-linux.build"
            "checks.x86_64-linux.canary"
            "checks.x86_64-linux.deploy-aws"
          ];
          store_path = "checks.x86_64-linux.deploy-aws";
          exec = [ "bin/alakir-deploy-aws" ];
          env = {
            AWS_NODES = "10.20.1.10 10.20.1.11 10.20.1.12";
          };
          secret_env = {
            AWS_DEPLOY_SSH_KEY = "ci/upcloud_deploy_ssh_key";
          };
          placement = { };
          system = "x86_64-linux";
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
