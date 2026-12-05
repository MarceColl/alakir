#!/usr/bin/env bash
set -euo pipefail

# Install NixOS + Alakir onto all 3 UpCloud nodes via nixos-anywhere + disko.
# Uses local `nix` when available, otherwise runs inside `nixos/nix` via Docker.
#
# Usage:
#   ./install.sh              # installs node-1, then node-2 and node-3
#   ./install.sh node-1       # install a single node

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

if [ ! -d ".generated/nixos" ] || [ ! -d ".generated/extra" ]; then
  echo "Run 'tofu apply' first so .generated/nixos and .generated/extra exist." >&2
  exit 1
fi

NODES=("$@")
if [ "${#NODES[@]}" -eq 0 ]; then
  NODES=("node-1" "node-2" "node-3")
fi

IPS_JSON="$(tofu output -json node_public_ips)"

run_nixos_anywhere() {
  local node="$1"
  local ip="$2"
  local stage_dir="$3"

  local ssh_opts=(
    --ssh-option "StrictHostKeyChecking=no"
    --ssh-option "UserKnownHostsFile=/dev/null"
  )

  if command -v nix >/dev/null 2>&1; then
    nix --extra-experimental-features "nix-command flakes" \
      run github:nix-community/nixos-anywhere -- \
      --flake ".generated/nixos#${node}" \
      --extra-files "$stage_dir" \
      --build-on-remote \
      "${ssh_opts[@]}" \
      --target-host "root@${ip}"
  elif command -v docker >/dev/null 2>&1; then
    local ssh_args=()
    if [ -f "${HOME}/.ssh/id_ed25519" ]; then
      ssh_opts+=(--ssh-option "IdentityFile=/root/.ssh/id_ed25519")
    elif [ "$(uname -s)" = "Darwin" ]; then
      ssh_args+=(-v "/run/host-services/ssh-auth.sock:/ssh-agent" -e "SSH_AUTH_SOCK=/ssh-agent")
    elif [ -n "${SSH_AUTH_SOCK:-}" ] && [ -S "${SSH_AUTH_SOCK}" ]; then
      ssh_args+=(-v "${SSH_AUTH_SOCK}:/ssh-agent" -e "SSH_AUTH_SOCK=/ssh-agent")
    fi
    docker run --rm \
      -v "$SCRIPT_DIR:/work" \
      -v "$stage_dir:/stage:ro" \
      -v "${HOME}/.ssh:/host-ssh:ro" \
      "${ssh_args[@]}" \
      -w /work \
      nixos/nix \
      sh -c '
        set -eu
        mkdir -p /root/.ssh && chmod 700 /root/.ssh
        cp /host-ssh/id_ed25519 /root/.ssh/id_ed25519 && chmod 600 /root/.ssh/id_ed25519
        [ -f /host-ssh/id_ed25519.pub ] && cp /host-ssh/id_ed25519.pub /root/.ssh/id_ed25519.pub
        exec nix --extra-experimental-features "nix-command flakes" \
          run github:nix-community/nixos-anywhere -- "$@"
      ' nixos-anywhere \
      --flake ".generated/nixos#${node}" \
      --extra-files /stage \
      --build-on-remote \
      "${ssh_opts[@]}" \
      --target-host "root@${ip}"
  else
    echo "Neither 'nix' nor 'docker' found in PATH." >&2
    exit 1
  fi
}

install_node() {
  local node="$1"
  local ip
  ip="$(printf '%s' "$IPS_JSON" | python3 -c "import json,sys; print(json.load(sys.stdin)[sys.argv[1]])" "$node")"

  local stage_dir="$SCRIPT_DIR/.generated/stage-${node}"
  rm -rf "$stage_dir"
  mkdir -p "$stage_dir"
  trap 'rm -rf "$stage_dir"' RETURN

  # Stage secret env files (0600, never in /nix/store) + /etc/nixos flake for CI rolling deploys
  mkdir -p "$stage_dir/var/lib/alakir" "$stage_dir/etc/nixos"
  cp .generated/extra/var/lib/alakir/s3.env "$stage_dir/var/lib/alakir/s3.env"
  cp .generated/extra/var/lib/alakir/bootstrap.env "$stage_dir/var/lib/alakir/bootstrap.env"
  chmod 0600 "$stage_dir/var/lib/alakir/s3.env" "$stage_dir/var/lib/alakir/bootstrap.env"

  cp .generated/nixos/disko-config.nix "$stage_dir/etc/nixos/disko-config.nix"
  cp ".generated/nixos/${node}.nix" "$stage_dir/etc/nixos/configuration.nix"
  sed "s|node-1 = mkNode ./node-1.nix;|alakir = mkNode ./configuration.nix;|; /node-2 =/d; /node-3 =/d" \
    .generated/nixos/flake.nix > "$stage_dir/etc/nixos/flake.nix"

  echo "==> Installing NixOS + Alakir on ${node} (${ip})..."
  run_nixos_anywhere "$node" "$ip" "$stage_dir"
  echo "==> ${node} (${ip}) installed!"
}

for node in "${NODES[@]}"; do
  install_node "$node"
done

echo ""
echo "==> Done! Verify your cluster:"
echo "  export ALAKIR_API=\$(tofu output -raw api_url)"
echo "  export ALAKIR_TOKEN=\$(tofu output -raw api_token)"
echo "  curl -sH \"Authorization: Bearer \$ALAKIR_TOKEN\" \"\$ALAKIR_API/v1/state\" | jq .nodes"
