#!/bin/sh
set -eu

DATA_DIR="${DATA_DIR:-/data}"
NODE_NAME="${NODE_NAME:-n1}"
BOOTSTRAP="${BOOTSTRAP:-0}"
JOIN_TOKEN="${JOIN_TOKEN:-kinoko-global-join-0001}"
API_TOKEN="${API_TOKEN:-kinoko-global-api-0001}"
SEED_PEER="${SEED_PEER:-n1:7400}"

mkdir -p "$DATA_DIR" /nix/store

if [ ! -f "$DATA_DIR/node.json" ]; then
  if [ "$BOOTSTRAP" = "1" ]; then
    alakir init \
      --data-dir "$DATA_DIR" \
      --addr "0.0.0.0:7400" \
      --peer-addr "${NODE_NAME}:7401" \
      --join-token "$JOIN_TOKEN" \
      --init-api-token "$API_TOKEN"
  else
    until alakir join \
      --peer "$SEED_PEER" \
      --token "$JOIN_TOKEN" \
      --role voter \
      --data-dir "$DATA_DIR" \
      --addr "0.0.0.0:7400" \
      --peer-addr "${NODE_NAME}:7401"; do
      sleep 0.3
    done
  fi
fi

exec alakir daemon \
  --data-dir "$DATA_DIR" \
  --mock-runtime \
  --ingress-http "0.0.0.0:8080" \
  --temporal-addr "0.0.0.0:7233"
