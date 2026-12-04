#!/bin/sh
set -eu

# Launch all 5 subsystem drivers on distinct loopback ports inside `client`:
#   9000 -> temporal_driver (Go SDK)
#   9001 -> driver_ci.py (First-Class Nix DAG CI + /nix-cache + mock GitHub App API)
#   9002 -> driver_do.py (Elm-Wasm Durable Objects + Bank + S3 Packing + Raft Backups + Webhook)
#   9003 -> driver_chubby.py (Core Raft CAS-KV + Leases)
#   9004 -> driver_pg.py (Mini-Neon Postgres + CoW Branches + Dynamic n4 owner)
#   9005 -> driver_global.py (Unified /health, /ready, /observe & /action/<subsys>/* aggregator)

/usr/local/bin/temporal_driver &
DRIVER_PORT=9001 python3 /usr/local/bin/driver_ci.py &
DRIVER_PORT=9002 WEBHOOK_BASE="http://client:9002" RAFT_BACKUP_SYNC_SLACK=6 python3 /usr/local/bin/driver_do.py &
DRIVER_PORT=9003 DISABLE_N4_AUTOSTOP=1 python3 /usr/local/bin/driver_chubby.py &
DRIVER_PORT=9004 python3 /usr/local/bin/driver_pg.py &

exec python3 /usr/local/bin/driver_global.py
