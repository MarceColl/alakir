#!/bin/sh
set -eu
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$ROOT"
cargo zigbuild --release --bin alakir --target x86_64-unknown-linux-gnu.2.36
cp target/x86_64-unknown-linux-gnu/release/alakir kinoko/postgres/alakir
echo "Built kinoko/postgres/alakir ($(du -h kinoko/postgres/alakir | awk '{print $1}'))"
