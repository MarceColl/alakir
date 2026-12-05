#!/usr/bin/env bash
set -euo pipefail

# Build `kinoko/global/alakir-prev` (from PREV_REF, default `HEAD~1`) and
# `kinoko/global/alakir-next` (from current working tree) for x86_64-unknown-linux-gnu.2.36
# so `kinoko/global` exercises real mixed-version rolling cluster upgrades (N-1 -> N).

ROOT_DIR="$(cd "$(dirname "$0")/../.." && pwd)"
PREV_REF="${1:-HEAD~1}"
TARGET="${CARGO_BUILD_TARGET:-x86_64-unknown-linux-gnu.2.36}"

TARGET_DIR="${TARGET%%.*}"

cd "$ROOT_DIR"

echo "==> Building alakir-next from working tree ($TARGET)..."
CARGO_INCREMENTAL=0 cargo zigbuild --release --bin alakir --target "$TARGET"
cp "target/${TARGET_DIR}/release/alakir" "kinoko/global/alakir-next"
cp "target/${TARGET_DIR}/release/alakir" "kinoko/ci/alakir"

WORKTREE=$(mktemp -d /tmp/alakir-prev-wt.XXXXXX)
cleanup() {
  git worktree remove --force "$WORKTREE" >/dev/null 2>&1 || rm -rf "$WORKTREE"
}
trap cleanup EXIT

echo "==> Checking out PREV_REF=${PREV_REF} into ${WORKTREE}..."
git worktree add --detach "$WORKTREE" "$PREV_REF"

echo "==> Building alakir-prev from ${PREV_REF} (sharing CARGO_TARGET_DIR)..."
(
  cd "$WORKTREE"
  CARGO_TARGET_DIR="${ROOT_DIR}/target" CARGO_INCREMENTAL=0 \
    cargo zigbuild --release --bin alakir --target "$TARGET"
)
cp "target/${TARGET_DIR}/release/alakir" "kinoko/global/alakir-prev"

echo "==> Done:"
ls -lh "kinoko/global/alakir-prev" "kinoko/global/alakir-next"
