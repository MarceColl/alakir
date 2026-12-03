#!/usr/bin/env bash
set -euo pipefail

if [ "$#" -lt 1 ]; then
  echo "usage: $0 <workload>" >&2
  exit 2
fi

WORKLOAD="$1"
WORKLOAD_DIR="kinoko/${WORKLOAD}"
KINOKO_URL="${KINOKO_URL:-https://kinoko.sh}"
KINOKO_URL="${KINOKO_URL%/}"
KINOKO_SYSTEM="${KINOKO_SYSTEM:-alakir}"
KINOKO_MINUTES="${KINOKO_MINUTES:-10}"
KINOKO_POLL_SECS="${KINOKO_POLL_SECS:-15}"
KINOKO_MAX_RETRIES="${KINOKO_MAX_RETRIES:-2}"

if [ -z "${KINOKO_API_KEY:-}" ]; then
  echo "error: KINOKO_API_KEY is required" >&2
  exit 2
fi

if [ ! -d "$WORKLOAD_DIR" ]; then
  echo "error: workload directory not found: $WORKLOAD_DIR" >&2
  exit 2
fi

ACTIVE_RUN_ID=""
cleanup() {
  if [ -n "$ACTIVE_RUN_ID" ]; then
    echo "==> Cancelling active Kinoko run $ACTIVE_RUN_ID due to signal..." >&2
    kinoko cancel "$ACTIVE_RUN_ID" >/dev/null 2>&1 || true
    ACTIVE_RUN_ID=""
  fi
}
trap cleanup INT TERM

echo "==> Checking workload $WORKLOAD_DIR"
kinoko check "$WORKLOAD_DIR"

echo "==> Pushing workload ${KINOKO_SYSTEM}/${WORKLOAD} to ${KINOKO_URL}"
WORKLOAD_ID=$(kinoko push "$WORKLOAD_DIR" --system "$KINOKO_SYSTEM" --name "$WORKLOAD" | awk 'NF {last=$1} END {print last}')
if [ -z "$WORKLOAD_ID" ]; then
  echo "error: kinoko push did not return a workload ID" >&2
  exit 1
fi
echo "==> Workload ID: $WORKLOAD_ID"

attempt=0
max_attempts=$((1 + KINOKO_MAX_RETRIES))
outcome=""
detail=""
seed=""
RUN_ID=""

while [ "$attempt" -lt "$max_attempts" ]; do
  attempt=$((attempt + 1))
  echo "==> Starting run (attempt ${attempt}/${max_attempts}, ${KINOKO_MINUTES} min)..."

  # Retry starting if another run is briefly holding one of the 2 concurrent slots.
  start_try=0
  RUN_ID=""
  while [ "$start_try" -lt 10 ]; do
    start_try=$((start_try + 1))
    set +e
    start_out=$(kinoko run "$WORKLOAD_ID" --minutes "$KINOKO_MINUTES" 2>&1)
    start_rc=$?
    set -e
    if [ "$start_rc" -eq 0 ]; then
      RUN_ID=$(printf '%s\n' "$start_out" | awk 'NF {last=$1} END {print last}')
      break
    fi
    echo "kinoko run failed (try ${start_try}/10): $start_out" >&2
    if printf '%s' "$start_out" | grep -qiE "at most|concurrent|already|no machine|try again|429|503"; then
      sleep 30
    else
      exit "$start_rc"
    fi
  done

  if [ -z "$RUN_ID" ]; then
    echo "error: failed to start Kinoko run after retries" >&2
    exit 1
  fi

  ACTIVE_RUN_ID="$RUN_ID"
  echo "==> Run ID: $RUN_ID"
  echo "==> URL: ${KINOKO_URL}/runs/${RUN_ID}"

  start_epoch=$(date +%s)
  last_phase=""
  last_log_epoch=0
  outcome=""
  detail=""
  seed=""

  while true; do
    sleep "$KINOKO_POLL_SECS"
    now_epoch=$(date +%s)
    elapsed=$((now_epoch - start_epoch))

    set +e
    resp=$(curl -fsSL -H "Authorization: Bearer ${KINOKO_API_KEY}" "${KINOKO_URL}/api/runs/${RUN_ID}" 2>&1)
    curl_rc=$?
    set -e
    if [ "$curl_rc" -ne 0 ]; then
      echo "[${elapsed}s] transient poll error: $resp" >&2
      continue
    fi

    outcome=$(printf '%s' "$resp" | jq -r '.run.outcome // empty')
    phase=$(printf '%s' "$resp" | jq -r '.run.phase // "running"')
    detail=$(printf '%s' "$resp" | jq -r '.run.detail // empty')
    seed=$(printf '%s' "$resp" | jq -r '.run.seed // empty')

    if [ -n "$outcome" ]; then
      echo "[${elapsed}s] finished: outcome=${outcome}${detail:+ detail=${detail}}"
      break
    fi

    if [ "$phase" != "$last_phase" ] || [ $((now_epoch - last_log_epoch)) -ge 60 ]; then
      echo "[${elapsed}s] phase=${phase}"
      last_phase="$phase"
      last_log_epoch="$now_epoch"
    fi
  done

  ACTIVE_RUN_ID=""

  echo "==> Kinoko report for ${RUN_ID}:"
  report=$(kinoko show "$RUN_ID" 2>&1 || true)
  printf '%s\n' "$report"

  if [ "$outcome" = "error" ] && [ "$attempt" -lt "$max_attempts" ]; then
    if printf '%s' "$detail" | grep -qiE "no exit file|no machine is free"; then
      echo "==> Transient Kinoko infrastructure error (${detail}); retrying in 60s..." >&2
      sleep 60
      continue
    fi
  fi
  break
done

if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
  {
    echo "### Kinoko DST: \`${KINOKO_SYSTEM}/${WORKLOAD}\`"
    echo ""
    echo "| Field | Value |"
    echo "| --- | --- |"
    echo "| Outcome | \`${outcome}\` |"
    echo "| Minutes | \`${KINOKO_MINUTES}\` |"
    echo "| Seed | \`${seed}\` |"
    echo "| Run | [\`${RUN_ID}\`](${KINOKO_URL}/runs/${RUN_ID}) |"
    if [ -n "$detail" ]; then
      echo "| Detail | ${detail} |"
    fi
    echo ""
  } >> "$GITHUB_STEP_SUMMARY"
fi

if [ "$outcome" != "pass" ]; then
  echo "::error::Kinoko ${KINOKO_SYSTEM}/${WORKLOAD} ended with outcome=${outcome} (${KINOKO_URL}/runs/${RUN_ID})"
  exit 1
fi

echo "==> Kinoko ${KINOKO_SYSTEM}/${WORKLOAD} PASSED!"
