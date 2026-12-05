#!/usr/bin/env python3
"""Unified global Kinoko DST aggregator for all 5 Alakir subsystems + mixed-version rolling upgrades:
  - Temporal (port 9000): Go SDK workflows, retries, signals, child WFs, S3 wake, schedules
  - CI (port 9001): First-Class Nix DAG CI, isolated JobRuns, hash leases, /nix-cache, GitHub App
  - Durable Objects (port 9002): Elm-Wasm DOs, cross-shard Bank, alarms, forks, S3 packfiles, Raft backups
  - Chubby (port 9003): Core Raft strict-serializable CAS-KV + monotonic leases
  - Postgres (port 9004): Mini-Neon Safekeeper + PageServer + pgwire + CoW branches + dynamic n4 owner
  - Rolling Upgrades (agents n1..n4:7499): mixed-version prev <-> next switches under live chaos
"""
import concurrent.futures
import json
import os
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PORTS = {
    "tm": 9000,
    "ci": 9001,
    "do": 9002,
    "ch": 9003,
    "pg": 9004,
}
PORT = int(os.environ.get("GLOBAL_DRIVER_PORT", "9005"))
NODES = [n.strip() for n in os.environ.get("ALAKIR_NODES", "n1:7400,n2:7400,n3:7400").split(",") if n.strip()]
NODE_AGENTS = [a.strip() for a in os.environ.get("NODE_AGENTS", "n1:7499,n2:7499,n3:7499,n4:7499").split(",") if a.strip()]
API_TOKEN = os.environ.get("API_TOKEN", "kinoko-global-api-0001")

POOL = concurrent.futures.ThreadPoolExecutor(max_workers=36)
LOCK = threading.Lock()
OBS_COMPUTE_LOCK = threading.Lock()
SWITCH_LOCKS = [threading.Lock() for _ in range(max(len(NODE_AGENTS), 4))]

READY_DONE = {k: False for k in PORTS}
LAST_SUB_OBS = {}
LAST_GLOBAL_OBS = None
LAST_GLOBAL_TS = 0.0
PG_COSTS_TRACKED = False

# Rolling cluster upgrade / rollback state (n1..n4)
# ALLOWED_VERSIONS[i] holds the set of valid versions for voter i (`{"prev"}`, `{"next"}`, or
# `{"prev", "next"}` when an in-flight /switch lost its HTTP reply to a fault and may or may
# not have persisted before crash). `n4` (idx=3) is excluded from persistence mismatch because
# `cluster_node_remove` intentionally wipes `/data` on `n4`.
ALLOWED_VERSIONS = {0: {"prev"}, 1: {"prev"}, 2: {"prev"}, 3: {"prev", "next"}}
OBSERVED_VERSIONS = {0: "prev", 1: "prev", 2: "prev", 3: "prev"}
SWITCH_EPOCH = {0: 0, 1: 0, 2: 0, 3: 0}
SWITCH_IN_FLIGHT = {0: 0, 1: 0, 2: 0, 3: 0}
UPGRADES_OK = 0
ROLLBACKS_OK = 0
UPGRADE_VERSION_MISMATCH_VIOLATION = 0
MIXED_VERSION_OPS_BASELINE = None
MIXED_VERSION_OPS_OK = 0
FULL_UPGRADE_CONVERGED = 0
SEEN_ALL_NEXT_ZERO_RUN_LEASES = False
POST_UPGRADE_RUN_LEASE_VIOLATION = 0


def _http(port: int, method: str, path: str, timeout: float = 10.0) -> tuple[int | None, object]:
    url = f"http://127.0.0.1:{port}{path}"
    req = urllib.request.Request(url, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read()
            try:
                body = json.loads(raw.decode("utf-8")) if raw else None
            except Exception:
                body = raw.decode("utf-8", errors="replace")
            return r.status, body
    except urllib.error.HTTPError as e:
        raw = e.read()
        try:
            body = json.loads(raw.decode("utf-8")) if raw else None
        except Exception:
            body = raw.decode("utf-8", errors="replace")
        return e.code, body
    except Exception as e:
        return None, {"error": str(e)}


def _agent_http(agent: str, method: str, path: str, payload=None, timeout: float = 4.0) -> tuple[int | None, object]:
    url = f"http://{agent}{path}"
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Content-Type": "application/json"} if data is not None else {}
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read()
            try:
                body = json.loads(raw.decode("utf-8")) if raw else None
            except Exception:
                body = raw.decode("utf-8", errors="replace")
            return r.status, body
    except urllib.error.HTTPError as e:
        raw = e.read()
        try:
            body = json.loads(raw.decode("utf-8")) if raw else None
        except Exception:
            body = raw.decode("utf-8", errors="replace")
        return e.code, body
    except Exception as e:
        return None, {"error": str(e)}


def _action_switch_node(node_idx: int, target_version: str) -> tuple[int, dict]:
    global UPGRADES_OK, ROLLBACKS_OK
    if node_idx < 0 or node_idx >= len(NODE_AGENTS):
        return 400, {"error": f"invalid node_idx {node_idx}"}
    # If the requested node is already at target_version, advance another eligible node so
    # rolling upgrades reach 3/3 voters quickly instead of spending 75% of calls on no-ops.
    with LOCK:
        if OBSERVED_VERSIONS.get(node_idx) == target_version:
            candidates = (0, 1, 2, 3) if target_version == "next" else (0, 1, 2)
            alt = next((i for i in candidates if OBSERVED_VERSIONS.get(i) != target_version), None)
            if alt is not None:
                node_idx = alt
    agent = NODE_AGENTS[node_idx]
    lock = SWITCH_LOCKS[node_idx]
    if not lock.acquire(blocking=False):
        return 409, {"error": f"switch already in flight on node {node_idx}"}
    with LOCK:
        SWITCH_EPOCH[node_idx] += 1
        SWITCH_IN_FLIGHT[node_idx] += 1
        # During the switch (or if a fault cuts the HTTP reply after disk persist), either version is valid.
        ALLOWED_VERSIONS[node_idx] = {"prev", "next"}
    try:
        st, body = _agent_http(agent, "POST", "/switch", {"version": target_version}, timeout=6.5)
        if st == 200 and isinstance(body, dict) and body.get("ok"):
            with LOCK:
                SWITCH_EPOCH[node_idx] += 1
                if node_idx in (0, 1, 2):
                    ALLOWED_VERSIONS[node_idx] = {target_version}
                OBSERVED_VERSIONS[node_idx] = target_version
                if body.get("switched"):
                    if target_version == "next":
                        UPGRADES_OK += 1
                    else:
                        ROLLBACKS_OK += 1
            return 200, body
        with LOCK:
            SWITCH_EPOCH[node_idx] += 1
        return 503, {"transient": body, "status": st}
    finally:
        with LOCK:
            SWITCH_IN_FLIGHT[node_idx] = max(0, SWITCH_IN_FLIGHT[node_idx] - 1)
        lock.release()


def _poll_agent_versions() -> tuple[dict[int, int], dict[int, str]]:
    with LOCK:
        epochs_before = dict(SWITCH_EPOCH)
    futs = {
        idx: POOL.submit(_agent_http, agent, "GET", "/health", None, 1.0)
        for idx, agent in enumerate(NODE_AGENTS)
    }
    done, _ = concurrent.futures.wait(futs.values(), timeout=1.3)
    seen = {}
    for idx, f in futs.items():
        if f in done:
            try:
                st, body = f.result(timeout=0)
                if st == 200 and isinstance(body, dict) and body.get("version") in ("prev", "next"):
                    seen[idx] = body["version"]
            except Exception:
                pass
    return epochs_before, seen


def _check_pg_costs():
    global PG_COSTS_TRACKED
    with LOCK:
        if PG_COSTS_TRACKED:
            return True
    for node in NODES:
        req = urllib.request.Request(
            f"http://{node}/v1/costs",
            headers={"Authorization": f"Bearer {API_TOKEN}"},
            method="GET",
        )
        try:
            with urllib.request.urlopen(req, timeout=1.2) as r:
                if r.status == 200:
                    data = json.loads(r.read().decode("utf-8"))
                    pg = ((data.get("cluster_total") or {}).get("by_subsystem") or {}).get("postgres") or {}
                    if (
                        int(pg.get("puts", 0))
                        + int(pg.get("gets", 0))
                        + int(pg.get("range_gets", 0))
                        + int(pg.get("lists", 0))
                    ) > 0:
                        with LOCK:
                            PG_COSTS_TRACKED = True
                        return True
        except Exception:
            continue
    return False


def _cap(d: dict, key: str, hi: int) -> int:
    return min(int(d.get(key, 0) or 0), hi)


def _viol(d: dict, key: str) -> int:
    return int(d.get(key, 0) or 0)


def _bool(d: dict, key: str) -> bool:
    return bool(d.get(key, False))


def build_global_obs() -> dict:
    global LAST_GLOBAL_OBS, LAST_GLOBAL_TS
    now = time.monotonic()
    with LOCK:
        if LAST_GLOBAL_OBS is not None and (now - LAST_GLOBAL_TS) < 0.15:
            return LAST_GLOBAL_OBS
    with OBS_COMPUTE_LOCK:
        now = time.monotonic()
        with LOCK:
            if LAST_GLOBAL_OBS is not None and (now - LAST_GLOBAL_TS) < 0.15:
                return LAST_GLOBAL_OBS
        res = _compute_global_obs()
        with LOCK:
            LAST_GLOBAL_OBS = res
            LAST_GLOBAL_TS = time.monotonic()
        return res


def _compute_global_obs() -> dict:
    global UPGRADE_VERSION_MISMATCH_VIOLATION, MIXED_VERSION_OPS_BASELINE, MIXED_VERSION_OPS_OK
    global FULL_UPGRADE_CONVERGED, SEEN_ALL_NEXT_ZERO_RUN_LEASES, POST_UPGRADE_RUN_LEASE_VIOLATION

    futs = {k: POOL.submit(_http, port, "GET", "/observe", 4.0) for k, port in PORTS.items()}
    pg_cost_fut = POOL.submit(_check_pg_costs)
    ver_fut = POOL.submit(_poll_agent_versions)

    sub = {}
    all_fresh = True
    done, _ = concurrent.futures.wait(futs.values(), timeout=4.5)
    for k, f in futs.items():
        if f in done:
            try:
                st, body = f.result(timeout=0)
            except Exception:
                st, body = None, None
        else:
            st, body = None, None
        if st == 200 and isinstance(body, dict):
            sub[k] = body
            with LOCK:
                LAST_SUB_OBS[k] = body
        else:
            all_fresh = False
            with LOCK:
                sub[k] = dict(LAST_SUB_OBS.get(k) or {})

    try:
        pg_costs_tracked = bool(pg_cost_fut.result(timeout=1.5))
    except Exception:
        with LOCK:
            pg_costs_tracked = PG_COSTS_TRACKED

    try:
        epochs_before, seen_versions = ver_fut.result(timeout=1.5)
    except Exception:
        epochs_before, seen_versions = {}, {}

    ci = sub["ci"]
    do = sub["do"]
    ch = sub["ch"]
    pg = sub["pg"]
    tm = sub["tm"]

    # Unified convergence across all 5 subsystems (zero active CI leases, all DOs flushed, Raft backup synced).
    converged = (
        all_fresh
        and _bool(ci, "converged")
        and _bool(do, "converged")
        and _bool(do, "all_dos_flushed_to_s3")
        and _bool(do, "raft_backup_synced")
        and _bool(ch, "has_leader")
        and _bool(ch, "leader_ready")
        and _bool(ch, "converged")
        and _bool(pg, "converged")
        and _cap(ci, "active_ci_leases", 1) == 0
    )

    total_ops = (
        int(ci.get("cold_runs_passed", 0) or 0)
        + int(do.get("acked_updates", 0) or 0)
        + int(ch.get("kv_acked_total", 0) or 0)
        + int(pg.get("acked_writes", 0) or 0)
        + int(tm.get("hello_ok", 0) or 0)
    )
    ci_active_run_leases = _cap(ci, "active_run_leases", 1)

    with LOCK:
        for idx, ver in seen_versions.items():
            # Only update/validate version if no /switch is active or overlapped this /health poll!
            if SWITCH_IN_FLIGHT.get(idx, 0) > 0 or epochs_before.get(idx) != SWITCH_EPOCH.get(idx):
                continue
            OBSERVED_VERSIONS[idx] = ver
            if idx in (0, 1, 2):
                allowed = ALLOWED_VERSIONS.get(idx, {"prev", "next"})
                if ver not in allowed:
                    UPGRADE_VERSION_MISMATCH_VIOLATION += 1
                elif len(allowed) > 1:
                    # Resolve ambiguous post-fault switch to the durable persisted version on disk.
                    ALLOWED_VERSIONS[idx] = {ver}
        upgraded_voters = sum(1 for i in (0, 1, 2) if OBSERVED_VERSIONS.get(i) == "next")
        all_voters_next = upgraded_voters == 3
        is_mixed = 1 <= upgraded_voters <= 2
        if is_mixed:
            if MIXED_VERSION_OPS_BASELINE is None:
                MIXED_VERSION_OPS_BASELINE = total_ops
            elif total_ops > MIXED_VERSION_OPS_BASELINE:
                MIXED_VERSION_OPS_OK = 1
        if all_voters_next and converged:
            FULL_UPGRADE_CONVERGED = 1
        if all_voters_next:
            if ci_active_run_leases == 0:
                SEEN_ALL_NEXT_ZERO_RUN_LEASES = True
            elif SEEN_ALL_NEXT_ZERO_RUN_LEASES:
                POST_UPGRADE_RUN_LEASE_VIOLATION += 1
        n0_next = OBSERVED_VERSIONS.get(0) == "next"
        n1_next = OBSERVED_VERSIONS.get(1) == "next"
        n2_next = OBSERVED_VERSIONS.get(2) == "next"
        n3_next = OBSERVED_VERSIONS.get(3) == "next"
        upgrades_ok = min(UPGRADES_OK, 4)
        rollbacks_ok = min(ROLLBACKS_OK, 2)
        ver_mismatch_viol = UPGRADE_VERSION_MISMATCH_VIOLATION
        mixed_ops_ok = MIXED_VERSION_OPS_OK
        full_upgrade_ok = FULL_UPGRADE_CONVERGED
        post_upgrade_run_lease_viol = POST_UPGRADE_RUN_LEASE_VIOLATION

    # Coarse 6-axis steering phase: upgrade stage + 5 subsystem stages.
    u_stage = 0 if upgraded_voters == 0 else (1 if upgraded_voters < 3 else 2)
    ci_stage = 0 if _cap(ci, "cold_runs_passed", 1) == 0 else (1 if _cap(ci, "flaky_invalidations_recovered", 1) == 0 else 2)
    do_stage = 0 if _cap(do, "acked_updates", 8) < 2 else (1 if _cap(do, "transfers_completed", 3) < 3 else 2)
    ch_stage = 0 if _cap(ch, "kv_acked_total", 4) < 2 else (1 if _cap(ch, "max_fence_token", 3) < 3 else 2)
    pg_stage = 0 if _cap(pg, "acked_writes", 4) < 2 else (1 if _cap(pg, "tx_transfers_ok", 3) < 3 else 2)
    tm_stage = 0 if _cap(tm, "hello_ok", 2) == 0 else (1 if _cap(tm, "parent_signal_ok", 2) == 0 else 2)
    phase = f"u{u_stage}_c{ci_stage}_d{do_stage}_k{ch_stage}_p{pg_stage}_t{tm_stage}"

    return {
        "phase": phase,
        "converged": converged,
        "has_leader": _bool(ch, "has_leader") and _bool(pg, "has_leader"),
        "leader_ready": _bool(ch, "leader_ready"),
        "n4_in_cluster": _bool(pg, "n4_in_cluster"),
        "pg_costs_tracked": pg_costs_tracked,
        # ── Rolling upgrade & rollback state ──────────────────────────────────
        "upgraded_voters": upgraded_voters,
        "all_voters_next": all_voters_next,
        "n0_next": n0_next,
        "n1_next": n1_next,
        "n2_next": n2_next,
        "n3_next": n3_next,
        "upgrades_ok": upgrades_ok,
        "rollbacks_ok": rollbacks_ok,
        "mixed_version_ops_ok": mixed_ops_ok,
        "full_upgrade_converged": full_upgrade_ok,
        "upgrade_version_mismatch_violation": ver_mismatch_viol,
        "ci_post_upgrade_run_lease_violation": post_upgrade_run_lease_viol,
        # ── CI safety & liveness ──────────────────────────────────────────────
        "ci_nix_cache_auth_violation": _viol(ci, "nix_cache_auth_violation"),
        "ci_pubkey_mismatch_violation": _viol(ci, "pubkey_mismatch_violation"),
        "ci_narinfo_sig_violation": _viol(ci, "narinfo_sig_violation"),
        "ci_stale_narinfo_violation": _viol(ci, "stale_narinfo_violation"),
        "ci_failed_cached_violation": _viol(ci, "failed_cached_violation"),
        "ci_topo_violation": _viol(ci, "topo_violation"),
        "ci_run_lost_violation": _viol(ci, "run_lost_violation"),
        "ci_cas_log_violation": _viol(ci, "cas_log_violation"),
        "ci_cost_violation": _viol(ci, "cost_violation"),
        "ci_job_isolation_violation": _viol(ci, "ci_job_isolation_violation"),
        "ci_effect_after_fail_violation": _viol(ci, "effect_after_fail_violation"),
        "ci_effect_invariant_violation": _viol(ci, "effect_invariant_violation"),
        "ci_bad_webhook_accepted": _viol(ci, "bad_webhook_accepted"),
        "ci_jwt_invalid_violation": _viol(ci, "jwt_invalid_violation"),
        "ci_active_leases": _cap(ci, "active_ci_leases", 1),
        "ci_converged": _bool(ci, "converged"),
        # ── CI bounded reachability / guards ──────────────────────────────────
        "ci_tracked_runs": _cap(ci, "tracked_runs", 12),
        "ci_cold_runs_passed": _cap(ci, "cold_runs_passed", 1),
        "ci_cas_logs_verified": _cap(ci, "cas_logs_verified", 2),
        "ci_warm_cache_hits": _cap(ci, "warm_cache_hits", 1),
        "ci_flaky_runs_failed": _cap(ci, "flaky_runs_failed", 1),
        "ci_flaky_invalidations_recovered": _cap(ci, "flaky_invalidations_recovered", 1),
        "ci_cached_invalidations_ok": _cap(ci, "cached_invalidations_ok", 3),
        "ci_impure_effects_succeeded": _cap(ci, "impure_effects_succeeded", 1),
        "ci_pr_ref_filtered_ok": _cap(ci, "pr_ref_filtered_ok", 1),
        "ci_webhook_runs_started": _cap(ci, "webhook_runs_started", 1),
        "ci_gh_tokens_minted": _cap(ci, "gh_tokens_minted", 1),
        "ci_check_runs_reported": _cap(ci, "check_runs_reported", 2),
        "ci_webhook_reruns_triggered": _cap(ci, "webhook_reruns_triggered", 1),
        "ci_cache_auth_rejects": _cap(ci, "cache_auth_rejects", 1),
        "ci_webhook_hmac_rejects": _cap(ci, "webhook_hmac_rejects", 1),
        "ci_direct_cache_invalidations": _cap(ci, "direct_cache_invalidations", 1),
        "ci_cross_node_runs": _cap(ci, "cross_node_ci_runs", 1),
        "ci_costs_tracked": _bool(ci, "costs_tracked"),
        "ci_idle_zero_gets_verified": _cap(ci, "idle_zero_gets_verified", 1),
        "ci_leases_observed": _cap(ci, "ci_leases_observed", 1),
        "ci_eval_jobs_verified": _cap(ci, "ci_eval_jobs_verified", 1),
        "ci_drv_jobs_verified": _cap(ci, "ci_drv_jobs_verified", 2),
        "ci_concurrent_runs_paired": _cap(ci, "concurrent_runs_paired", 2),
        "ci_concurrent_drv_cache_hits": _cap(ci, "concurrent_drv_cache_hits", 1),
        "ci_cancel_runs_verified": _cap(ci, "cancel_runs_verified", 2),
        # ── Durable Objects safety & liveness ─────────────────────────────────
        "do_split_brain_violation": _viol(do, "split_brain_violation"),
        "do_fence_regression": _viol(do, "fence_regression"),
        "do_zombie_accepted": _viol(do, "zombie_accepted"),
        "do_rpo_lost": _viol(do, "rpo_lost"),
        "do_linearizability_violation": _viol(do, "linearizability_violation"),
        "do_conservation_violation": _viol(do, "conservation_violation"),
        "do_double_credit_violation": _viol(do, "double_credit_violation"),
        "do_atomic_step_violation": _viol(do, "atomic_step_violation"),
        "do_time_travel_violation": _viol(do, "time_travel_violation"),
        "do_fork_isolation_violation": _viol(do, "fork_isolation_violation"),
        "do_alarm_clobber_violation": _viol(do, "alarm_clobber_violation"),
        "do_wasm_isolation_violation": _viol(do, "wasm_isolation_violation"),
        "do_memory_bound_violation": _viol(do, "memory_bound_violation"),
        "do_s3_legacy_timeline_puts": _viol(do, "s3_legacy_timeline_puts"),
        "do_raft_backup_plaintext_leak": _viol(do, "raft_backup_plaintext_leak"),
        "do_raft_backup_regression": _viol(do, "raft_backup_regression"),
        "do_cost_invariant_violation": _viol(do, "cost_invariant_violation"),
        "do_converged": _bool(do, "converged"),
        "do_all_flushed_to_s3": _bool(do, "all_dos_flushed_to_s3"),
        "do_raft_backup_synced": _bool(do, "raft_backup_synced"),
        # ── Durable Objects bounded reachability / guards ─────────────────────
        "do_acked_updates": _cap(do, "acked_updates", 8),
        "do_transfers_completed": _cap(do, "transfers_completed", 3),
        "do_workflows_completed": _cap(do, "workflows_completed", 2),
        "do_alarms_completed": _cap(do, "alarms_completed", 1),
        "do_cold_s3_wakes": _cap(do, "cold_s3_wakes", 2),
        "do_forks_ok": _cap(do, "forks_ok", 4),
        "do_n4_view_ok": _cap(do, "n4_view_ok", 1),
        "do_n4_voter_joins": _cap(do, "n4_voter_joins", 1),
        "do_zombie_rejected": _cap(do, "zombie_rejected", 1),
        "do_wasm_traps_contained": _cap(do, "wasm_traps_contained", 1),
        "do_compactions_ok": _cap(do, "compactions_ok", 1),
        "do_migrations": _cap(do, "do_migrations", 1),
        "do_migrated_updates": _cap(do, "do_migrated_updates", 1),
        "do_s3_pack_puts": _cap(do, "s3_pack_puts", 2),
        "do_s3_manifest_puts": _cap(do, "s3_manifest_puts", 2),
        "do_s3_range_gets": _cap(do, "s3_range_gets", 1),
        "do_s3_deletes": _cap(do, "s3_deletes", 1),
        "do_s3_raft_backup_puts": _cap(do, "s3_raft_backup_puts", 2),
        "do_raft_manual_backups": _cap(do, "raft_manual_backups", 1),
        "do_costs_tracked": _bool(do, "costs_do_and_raft_tracked"),
        "do_max_fence_token": _cap(do, "max_fence_token", 2),
        # ── Chubby safety & liveness ──────────────────────────────────────────
        "ch_election_violation": _viol(ch, "election_violation"),
        "ch_node_id_reuse_violation": _viol(ch, "node_id_reuse_violation"),
        "ch_linearizability_violation": _viol(ch, "linearizability_violation"),
        "ch_race_double_accept": _viol(ch, "race_double_accept"),
        "ch_divergent_version": _viol(ch, "divergent_version"),
        "ch_phantom_value": _viol(ch, "phantom_value"),
        "ch_kv_lost": _viol(ch, "kv_lost"),
        "ch_kv_mismatch": _viol(ch, "kv_mismatch"),
        "ch_stale_cas_accepted": _viol(ch, "stale_cas_accepted"),
        "ch_fence_regression": _viol(ch, "fence_regression"),
        "ch_stale_renew_accepted": _viol(ch, "stale_renew_accepted"),
        "ch_converged": _bool(ch, "converged"),
        # ── Chubby bounded reachability / guards ──────────────────────────────
        "ch_max_term": _cap(ch, "max_term", 2),
        "ch_kv_acked_total": _cap(ch, "kv_acked_total", 4),
        "ch_kv_reads_total": _cap(ch, "kv_reads_total", 3),
        "ch_kv_races_total": _cap(ch, "kv_races_total", 2),
        "ch_max_fence_token": _cap(ch, "max_fence_token", 3),
        # ── Postgres safety & liveness ────────────────────────────────────────
        "pg_rpo_lost": _viol(pg, "rpo_lost"),
        "pg_node_id_reuse_violation": _viol(pg, "node_id_reuse_violation"),
        "pg_conservation_violation": _viol(pg, "conservation_violation"),
        "pg_dirty_read_violation": _viol(pg, "dirty_read_violation"),
        "pg_linearizability_violation": _viol(pg, "linearizability_violation"),
        "pg_divergent_version": _viol(pg, "divergent_version"),
        "pg_phantom_value": _viol(pg, "phantom_value"),
        "pg_branch_isolation_violation": _viol(pg, "branch_isolation_violation"),
        "pg_zombie_accepted": _viol(pg, "zombie_accepted"),
        "pg_fence_regression": _viol(pg, "fence_regression"),
        "pg_index_consistency_violation": _viol(pg, "index_consistency_violation"),
        "pg_join_consistency_violation": _viol(pg, "join_consistency_violation"),
        "pg_time_travel_violation": _viol(pg, "time_travel_violation"),
        "pg_ddl_consistency_violation": _viol(pg, "ddl_consistency_violation"),
        "pg_bulk_consistency_violation": _viol(pg, "bulk_consistency_violation"),
        "pg_converged": _bool(pg, "converged"),
        # ── Postgres bounded reachability / guards ────────────────────────────
        "pg_acked_writes": _cap(pg, "acked_writes", 4),
        "pg_tx_transfers_ok": _cap(pg, "tx_transfers_ok", 3),
        "pg_tx_rollbacks_ok": _cap(pg, "tx_rollbacks_ok", 2),
        "pg_upsert_agg_ok": _cap(pg, "upsert_agg_ok", 2),
        "pg_cas_acked": _cap(pg, "cas_acked", 2),
        "pg_sql_reads": _cap(pg, "sql_reads", 2),
        "pg_branches": _cap(pg, "branches", 3),
        "pg_suspend_wake_ok": _cap(pg, "suspend_wake_ok", 1),
        "pg_compact_gc_ok": _cap(pg, "compact_gc_ok", 1),
        "pg_ddl_ops_ok": _cap(pg, "ddl_ops_ok", 3),
        "pg_ddl_index_toggles_ok": _cap(pg, "ddl_index_toggles_ok", 1),
        "pg_ddl_table_lifecycles_ok": _cap(pg, "ddl_table_lifecycles_ok", 1),
        "pg_bulk_inserts_ok": _cap(pg, "bulk_inserts_ok", 6),
        "pg_node_joins_ok": _cap(pg, "node_joins_ok", 1),
        "pg_n4_sql_ok": _cap(pg, "n4_sql_ok", 1),
        "pg_node_removes_ok": _cap(pg, "node_removes_ok", 1),
        "pg_max_fence_token": _cap(pg, "max_fence_token", 2),
        # ── Temporal safety & liveness ────────────────────────────────────────
        "tm_integrity_violations": _viol(tm, "integrity_violations"),
        "tm_non_retryable_violations": _viol(tm, "non_retryable_violations"),
        "tm_dup_wf_violations": _viol(tm, "dup_wf_violations"),
        "tm_dup_schedule_violations": _viol(tm, "dup_schedule_violations"),
        "tm_split_brain_violations": _viol(tm, "split_brain_violations"),
        # ── Temporal bounded reachability / guards ────────────────────────────
        "tm_pending_parents": _cap(tm, "pending_parents", 3),
        "tm_schedule_ops_ok": _cap(tm, "schedule_ops_ok", 4),
        "tm_hello_ok": _cap(tm, "hello_ok", 2),
        "tm_retry_ok": _cap(tm, "retry_ok", 1),
        "tm_non_retryable_ok": _cap(tm, "non_retryable_ok", 1),
        "tm_parent_signal_ok": _cap(tm, "parent_signal_ok", 2),
        "tm_evicted_wake_ok": _cap(tm, "evicted_wake_ok", 1),
        "tm_failover_observed": _bool(tm, "failover_observed"),
    }


class Handler(BaseHTTPRequestHandler):
    def log_message(self, _fmt, *_args):
        pass

    def _send(self, code: int, payload: object):
        raw = json.dumps(payload).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path == "/health":
            statuses = {}
            for k, port in PORTS.items():
                st, _ = _http(port, "GET", "/health", timeout=1.5)
                statuses[k] = st
            ok = all(v == 200 for v in statuses.values())
            return self._send(200 if ok else 503, {"ok": ok, "subsystems": statuses})

        if parsed.path == "/ready":
            # Bootstrap each subsystem sequentially so Raft doesn't get stampeded at t=0.
            for k in ("ch", "do", "pg", "ci", "tm"):
                with LOCK:
                    done = READY_DONE[k]
                if done:
                    continue
                st, body = _http(PORTS[k], "GET", "/ready", timeout=10.0)
                if st == 200:
                    with LOCK:
                        READY_DONE[k] = True
                else:
                    return self._send(503, {"ready": False, "waiting": k, "status": st, "detail": body})
            return self._send(200, {"ready": True})

        if parsed.path == "/observe":
            return self._send(200, build_global_obs())

        return self._send(404, {"error": f"unknown GET {parsed.path}"})

    def do_POST(self):
        parsed = urllib.parse.urlparse(self.path)
        qs = urllib.parse.parse_qs(parsed.query)
        if parsed.path == "/action/cluster/upgrade":
            node_idx = int(qs.get("node", ["0"])[0])
            st, body = _action_switch_node(node_idx, "next")
            return self._send(st, body)
        if parsed.path == "/action/cluster/rollback":
            node_idx = int(qs.get("node", ["0"])[0])
            st, body = _action_switch_node(node_idx, "prev")
            return self._send(st, body)

        # Route `/action/<subsys>/<action_name>?...` -> `http://127.0.0.1:<port>/action/<action_name>?...`
        parts = parsed.path.split("/", 3)
        if len(parts) == 4 and parts[1] == "action" and parts[2] in PORTS:
            subsys = parts[2]
            action = parts[3]
            qstr = f"?{parsed.query}" if parsed.query else ""
            st, body = _http(PORTS[subsys], "POST", f"/action/{action}{qstr}", timeout=12.0)
            if st is None:
                return self._send(503, {"transient": body})
            return self._send(st, body if isinstance(body, (dict, list)) else {"raw": body})
        return self._send(404, {"error": f"unknown POST {parsed.path}"})


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
