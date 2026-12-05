#!/usr/bin/env python3
"""Kinoko DST driver + mock GitHub App API server for First-Class Alakir CI.

Drives a real 3-node Alakir cluster + mock S3 under container kills, SIGSTOP pauses,
network partitions, and S3 cuts while verifying:
  - /nix-cache Bearer/Basic auth & Ed25519 signing consistency across all nodes
  - Cross-node consistent cache invalidation (DELETE /nix-cache/<h>.narinfo & /invalidate)
  - Pure Nix DAG maximal shared-dep cut-points, topological ordering, and RPO=0 run durability
  - Flaky pure check failures are never cached & recover cleanly via /invalidate or GitHub Re-run
  - HMAC-SHA256 webhook verification + real RS256 GitHub App JWT & Check Runs
  - Impure post-build CD effects (only_ref filtering, never cached, JobRun with ALAKIR_CI_OUT_* + secret_env)
  - S3 CAS build log archival & AWS S3 cost tracking (`nix_cache`, `cas`)
"""
import base64
import concurrent.futures
import hashlib
import hmac
import json
import os
import subprocess
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODES = [n.strip() for n in os.environ.get("ALAKIR_NODES", "n1:7400,n2:7400,n3:7400").split(",") if n.strip()]
API_TOKEN = os.environ.get("API_TOKEN", "kinoko-ci-api-0001")
WEBHOOK_SECRET = "whsec_kinoko_dst_ci_secret"
GH_APP_ID = "424242"
GH_INST_ID = 9901
REPO = "kinoko-sh/ci-dst"
NIXBASE32 = "0123456789abcdfghijklmnpqrsvwxyz"

LOCK = threading.Lock()
OBS_POOL = concurrent.futures.ThreadPoolExecutor(max_workers=12)

STATE = {
    "ready": False,
    "expected_pubkey": None,
    "leader_id": None,
    # Tracked runs: run_id -> dict(rev, ref, retried, verified_terminal, verified_effect, is_flaky, start_node, is_warm_candidate)
    "runs": {},
    # Revs that have already completed a Passed run or been retried (so their output hashes legitimately exist in cache)
    "passed_revs": set(),
    "retried_revs": set(),
    "passed_hashes": set(),
    # Recorded GitHub Check Runs: external_id -> dict(check_id, name, status, conclusion, repo)
    "gh_checks": {},
    "next_check_id": 1000,
    "direct_cache_seq": 0,
    # Safety violation counters (MUST stay 0)
    "nix_cache_auth_violation": 0,
    "pubkey_mismatch_violation": 0,
    "narinfo_sig_violation": 0,
    "stale_narinfo_violation": 0,
    "failed_cached_violation": 0,
    "topo_violation": 0,
    "effect_after_fail_violation": 0,
    "effect_invariant_violation": 0,
    "bad_webhook_accepted": 0,
    "jwt_invalid_violation": 0,
    "run_lost_violation": 0,
    "cas_log_violation": 0,
    "cost_violation": 0,
    "postgres_bucket_violation": 0,
    "run_lease_violation": 0,
    "ci_job_isolation_violation": 0,
    # Reachability counters
    "cold_runs_passed": 0,
    "warm_cache_hits": 0,
    "flaky_runs_failed": 0,
    "flaky_invalidations_recovered": 0,
    "cached_invalidations_ok": 0,
    "webhook_runs_started": 0,
    "webhook_reruns_triggered": 0,
    "gh_tokens_minted": 0,
    "check_runs_reported": 0,
    "impure_effects_succeeded": 0,
    "pr_ref_filtered_ok": 0,
    "cache_auth_rejects": 0,
    "webhook_hmac_rejects": 0,
    "direct_cache_invalidations": 0,
    "cross_node_ci_runs": 0,
    "cas_logs_verified": 0,
    "costs_tracked": False,
    "ci_leases_observed": 0,
    "idle_zero_gets_verified": 0,
    "ci_eval_jobs_verified": 0,
    "ci_drv_jobs_verified": 0,
    "verified_ci_job_ids": set(),
    "concurrent_runs_paired": 0,
    "concurrent_drv_cache_hits": 0,
    "cancel_runs_verified": 0,
    # Internal idle-GET / lease tracking (not exposed raw to keep Kinoko state space compact)
    "action_seq": 0,
    "active_ci_leases": 0,
    "idle_last_seq": -1,
    "idle_last_leader": None,
    "idle_last_do_gets": None,
    "idle_zero_ticks": 0,
    # Convergence snapshot
    "healthy_nodes": 0,
    "system_labels_ok": False,
    "all_runs_terminal": True,
    "converged": False,
    "last_obs_ts": 0.0,
}


def nix32_encode(data: bytes) -> str:
    n = len(data)
    out_len = (n * 8 + 4) // 5
    out = []
    for i in range(out_len - 1, -1, -1):
        b = i * 5
        j = b // 8
        k = b % 8
        v = (data[j] >> k) if j < n else 0
        if j + 1 < n and k > 3:
            v |= data[j + 1] << (8 - k)
        out.append(NIXBASE32[v & 0x1F])
    return "".join(out)


def store_hash(seed: str) -> str:
    digest = hashlib.sha256(seed.encode("utf-8")).digest()
    folded = bytearray(20)
    for i, b in enumerate(digest):
        folded[i % 20] ^= b
    return nix32_encode(bytes(folded))


def sha256_nix32(data: bytes) -> str:
    return nix32_encode(hashlib.sha256(data).digest())


def sign_webhook(body: bytes) -> str:
    mac = hmac.new(WEBHOOK_SECRET.encode("utf-8"), body, hashlib.sha256).hexdigest()
    return f"sha256={mac}"


def http_call(node: str, method: str, path: str, body=None, auth=True, extra_headers=None, timeout=4.0):
    url = f"http://{node}{path}"
    headers = {}
    if auth:
        headers["Authorization"] = f"Bearer {API_TOKEN}"
    data = None
    if body is not None:
        if isinstance(body, (dict, list)):
            data = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"
        elif isinstance(body, str):
            data = body.encode("utf-8")
        else:
            data = body
    if extra_headers:
        headers.update(extra_headers)
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            try:
                parsed = json.loads(raw.decode("utf-8")) if raw else None
            except Exception:
                parsed = raw.decode("utf-8", errors="replace")
            return resp.status, parsed, raw
    except urllib.error.HTTPError as e:
        raw = e.read()
        try:
            parsed = json.loads(raw.decode("utf-8")) if raw else None
        except Exception:
            parsed = raw.decode("utf-8", errors="replace")
        return e.code, parsed, raw
    except Exception as e:
        return None, str(e), b""


def get_any_state():
    futs = {OBS_POOL.submit(http_call, node, "GET", "/v1/state", None, True, None, 1.0): node for node in NODES}
    done, _ = concurrent.futures.wait(futs.keys(), timeout=1.2)
    for f in done:
        node = futs[f]
        try:
            st, js, _ = f.result()
            if st == 200 and isinstance(js, dict) and js.get("leader_id") is not None:
                return node, js
        except Exception:
            pass
    return None, None


def get_leader_node():
    futs = {OBS_POOL.submit(http_call, node, "GET", "/v1/state", None, True, None, 1.0): node for node in NODES}
    done, _ = concurrent.futures.wait(futs.keys(), timeout=1.2)
    fallback = (None, None)
    for f in done:
        node = futs[f]
        try:
            st, js, _ = f.result()
            if st == 200 and isinstance(js, dict) and js.get("leader_id") is not None:
                if js.get("is_leader") and js.get("leader_ready"):
                    return node, js
                if fallback[0] is None:
                    fallback = (node, js)
        except Exception:
            pass
    return fallback


def ensure_ready() -> tuple[bool, str]:
    with LOCK:
        if STATE["ready"]:
            return True, "ok"

    # 1. Wait for all 3 nodes to be healthy, agree on a leader, publish system=x86_64-linux, and identical pubkey.
    pubkeys = set()
    leader_node = None
    for node in NODES:
        st, js, _ = http_call(node, "GET", "/v1/state", timeout=2.5)
        if st != 200 or not isinstance(js, dict) or js.get("leader_id") is None:
            return False, f"{node} /v1/state not ready: st={st}"
        nodes_map = js.get("state", {}).get("nodes", {})
        if len(nodes_map) < 3:
            return False, f"{node} only sees {len(nodes_map)} nodes"
        if not all(n.get("status") == "Ready" and n.get("labels", {}).get("system") == "x86_64-linux" for n in nodes_map.values()):
            return False, f"{node} nodes not all Ready+x86_64-linux: {[(k, v.get('status'), v.get('labels')) for k, v in nodes_map.items()]}"
        if js.get("is_leader") and js.get("leader_ready"):
            leader_node = node
        pst, pjs, _ = http_call(node, "GET", "/nix-cache/pubkey", timeout=2.0)
        if pst != 200 or not isinstance(pjs, dict) or not pjs.get("public_key", "").startswith("alakir-1:"):
            return False, f"{node} /nix-cache/pubkey failed: st={pst}"
        pubkeys.add(pjs["public_key"])

    if len(pubkeys) != 1 or leader_node is None:
        return False, f"pubkeys={len(pubkeys)} leader={leader_node}"
    expected_pubkey = next(iter(pubkeys))

    # 2. Generate a fresh 2048-bit RSA private key at runtime & push CI/deploy encrypted secrets.
    pem = subprocess.check_output(
        ["openssl", "genpkey", "-algorithm", "RSA", "-pkeyopt", "rsa_keygen_bits:2048"],
        stderr=subprocess.DEVNULL,
    ).decode("ascii")
    secrets = {
        "ci/github_app_id": GH_APP_ID,
        "ci/github_app_private_key": pem,
        "ci/github_webhook_secret": WEBHOOK_SECRET,
        "ci/github_installation_id": str(GH_INST_ID),
        "deploy/prod_key": "prod-secret-value-99",
    }
    for name, val in secrets.items():
        st, resp, _ = http_call(
            leader_node,
            "PUT",
            f"/v1/secrets/{name}",
            {"value": list(val.encode("utf-8"))},
            timeout=4.0,
        )
        if st != 200:
            return False, f"PUT secret {name} failed: st={st} resp={resp}"

    # Confirm secrets committed in Raft state.
    for _ in range(20):
        st, js, _ = http_call(leader_node, "GET", "/v1/state", timeout=2.0)
        if st == 200 and isinstance(js, dict):
            sec_map = js.get("state", {}).get("secrets", {})
            if all(k in sec_map for k in secrets):
                with LOCK:
                    STATE["expected_pubkey"] = expected_pubkey
                    STATE["ready"] = True
                return True, "ok"
        time.sleep(0.15)
    return False, "secrets did not commit in time"


def verify_run_snapshot(run_id: str, run: dict, node_used: str, cluster_state: dict | None):
    """Verify all safety invariants on a single `CiRunState` snapshot."""
    nodes_map = run.get("nodes") or {}
    status = run.get("status")
    git_ref = run.get("git_ref")

    with LOCK:
        meta = STATE["runs"].get(run_id)
        if meta is None:
            return
        # Track PR ref filtering: on refs/pull/*, effect:deploy-prod must NEVER attach!
        if git_ref and git_ref.startswith("refs/pull/") and status != "Evaluating":
            if "effect:deploy-prod" in nodes_map:
                STATE["effect_invariant_violation"] += 1
            elif status == "Passed" and not meta.get("pr_counted"):
                meta["pr_counted"] = True
                STATE["pr_ref_filtered_ok"] += 1

        # Topological order + impure effect invariants across every node in the DAG!
        for nid, nd in nodes_map.items():
            nst = nd.get("status")
            deps = nd.get("deps") or []
            kind = nd.get("kind") or {}
            is_impure = "ImpureEffect" in kind

            if is_impure and nst == "Cached":
                STATE["effect_invariant_violation"] += 1

            # If a node is Running or Passed, EVERY prerequisite must be Cached or Passed!
            if nst in ("Running", "Passed"):
                for dep_id in deps:
                    dep = nodes_map.get(dep_id)
                    if dep is None or dep.get("status") not in ("Cached", "Passed"):
                        STATE["topo_violation"] += 1
                        if is_impure and dep and dep.get("status") == "Failed":
                            STATE["effect_after_fail_violation"] += 1

            # Check impure effect JobRun details once Passed.
            if is_impure and nst == "Passed" and not meta.get("verified_effect"):
                eff = kind["ImpureEffect"]
                job_id = eff.get("job_run_id")
                if job_id is None:
                    STATE["effect_invariant_violation"] += 1
                elif cluster_state and cluster_state.get("is_leader") and cluster_state.get("leader_ready"):
                    jobs = cluster_state.get("state", {}).get("jobs", {})
                    j = jobs.get(str(job_id))
                    if j is not None:
                        spec = j.get("spec", {})
                        env = spec.get("env", {})
                        sec_env = spec.get("secret_env", {})
                        if (
                            j.get("status") != "Succeeded"
                            or not env.get("ALAKIR_CI_OUT_CLEAN", "").startswith("/nix/store/")
                            or env.get("ALAKIR_CI_REV") != run.get("git_rev")
                            or sec_env.get("DEPLOY_KEY") != "deploy/prod_key"
                        ):
                            STATE["effect_invariant_violation"] += 1
                        else:
                            meta["verified_effect"] = True
                            STATE["impure_effects_succeeded"] += 1

    # Outside lock: verify failed pure nodes are NEVER cached in `/nix-cache` & CAS logs are readable.
    for nid, nd in nodes_map.items():
        nst = nd.get("status")
        kind = nd.get("kind") or {}
        if "PureNix" in kind and nst == "Passed":
            with LOCK:
                for h in kind["PureNix"].get("output_hashes") or []:
                    STATE["passed_hashes"].add(h)
        if "PureNix" in kind and nst == "Failed":
            p = kind["PureNix"]
            # A deterministically failing build (flaky check before retry) MUST NEVER appear in
            # `/nix-cache`. For non-flaky nodes (e.g. `deps`/`clean` failing due to an S3 cut),
            # only assert uncached when no concurrent sibling run on the same `rev` can legitimately
            # upload the passing output hash to `/nix-cache` ahead of committing `CompleteNode(Passed)`.
            with LOCK:
                rev = meta["rev"]
                is_flaky_node = "flaky" in rev and (nd.get("label") or "").endswith(".flaky")
                is_transport_err = (nd.get("error") or "").startswith("worker realise error:")
                sibling_runs = sum(1 for r, m in STATE["runs"].items() if r != run_id and m.get("rev") == rev)
                rev_allowed = (
                    rev in STATE["passed_revs"]
                    or rev in STATE["retried_revs"]
                    or (not is_flaky_node and (sibling_runs > 0 or is_transport_err))
                )
                passed_h = set(STATE["passed_hashes"])
            if not rev_allowed:
                for h in p.get("output_hashes") or []:
                    if h in passed_h:
                        continue
                    cst, _, _ = http_call(node_used, "GET", f"/nix-cache/{h}.narinfo", timeout=2.0)
                    if cst == 200:
                        # Re-check under LOCK after the network call: a concurrent `ci_rerun_flaky`
                        # can have started and legitimately uploaded `--rebuild` while this GET
                        # was blocked across an S3 cut!
                        with LOCK:
                            if (
                                rev not in STATE["passed_revs"]
                                and rev not in STATE["retried_revs"]
                                and h not in STATE["passed_hashes"]
                            ):
                                STATE["failed_cached_violation"] += 1
        if nst in ("Passed", "Failed") and nd.get("log_digest"):
            with LOCK:
                already = nid in meta.setdefault("verified_logs", set())
            if not already:
                enc = urllib.parse.quote(nid, safe="")
                lst, _, lraw = http_call(node_used, "GET", f"/v1/ci/runs/{REPO}/{run_id}/logs/{enc}", timeout=2.5)
                if lst == 200:
                    if len(lraw) == 0:
                        with LOCK:
                            STATE["cas_log_violation"] += 1
                    else:
                        with LOCK:
                            meta["verified_logs"].add(nid)
                            STATE["cas_logs_verified"] += 1

    # Update reachability counters on terminal status.
    if status in ("Passed", "Failed", "Cancelled"):
        with LOCK:
            meta = STATE["runs"].get(run_id)
            if meta is None:
                return
            meta["last_status"] = status
            meta["last_nodes"] = nodes_map
            if status == "Cancelled" and meta.get("cancel_requested") and not meta.get("counted_cancel"):
                meta["counted_cancel"] = True
                STATE["cancel_runs_verified"] += 1
            if status == "Failed" and meta.get("is_flaky") and not meta.get("counted_flaky_fail"):
                meta["counted_flaky_fail"] = True
                STATE["flaky_runs_failed"] += 1
            if status == "Passed":
                STATE["passed_revs"].add(meta["rev"])
                pure_nodes = [n for n in nodes_map.values() if "PureNix" in (n.get("kind") or {})]
                if (
                    meta.get("is_concurrent")
                    and not meta.get("counted_concurrent_hit")
                    and any(n.get("status") == "Cached" for n in pure_nodes)
                ):
                    meta["counted_concurrent_hit"] = True
                    STATE["concurrent_drv_cache_hits"] += 1
                if meta.get("retried") and not meta.get("counted_recovery"):
                    meta["counted_recovery"] = True
                    STATE["flaky_invalidations_recovered"] += 1
                elif not meta.get("counted_pass"):
                    meta["counted_pass"] = True
                    if pure_nodes and all(n.get("status") == "Cached" for n in pure_nodes):
                        STATE["warm_cache_hits"] += 1
                    else:
                        STATE["cold_runs_passed"] += 1


def poll_all_runs(preferred_node: str | None = None):
    st_node, _ = get_leader_node()
    query_node = preferred_node or st_node or NODES[0]
    with LOCK:
        run_ids = list(STATE["runs"].keys())

    if not run_ids:
        with LOCK:
            STATE["all_runs_terminal"] = True
        return

    def _fetch_one(rid: str):
        used = query_node
        st, js, _ = http_call(used, "GET", f"/v1/ci/runs/{REPO}/{rid}", timeout=1.0)
        if st is None or st >= 500:
            for alt in NODES:
                if alt == used:
                    continue
                st, js, _ = http_call(alt, "GET", f"/v1/ci/runs/{REPO}/{rid}", timeout=1.0)
                if st == 200:
                    used = alt
                    break
        return rid, st, js, used

    # Pass 1: Fetch all snapshots in parallel and record every hash that has Passed/Cached in ANY run first,
    # so an S3-cut failure on one run never false-positives against a sibling run that succeeded!
    futs = [OBS_POOL.submit(_fetch_one, rid) for rid in run_ids]
    done, not_done = concurrent.futures.wait(futs, timeout=2.5)
    fetched: list[tuple[str, dict, str]] = []
    all_terminal = len(not_done) == 0
    for f in done:
        try:
            rid, st, js, used = f.result()
        except Exception:
            all_terminal = False
            continue
        if st == 404:
            lnode, lst_state = get_leader_node()
            if lnode and isinstance(lst_state, dict) and lst_state.get("is_leader") and lst_state.get("leader_ready"):
                lst, _, _ = http_call(lnode, "GET", f"/v1/ci/runs/{REPO}/{rid}", timeout=1.2)
                if lst == 404:
                    with LOCK:
                        STATE["run_lost_violation"] += 1
            all_terminal = False
        elif st == 200 and isinstance(js, dict):
            with LOCK:
                for nd in (js.get("nodes") or {}).values():
                    kind = nd.get("kind") or {}
                    if "PureNix" in kind and nd.get("status") in ("Passed", "Cached"):
                        for h in kind["PureNix"].get("output_hashes") or []:
                            STATE["passed_hashes"].add(h)
            fetched.append((rid, js, used))
            if js.get("status") not in ("Passed", "Failed", "Cancelled"):
                all_terminal = False
        else:
            all_terminal = False

    # Read linearizable Core Raft state AFTER Pass 1 (T2 >= T1) so every `Passed` impure effect
    # snapshot is strictly compared against a Core Raft state at least as recent as the DO commit!
    _, cluster_st = get_leader_node()

    # Pass 2: Verify invariants on all fetched snapshots with complete `passed_hashes` & fresh leader state.
    for rid, js, used in fetched:
        verify_run_snapshot(rid, js, used, cluster_st)
    with LOCK:
        STATE["all_runs_terminal"] = all_terminal


def action_run_clean(rev: str, ref: str, node_idx: int):
    node = NODES[node_idx % len(NODES)]
    _, st_before = get_any_state()
    leader_id = st_before.get("leader_id") if isinstance(st_before, dict) else None
    body = {
        "repo": REPO,
        "flake_ref": f"github:{REPO}/{rev}",
        "attrs": [],
        "effects": [],
        "git_rev": rev,
        "git_ref": ref,
        "trigger": "dst:api",
        "installation_id": GH_INST_ID,
        "no_cache": False,
    }
    st, js, _ = http_call(node, "POST", "/v1/ci/runs", body, timeout=6.0)
    if st == 200 and isinstance(js, dict) and js.get("run_id"):
        rid = js["run_id"]
        with LOCK:
            STATE["runs"][rid] = {
                "rev": rev,
                "ref": ref,
                "is_flaky": False,
                "retried": False,
                "last_status": js.get("status"),
                "verified_logs": set(),
            }
            if leader_id is not None and (node_idx % len(NODES)) + 1 != leader_id:
                STATE["cross_node_ci_runs"] += 1
        return 200, {"run_id": rid, "node": node}
    return 503, {"transient": js}


def action_webhook_push(rev: str, ref: str, node_idx: int):
    node = NODES[node_idx % len(NODES)]
    payload = json.dumps({
        "ref": ref,
        "after": rev,
        "deleted": False,
        "repository": {"full_name": REPO},
        "installation": {"id": GH_INST_ID},
    }).encode("utf-8")
    sig = sign_webhook(payload)
    st, js, _ = http_call(
        node,
        "POST",
        "/v1/ci/webhooks/github",
        payload,
        auth=False,
        extra_headers={
            "Content-Type": "application/json",
            "X-GitHub-Event": "push",
            "X-Hub-Signature-256": sig,
        },
        timeout=6.0,
    )
    if st == 200 and isinstance(js, dict) and js.get("run_id"):
        rid = js["run_id"]
        with LOCK:
            STATE["webhook_runs_started"] += 1
            STATE["runs"][rid] = {
                "rev": rev,
                "ref": ref,
                "is_flaky": "flaky" in rev,
                "retried": False,
                "last_status": "Evaluating",
                "verified_logs": set(),
            }
        return 200, {"run_id": rid, "node": node}
    return 503, {"transient": js}


def action_rerun_flaky(mode: str, node_idx: int):
    node = NODES[node_idx % len(NODES)]
    poll_all_runs(node)
    target_rid = None
    flaky_nid = None
    with LOCK:
        for rid, meta in STATE["runs"].items():
            if meta.get("last_status") == "Failed":
                for nid, nd in (meta.get("last_nodes") or {}).items():
                    if nd.get("status") == "Failed":
                        target_rid = rid
                        flaky_nid = nid
                        break
            if target_rid:
                break
    if not target_rid:
        return 200, {"noop": "no failed run"}

    # Record intent BEFORE sending the HTTP request so concurrent `/observe` polls (or a dropped
    # response after server-side `InvalidateAndRetry` commits) never false-positive when the
    # `--rebuild` attempt legitimately uploads the passing output hash to `/nix-cache`.
    with LOCK:
        STATE["retried_revs"].add(STATE["runs"][target_rid]["rev"])

    ext_id = f"{target_rid}|{flaky_nid}"
    if mode == "webhook" and flaky_nid:
        payload = json.dumps({
            "action": "rerequested",
            "repository": {"full_name": REPO},
            "check_run": {"external_id": ext_id},
        }).encode("utf-8")
        st, js, _ = http_call(
            node,
            "POST",
            "/v1/ci/webhooks/github",
            payload,
            auth=False,
            extra_headers={
                "Content-Type": "application/json",
                "X-GitHub-Event": "check_run",
                "X-Hub-Signature-256": sign_webhook(payload),
            },
            timeout=6.0,
        )
        if st == 200:
            with LOCK:
                STATE["runs"][target_rid]["retried"] = True
                STATE["runs"][target_rid]["last_status"] = "Running"
                STATE["retried_revs"].add(STATE["runs"][target_rid]["rev"])
                STATE["webhook_reruns_triggered"] += 1
            return 200, {"retried_via": "webhook", "run_id": target_rid}
        return 503, {"transient": js}

    st, js, _ = http_call(
        node,
        "POST",
        f"/v1/ci/runs/{REPO}/{target_rid}/invalidate",
        {"node_ids": [], "all": False},
        timeout=6.0,
    )
    if st == 200:
        with LOCK:
            STATE["runs"][target_rid]["retried"] = True
            STATE["runs"][target_rid]["last_status"] = "Running"
            STATE["retried_revs"].add(STATE["runs"][target_rid]["rev"])
        return 200, {"retried_via": "api", "run_id": target_rid}
    return 503, {"transient": js}


def action_invalidate_cached(node_idx: int):
    node = NODES[node_idx % len(NODES)]
    poll_all_runs(node)
    target_rid = None
    clean_nid = None
    with LOCK:
        for rid, meta in STATE["runs"].items():
            if meta.get("last_status") == "Passed":
                for nid, nd in (meta.get("last_nodes") or {}).items():
                    if nd.get("label") == "checks.x86_64-linux.clean" and nd.get("status") in ("Cached", "Passed"):
                        target_rid = rid
                        clean_nid = nid
                        break
            if target_rid:
                break
    if not target_rid or not clean_nid:
        return 200, {"noop": "no passed run to invalidate"}
    st, js, _ = http_call(
        node,
        "POST",
        f"/v1/ci/runs/{REPO}/{target_rid}/invalidate",
        {"node_ids": [clean_nid], "all": False},
        timeout=6.0,
    )
    if st == 200 and isinstance(js, dict):
        with LOCK:
            STATE["runs"][target_rid]["last_status"] = "Running"
            STATE["cached_invalidations_ok"] += 1
        return 200, {"invalidated": target_rid, "hashes": js.get("invalidated_hashes")}
    return 503, {"transient": js}


def action_cache_put_delete(i1: int, i2: int):
    n1 = NODES[i1 % len(NODES)]
    n2 = NODES[i2 % len(NODES)]
    with LOCK:
        STATE["direct_cache_seq"] += 1
        seq = STATE["direct_cache_seq"]
    shash = store_hash(f"direct-cache-probe-{seq}")
    payload = f"direct-nar-bytes-{seq}".encode("utf-8")
    h32 = sha256_nix32(payload)
    nar_name = f"{h32}.nar.zst"
    st1, _, _ = http_call(n1, "PUT", f"/nix-cache/nar/{nar_name}", payload, timeout=4.0)
    if st1 != 200:
        return 503, {"transient": f"put nar {st1}"}
    narinfo = (
        f"StorePath: /nix/store/{shash}-probe-{seq}\n"
        f"URL: nar/{nar_name}\n"
        f"Compression: zstd\n"
        f"FileHash: sha256:{h32}\n"
        f"FileSize: {len(payload)}\n"
        f"NarHash: sha256:{h32}\n"
        f"NarSize: {len(payload)}\n"
        f"References:\n"
    ).encode("utf-8")
    st2, _, _ = http_call(n1, "PUT", f"/nix-cache/{shash}.narinfo", narinfo, timeout=4.0)
    if st2 != 200:
        return 503, {"transient": f"put narinfo {st2}"}

    # Read from n2 and verify Ed25519 signature line is present.
    gst, _, graw = http_call(n2, "GET", f"/nix-cache/{shash}.narinfo", timeout=4.0)
    if gst == 200 and b"Sig: alakir-1:" not in graw:
        with LOCK:
            STATE["narinfo_sig_violation"] += 1
    elif gst != 200:
        return 503, {"transient": f"get narinfo {gst}"}

    # Delete on n2 -> NO healthy node may ever serve the deleted `.narinfo`!
    dst, _, _ = http_call(n2, "DELETE", f"/nix-cache/{shash}.narinfo", timeout=4.0)
    if dst not in (200, 204):
        return 503, {"transient": f"delete narinfo {dst}"}
    for peer in NODES:
        pst, _, _ = http_call(peer, "GET", f"/nix-cache/{shash}.narinfo", timeout=2.5)
        if pst == 200:
            with LOCK:
                STATE["stale_narinfo_violation"] += 1
    with LOCK:
        STATE["direct_cache_invalidations"] += 1
    return 200, {"ok": True, "hash": shash}


def action_run_concurrent(rev: str, n1: int, n2: int):
    """Launch two concurrent CI runs on the same overlapping closure across two nodes to
    exercise hash-level `ci/drv/<out_hash>` Chubby lease contention and work-stealing."""
    node_a = NODES[n1 % len(NODES)]
    node_b = NODES[n2 % len(NODES)]
    body = {
        "repo": REPO,
        "flake_ref": f"github:{REPO}/{rev}",
        "attrs": [],
        "effects": [],
        "git_rev": rev,
        "git_ref": "refs/pull/8/head",
        "trigger": "dst:concurrent",
        "installation_id": GH_INST_ID,
        "no_cache": False,
    }
    results = [None, None]

    def _fire(idx: int, node: str):
        st, js, _ = http_call(node, "POST", "/v1/ci/runs", body, timeout=6.0)
        results[idx] = (st, js, node)

    t1 = threading.Thread(target=_fire, args=(0, node_a))
    t2 = threading.Thread(target=_fire, args=(1, node_b))
    t1.start()
    t2.start()
    t1.join(timeout=7.0)
    t2.join(timeout=7.0)

    started = []
    for item in results:
        if item and item[0] == 200 and isinstance(item[1], dict) and item[1].get("run_id"):
            rid = item[1]["run_id"]
            started.append(rid)
            with LOCK:
                STATE["runs"][rid] = {
                    "rev": rev,
                    "ref": "refs/pull/8/head",
                    "is_flaky": False,
                    "is_concurrent": True,
                    "retried": False,
                    "last_status": item[1].get("status"),
                    "verified_logs": set(),
                }
    if len(started) == 2:
        with LOCK:
            STATE["concurrent_runs_paired"] += 1
        return 200, {"run_ids": started}
    if len(started) == 1:
        return 200, {"run_ids": started, "partial": True}
    return 503, {"transient": results}


def action_cancel_active(node_idx: int):
    """Cancel an in-flight CI DO workflow (or start a fresh overlap run and cancel it mid-flight)
    to verify `_ci/Run` releases hash leases and cancels alarms cleanly."""
    node = NODES[node_idx % len(NODES)]
    target_rid = None
    with LOCK:
        for rid, meta in STATE["runs"].items():
            if meta.get("last_status") not in ("Passed", "Failed", "Cancelled") and not meta.get("cancel_requested"):
                target_rid = rid
                break
    if not target_rid:
        body = {
            "repo": REPO,
            "flake_ref": f"github:{REPO}/rev-overlap-cancel",
            "attrs": [],
            "effects": [],
            "git_rev": "rev-overlap-cancel",
            "git_ref": "refs/pull/99/head",
            "trigger": "dst:cancel",
            "installation_id": GH_INST_ID,
            "no_cache": True,
        }
        st, js, _ = http_call(node, "POST", "/v1/ci/runs", body, timeout=6.0)
        if st != 200 or not isinstance(js, dict) or not js.get("run_id"):
            return 503, {"transient": js}
        target_rid = js["run_id"]
        with LOCK:
            STATE["runs"][target_rid] = {
                "rev": "rev-overlap-cancel",
                "ref": "refs/pull/99/head",
                "is_flaky": False,
                "retried": False,
                "cancel_requested": True,
                "last_status": js.get("status"),
                "verified_logs": set(),
            }
        time.sleep(0.08)
    else:
        with LOCK:
            if target_rid in STATE["runs"]:
                STATE["runs"][target_rid]["cancel_requested"] = True

    cst, cjs, _ = http_call(node, "POST", f"/v1/ci/runs/{REPO}/{target_rid}/cancel", {}, timeout=6.0)
    if cst == 200:
        return 200, {"cancelled": target_rid, "status": cjs.get("status") if isinstance(cjs, dict) else None}
    return 503, {"transient": cjs}


def action_auth_probe(node_idx: int):
    node = NODES[node_idx % len(NODES)]
    # 1. Unauthenticated /nix-cache must be 401.
    st1, _, _ = http_call(node, "GET", "/nix-cache/pubkey", auth=False, timeout=2.5)
    if st1 is not None:
        if st1 == 401:
            with LOCK:
                STATE["cache_auth_rejects"] += 1
        elif st1 == 200:
            with LOCK:
                STATE["nix_cache_auth_violation"] += 1

    # 2. Bad HMAC webhook must be 401.
    body = b'{"ref":"refs/heads/main","after":"badbad","repository":{"full_name":"kinoko-sh/ci-dst"}}'
    st2, _, _ = http_call(
        node,
        "POST",
        "/v1/ci/webhooks/github",
        body,
        auth=False,
        extra_headers={
            "Content-Type": "application/json",
            "X-GitHub-Event": "push",
            "X-Hub-Signature-256": "sha256=" + ("0" * 64),
        },
        timeout=2.5,
    )
    if st2 is not None:
        if st2 == 401:
            with LOCK:
                STATE["webhook_hmac_rejects"] += 1
        elif st2 == 200:
            with LOCK:
                STATE["bad_webhook_accepted"] += 1
    return 200, {"ok": True}


def build_observation() -> dict:
    poll_all_runs()
    healthy = 0
    pubkeys = set()
    sys_ok = True
    leader_id = None
    repos_counts = set()
    costs_ok = False
    active_ci_leases = None
    cluster_do_gets = None
    pg_bucket_bad = False
    run_lease_bad = False
    ci_job_iso_bad = False
    observed_ci_jobs = []

    def _poll_node(node: str):
        f_st = OBS_POOL.submit(http_call, node, "GET", "/v1/state", None, True, None, 1.0)
        f_pk = OBS_POOL.submit(http_call, node, "GET", "/nix-cache/pubkey", None, True, None, 1.0)
        f_rp = OBS_POOL.submit(http_call, node, "GET", "/v1/ci/repos", None, True, None, 1.0)
        f_cs = OBS_POOL.submit(http_call, node, "GET", "/v1/costs", None, True, None, 1.0)
        concurrent.futures.wait([f_st, f_pk, f_rp, f_cs], timeout=1.3)
        def _res(f):
            try:
                return f.result(timeout=0) if f.done() else (None, None, b"")
            except Exception:
                return (None, None, b"")
        return node, _res(f_st), _res(f_pk), _res(f_rp), _res(f_cs)

    node_futs = [OBS_POOL.submit(_poll_node, n) for n in NODES]
    ndone, _ = concurrent.futures.wait(node_futs, timeout=1.6)
    for nf in ndone:
        try:
            _node, (st, js, _), (pst, pjs, _), (rst, rjs, _), (cst, cjs, _) = nf.result()
        except Exception:
            continue
        if st == 200 and isinstance(js, dict) and js.get("leader_id") is not None:
            healthy += 1
            leader_id = js.get("leader_id")
            state_obj = js.get("state", {})
            nodes_map = state_obj.get("nodes", {})
            if len(nodes_map) < 3 or not all(n.get("labels", {}).get("system") == "x86_64-linux" for n in nodes_map.values()):
                sys_ok = False
            leases_map = state_obj.get("leases") or {}
            if any(k.startswith("ci/run/") for k in leases_map):
                run_lease_bad = True
            ci_lease_cnt = sum(1 for k in leases_map if k.startswith("ci/drv/"))
            if js.get("is_leader") or active_ci_leases is None:
                active_ci_leases = ci_lease_cnt
            jobs_map = state_obj.get("jobs") or {}
            for jid, j in jobs_map.items():
                spec = j.get("spec") or {}
                jname = spec.get("name") or ""
                if jname.startswith("ci-eval-") or jname.startswith("ci-drv-"):
                    env = spec.get("env") or {}
                    caps = spec.get("capabilities")
                    caps_ok = (
                        isinstance(caps, dict)
                        and "read" in (caps.get("cas") or [])
                        and "write" in (caps.get("cas") or [])
                        and any(
                            isinstance(d, dict) and d.get("worker") == "_ci" and d.get("class") == "Run"
                            for d in (caps.get("dos") or [])
                        )
                    )
                    if env.get("ALAKIR_CI_JOB") != "1" or (spec.get("store_path") or "") != "" or not caps_ok:
                        ci_job_iso_bad = True
                    else:
                        observed_ci_jobs.append((str(jid), jname.startswith("ci-eval-")))
        if pst == 200 and isinstance(pjs, dict) and pjs.get("public_key"):
            pubkeys.add(pjs["public_key"])
        if rst == 200 and isinstance(rjs, list):
            repos_counts.add(len(rjs))
        if cst == 200 and isinstance(cjs, dict):
            sub = (cjs.get("cluster_total") or {}).get("by_subsystem") or {}
            nc = sub.get("nix_cache") or {}
            cas = sub.get("cas") or {}
            pg = sub.get("postgres") or {}
            do_sub = sub.get("do_shards") or {}
            if (nc.get("puts", 0) + nc.get("gets", 0) + nc.get("heads", 0)) > 0 and (cas.get("puts", 0) + cas.get("gets", 0)) > 0:
                costs_ok = True
            if (pg.get("puts", 0) + pg.get("lists", 0) + pg.get("gets", 0) + pg.get("range_gets", 0) + pg.get("heads", 0)) > 0:
                pg_bucket_bad = True
            if len(cjs.get("nodes") or {}) >= 3:
                g = int(do_sub.get("gets", 0))
                cluster_do_gets = g if cluster_do_gets is None else max(cluster_do_gets, g)

    with LOCK:
        if STATE["expected_pubkey"] and pubkeys and any(p != STATE["expected_pubkey"] for p in pubkeys):
            STATE["pubkey_mismatch_violation"] += 1
        if pg_bucket_bad:
            STATE["postgres_bucket_violation"] += 1
        if run_lease_bad:
            STATE["run_lease_violation"] += 1
        if ci_job_iso_bad:
            STATE["ci_job_isolation_violation"] += 1
        for jid, is_eval in observed_ci_jobs:
            if jid not in STATE["verified_ci_job_ids"]:
                STATE["verified_ci_job_ids"].add(jid)
                if is_eval:
                    STATE["ci_eval_jobs_verified"] += 1
                else:
                    STATE["ci_drv_jobs_verified"] += 1
        STATE["healthy_nodes"] = healthy
        STATE["system_labels_ok"] = sys_ok and healthy == 3
        STATE["leader_id"] = leader_id
        STATE["active_ci_leases"] = active_ci_leases if active_ci_leases is not None else 0
        if STATE["active_ci_leases"] >= 1:
            STATE["ci_leases_observed"] = 1
        if costs_ok:
            STATE["costs_tracked"] = True

        # Verify 0 new DO shard S3 GETs across 4 consecutive idle `/observe` windows
        # (even while `/v1/ci/repos` & `/v1/ci/runs/*` are polled every 250ms!).
        if (
            healthy == 3
            and sys_ok
            and len(pubkeys) == 1
            and STATE["all_runs_terminal"]
            and active_ci_leases == 0
            and cluster_do_gets is not None
        ):
            if (
                STATE["idle_last_seq"] == STATE["action_seq"]
                and STATE["idle_last_leader"] == leader_id
                and STATE["idle_last_do_gets"] == cluster_do_gets
            ):
                STATE["idle_zero_ticks"] += 1
                if STATE["idle_zero_ticks"] >= 4:
                    STATE["idle_zero_gets_verified"] = 1
            else:
                STATE["idle_last_seq"] = STATE["action_seq"]
                STATE["idle_last_leader"] = leader_id
                STATE["idle_last_do_gets"] = cluster_do_gets
                STATE["idle_zero_ticks"] = 0
        else:
            STATE["idle_zero_ticks"] = 0

        STATE["converged"] = (
            healthy == 3
            and sys_ok
            and len(pubkeys) == 1
            and STATE["all_runs_terminal"]
            and active_ci_leases == 0
            and STATE["idle_zero_ticks"] >= 4
            and len(repos_counts) <= 1
        )
        # Compute steering phase for Kinoko map exploration.
        if not STATE["ready"]:
            phase = "init"
        elif STATE["cold_runs_passed"] == 0:
            phase = "ready"
        elif STATE["flaky_invalidations_recovered"] == 0:
            phase = "cold_built"
        elif STATE["warm_cache_hits"] == 0 or STATE["impure_effects_succeeded"] == 0:
            phase = "flaky_recovered"
        else:
            phase = "all_verified"

        return {
            "phase": phase,
            "ready": STATE["ready"],
            "healthy_nodes": STATE["healthy_nodes"],
            "system_labels_ok": STATE["system_labels_ok"],
            "all_runs_terminal": STATE["all_runs_terminal"],
            "converged": STATE["converged"],
            "tracked_runs": len(STATE["runs"]),
            # Safety counters
            "nix_cache_auth_violation": STATE["nix_cache_auth_violation"],
            "pubkey_mismatch_violation": STATE["pubkey_mismatch_violation"],
            "narinfo_sig_violation": STATE["narinfo_sig_violation"],
            "stale_narinfo_violation": STATE["stale_narinfo_violation"],
            "failed_cached_violation": STATE["failed_cached_violation"],
            "topo_violation": STATE["topo_violation"],
            "effect_after_fail_violation": STATE["effect_after_fail_violation"],
            "effect_invariant_violation": STATE["effect_invariant_violation"],
            "bad_webhook_accepted": STATE["bad_webhook_accepted"],
            "jwt_invalid_violation": STATE["jwt_invalid_violation"],
            "run_lost_violation": STATE["run_lost_violation"],
            "cas_log_violation": STATE["cas_log_violation"],
            "cost_violation": STATE["cost_violation"],
            "postgres_bucket_violation": STATE["postgres_bucket_violation"],
            "run_lease_violation": STATE["run_lease_violation"],
            "ci_job_isolation_violation": STATE["ci_job_isolation_violation"],
            "active_ci_leases": STATE["active_ci_leases"],
        "active_run_leases": 1 if run_lease_bad else 0,
            # Reachability counters
            "cold_runs_passed": STATE["cold_runs_passed"],
            "warm_cache_hits": STATE["warm_cache_hits"],
            "flaky_runs_failed": STATE["flaky_runs_failed"],
            "flaky_invalidations_recovered": STATE["flaky_invalidations_recovered"],
            "cached_invalidations_ok": STATE["cached_invalidations_ok"],
            "webhook_runs_started": STATE["webhook_runs_started"],
            "webhook_reruns_triggered": STATE["webhook_reruns_triggered"],
            "gh_tokens_minted": STATE["gh_tokens_minted"],
            "check_runs_reported": STATE["check_runs_reported"],
            "impure_effects_succeeded": STATE["impure_effects_succeeded"],
            "pr_ref_filtered_ok": STATE["pr_ref_filtered_ok"],
            "cache_auth_rejects": STATE["cache_auth_rejects"],
            "webhook_hmac_rejects": STATE["webhook_hmac_rejects"],
            "direct_cache_invalidations": STATE["direct_cache_invalidations"],
            "cross_node_ci_runs": STATE["cross_node_ci_runs"],
            "cas_logs_verified": STATE["cas_logs_verified"],
            "costs_tracked": STATE["costs_tracked"],
            "ci_leases_observed": STATE["ci_leases_observed"],
            "idle_zero_gets_verified": STATE["idle_zero_gets_verified"],
            "ci_eval_jobs_verified": min(STATE["ci_eval_jobs_verified"], 2),
            "ci_drv_jobs_verified": min(STATE["ci_drv_jobs_verified"], 4),
            "concurrent_runs_paired": STATE["concurrent_runs_paired"],
            "concurrent_drv_cache_hits": STATE["concurrent_drv_cache_hits"],
            "cancel_runs_verified": STATE["cancel_runs_verified"],
        }


def verify_jwt_structure(auth_header: str) -> bool:
    if not auth_header.startswith("Bearer "):
        return False
    tok = auth_header[7:].strip()
    parts = tok.split(".")
    if len(parts) != 3:
        return False
    try:
        def b64d(s):
            return base64.urlsafe_b64decode(s + "=" * ((4 - len(s) % 4) % 4))
        hdr = json.loads(b64d(parts[0]))
        pay = json.loads(b64d(parts[1]))
        sig = b64d(parts[2])
        return hdr.get("alg") == "RS256" and pay.get("iss") == GH_APP_ID and len(sig) == 256
    except Exception:
        return False


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        pass

    def _send_json(self, code: int, obj: dict):
        raw = json.dumps(obj).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _read_body(self) -> bytes:
        n = int(self.headers.get("Content-Length", "0") or "0")
        return self.rfile.read(n) if n > 0 else b""

    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path == "/health":
            self._send_json(200, {"ok": True})
        elif parsed.path == "/ready":
            ok, reason = ensure_ready()
            if ok:
                self._send_json(200, {"ready": True})
            else:
                self._send_json(503, {"ready": False, "reason": reason})
        elif parsed.path == "/observe":
            self._send_json(200, build_observation())
        else:
            self._send_json(404, {"error": "not found"})

    def do_POST(self):
        parsed = urllib.parse.urlparse(self.path)
        qs = urllib.parse.parse_qs(parsed.query)
        body = self._read_body()

        # Mock GitHub App REST API endpoints:
        if parsed.path.startswith("/github/app/installations/") and parsed.path.endswith("/access_tokens"):
            auth = self.headers.get("Authorization", "")
            if not verify_jwt_structure(auth):
                with LOCK:
                    STATE["jwt_invalid_violation"] += 1
                self._send_json(401, {"message": "invalid RS256 JWT"})
                return
            with LOCK:
                STATE["gh_tokens_minted"] += 1
            self._send_json(201, {"token": f"ghs_kinoko_inst_{GH_INST_ID}"})
            return

        if parsed.path.startswith("/github/repos/") and parsed.path.endswith("/check-runs"):
            try:
                js = json.loads(body.decode("utf-8"))
            except Exception:
                js = {}
            with LOCK:
                STATE["next_check_id"] += 1
                cid = STATE["next_check_id"]
                STATE["check_runs_reported"] += 1
                ext = js.get("external_id", "")
                STATE["gh_checks"][ext] = {
                    "id": cid,
                    "name": js.get("name"),
                    "status": js.get("status"),
                    "conclusion": js.get("conclusion"),
                }
            self._send_json(201, {"id": cid})
            return

        # Kinoko driver actions:
        if parsed.path.startswith("/action/"):
            with LOCK:
                STATE["action_seq"] += 1
        if parsed.path == "/action/run_clean":
            rev = qs.get("rev", ["rev-clean-1"])[0]
            ref = qs.get("ref", ["refs/heads/main"])[0]
            node_idx = int(qs.get("node", ["0"])[0])
            code, resp = action_run_clean(rev, ref, node_idx)
            self._send_json(code, resp)
        elif parsed.path == "/action/webhook_push":
            rev = qs.get("rev", ["rev-flaky-1"])[0]
            ref = qs.get("ref", ["refs/heads/main"])[0]
            node_idx = int(qs.get("node", ["0"])[0])
            code, resp = action_webhook_push(rev, ref, node_idx)
            self._send_json(code, resp)
        elif parsed.path == "/action/rerun_flaky":
            mode = qs.get("mode", ["webhook"])[0]
            node_idx = int(qs.get("node", ["0"])[0])
            code, resp = action_rerun_flaky(mode, node_idx)
            self._send_json(code, resp)
        elif parsed.path == "/action/invalidate_cached":
            node_idx = int(qs.get("node", ["0"])[0])
            code, resp = action_invalidate_cached(node_idx)
            self._send_json(code, resp)
        elif parsed.path == "/action/cache_put_delete":
            i1 = int(qs.get("n1", ["0"])[0])
            i2 = int(qs.get("n2", ["1"])[0])
            code, resp = action_cache_put_delete(i1, i2)
            self._send_json(code, resp)
        elif parsed.path == "/action/auth_probe":
            node_idx = int(qs.get("node", ["0"])[0])
            code, resp = action_auth_probe(node_idx)
            self._send_json(code, resp)
        elif parsed.path == "/action/run_concurrent":
            rev = qs.get("rev", ["rev-overlap-1"])[0]
            i1 = int(qs.get("n1", ["0"])[0])
            i2 = int(qs.get("n2", ["1"])[0])
            code, resp = action_run_concurrent(rev, i1, i2)
            self._send_json(code, resp)
        elif parsed.path == "/action/cancel_active":
            node_idx = int(qs.get("node", ["0"])[0])
            code, resp = action_cancel_active(node_idx)
            self._send_json(code, resp)
        elif parsed.path == "/action/poll_verify":
            node_idx = int(qs.get("node", ["0"])[0])
            poll_all_runs(NODES[node_idx % len(NODES)])
            self._send_json(200, {"ok": True})
        else:
            self._send_json(404, {"error": f"unknown POST {parsed.path}"})

    def do_PATCH(self):
        parsed = urllib.parse.urlparse(self.path)
        body = self._read_body()
        if parsed.path.startswith("/github/repos/") and "/check-runs/" in parsed.path:
            cid_str = parsed.path.rsplit("/", 1)[-1]
            cid = int(cid_str) if cid_str.isdigit() else 1001
            try:
                js = json.loads(body.decode("utf-8"))
            except Exception:
                js = {}
            with LOCK:
                STATE["check_runs_reported"] += 1
                ext = js.get("external_id", "")
                if ext:
                    STATE["gh_checks"][ext] = {
                        "id": cid,
                        "name": js.get("name"),
                        "status": js.get("status"),
                        "conclusion": js.get("conclusion"),
                    }
            self._send_json(200, {"id": cid})
            return
        self._send_json(404, {"error": f"unknown PATCH {parsed.path}"})


def main():
    port = int(os.environ.get("DRIVER_PORT", "9000"))
    srv = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    srv.serve_forever()


if __name__ == "__main__":
    main()
