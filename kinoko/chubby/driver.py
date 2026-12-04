#!/usr/bin/env python3
"""Kinoko DST HTTP driver & exact linearizability / strict-serializability oracle for Alakir."""

import json
import os
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODES = os.environ.get("ALAKIR_NODES", "n1:7400,n2:7400,n3:7400").split(",")
DYNAMIC_NODE = os.environ.get("DYNAMIC_NODE", "n4:7400")
DYNAMIC_AGENT = os.environ.get("DYNAMIC_AGENT", "n4:7499")
DYNAMIC_PEER_ADDR = DYNAMIC_NODE.split(":")[0] + ":7401"
ALL_CANDIDATE_NODES = NODES + ([DYNAMIC_NODE] if DYNAMIC_NODE and DYNAMIC_NODE not in NODES else [])
API_TOKEN = os.environ.get("API_TOKEN", "kinoko-api-token-0001")
HTTP_TIMEOUT = 1.5

LOCK = threading.Lock()
MEMBERSHIP_LOCK = threading.Lock()
OP_SEQ = 0

# Dynamic cluster membership tracking (3 <-> 4 nodes under live faults!)
NODE_JOINS_OK = 0
NODE_REMOVES_OK = 0
SEEN_DYNAMIC_IDS = set()
NODE_ID_REUSE_VIOLATION = 0

# Linearizability history per key:
#   writes[key]: list of {"id", "inv", "comp", "exp", "val", "outcome": "ok"|"conflict"|"unknown", "ver": int|None}
#   reads[key]:  list of {"id", "inv", "comp", "ver": int, "val": str|None}
HISTORY_WRITES = {}
HISTORY_READS = {}

# Durability tracking: key -> (max_acked_version, term_when_acked)
KV_ACKED = {}
# Lease tracking
LEASE_MAX_TOKEN = {}
LEASE_LAST_ACTIVE = {}
LEASE_STALE_TOKENS = {}
# Raft election safety: term -> set of node_ids reporting is_leader == True
LEADERS_BY_TERM = {}

STALE_CAS_ACCEPTED = 0
RACE_DOUBLE_ACCEPT = 0
FENCE_REGRESSION = 0
STALE_RENEW_ACCEPTED = 0
KV_ACKED_TOTAL = 0
KV_READS_TOTAL = 0
KV_RACES_TOTAL = 0
MAX_TERM_SEEN = 0
LAST_LIN_ERR = ""


def next_op_id():
    global OP_SEQ
    with LOCK:
        OP_SEQ += 1
        return OP_SEQ


def http_json(node, method, path, body=None, timeout=HTTP_TIMEOUT):
    url = f"http://{node}{path}"
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    req.add_header("Authorization", f"Bearer {API_TOKEN}")
    if data is not None:
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            return resp.status, json.loads(raw) if raw else None
    except urllib.error.HTTPError as e:
        raw = e.read()
        try:
            parsed = json.loads(raw)
        except Exception:
            parsed = raw.decode("utf-8", errors="replace")
        return e.code, parsed
    except Exception:
        return None, None


def poll_all_states(include_dynamic=True):
    targets = ALL_CANDIDATE_NODES if include_dynamic else NODES
    states = {}
    for node in targets:
        status, data = http_json(node, "GET", "/v1/state", timeout=0.6)
        if status == 200 and isinstance(data, dict):
            states[node] = data
    return states


def find_dynamic_member_id(leader_state):
    """Return the Raft NodeId for `n4:7401` if currently present in ClusterState.nodes."""
    if not leader_state:
        return None
    for nid_str, info in leader_state.get("state", {}).get("nodes", {}).items():
        if info.get("control_addr") == DYNAMIC_PEER_ADDR:
            try:
                return int(nid_str)
            except Exception:
                return None
    return None


def do_node_join(role="voter"):
    """Dynamically join `n4` as a new Voter or Worker/Learner into the live cluster."""
    global NODE_JOINS_OK, NODE_ID_REUSE_VIOLATION
    if not MEMBERSHIP_LOCK.acquire(blocking=False):
        return 409, {"err": "membership op already in flight"}
    try:
        states = poll_all_states(include_dynamic=False)
        leader = find_leader(states)
        if leader is None or not leader[2].get("leader_ready"):
            return 503, {"err": "no ready leader"}
        if len(states) < len(NODES):
            return 503, {"err": "base cluster degraded; skip join"}
        if find_dynamic_member_id(leader[2]) is not None:
            return 409, {"err": "dynamic node already in cluster"}
        # Ensure n4's agent is reachable before joining.
        hst, _ = http_json(DYNAMIC_AGENT, "GET", "/health", timeout=0.6)
        if hst != 200:
            return 503, {"err": "dynamic node agent unreachable"}
        st, resp = http_json(
            DYNAMIC_AGENT,
            "POST",
            "/join",
            {"peer": leader[0], "role": role},
            timeout=5.0,
        )
        if st == 200 and isinstance(resp, dict) and resp.get("joined"):
            nid = resp.get("node_id")
            with LOCK:
                NODE_JOINS_OK += 1
                if nid is not None:
                    if nid in SEEN_DYNAMIC_IDS:
                        NODE_ID_REUSE_VIOLATION += 1
                    SEEN_DYNAMIC_IDS.add(nid)
            return 200, resp
        return st or 503, resp or {"err": "join failed"}
    finally:
        MEMBERSHIP_LOCK.release()


def do_node_remove():
    """Dynamically remove `n4` via DELETE /v1/nodes/{id} on the leader and stop+wipe `n4`."""
    global NODE_REMOVES_OK
    if not MEMBERSHIP_LOCK.acquire(blocking=False):
        return 409, {"err": "membership op already in flight"}
    try:
        states = poll_all_states(include_dynamic=True)
        leader = find_leader(states)
        if leader is None or not leader[2].get("leader_ready"):
            return 503, {"err": "no ready leader"}
        nid = find_dynamic_member_id(leader[2])
        if nid is None:
            # Clean up any leftover daemon on n4 if already absent from Raft state.
            http_json(DYNAMIC_AGENT, "POST", "/stop", {}, timeout=1.0)
            return 409, {"err": "dynamic node not in cluster"}
        st, resp = http_json(leader[0], "DELETE", f"/v1/nodes/{nid}", timeout=2.0)
        if st == 404:
            http_json(DYNAMIC_AGENT, "POST", "/stop", {}, timeout=1.0)
            return 409, {"err": "dynamic node already removed"}
        if st == 200:
            # Wait briefly for RemoveNode/RemoveMember to replicate to base nodes before stopping
            # n4 (critical if n4 itself was the Raft leader processing its own removal!).
            deadline = time.monotonic() + 1.0
            while time.monotonic() < deadline:
                base_states = poll_all_states(include_dynamic=False)
                if any(
                    int(s.get("state", {}).get("next_node_id", 0)) > nid
                    and find_dynamic_member_id(s) is None
                    for s in base_states.values()
                ):
                    break
                time.sleep(0.05)
            http_json(DYNAMIC_AGENT, "POST", "/stop", {}, timeout=1.5)
            with LOCK:
                NODE_REMOVES_OK += 1
            return 200, {"removed": nid}
        return st or 503, resp or {"err": "remove failed"}
    finally:
        MEMBERSHIP_LOCK.release()


def all_leaders(states=None):
    if states is None:
        states = poll_all_states()
    out = []
    for node, st in states.items():
        if st.get("is_leader"):
            out.append((node, int(st.get("term", 0)), st))
    out.sort(key=lambda x: x[1], reverse=True)
    return out


def find_leader(states=None):
    leaders = all_leaders(states)
    return leaders[0] if leaders else None


def execute_single_cas(node, term, key, expected_ver):
    """Execute one tagged CAS write and record its exact [inv, comp] interval."""
    global KV_ACKED_TOTAL
    op_id = next_op_id()
    tag = f"{expected_ver + 1}:{op_id}"
    inv = time.monotonic_ns()
    # Register invocation BEFORE issuing HTTP PUT so concurrent reads that observe
    # the newly committed value before this thread receives its HTTP reply never
    # trigger a false-positive phantom_value!
    rec = {
        "id": op_id,
        "inv": inv,
        "comp": None,
        "exp": expected_ver,
        "val": tag,
        "outcome": "unknown",
        "ver": None,
    }
    with LOCK:
        HISTORY_WRITES.setdefault(key, []).append(rec)

    status, resp = http_json(
        node,
        "PUT",
        f"/v1/kv/{key}",
        {"expected_version": expected_ver, "value": list(tag.encode("utf-8"))},
    )
    comp = time.monotonic_ns()

    if status == 200 and isinstance(resp, dict):
        got_ver = int(resp.get("version", 0))
        with LOCK:
            rec["comp"] = comp
            rec["outcome"] = "ok"
            rec["ver"] = got_ver
            prev_ver, prev_term = KV_ACKED.get(key, (0, 0))
            if got_ver >= prev_ver:
                KV_ACKED[key] = (got_ver, max(term, prev_term))
            KV_ACKED_TOTAL += 1
        return 200, resp, tag

    outcome = "conflict" if status == 409 else "unknown"
    with LOCK:
        rec["comp"] = comp
        rec["outcome"] = outcome
    return status or 503, resp, tag


def do_kv_cas(key, mode):
    global STALE_CAS_ACCEPTED
    leader = find_leader()
    if leader is None:
        return 503, {"err": "no leader"}
    node, term, st = leader
    kv_map = st.get("state", {}).get("kv", {})
    cur_ver = int(kv_map.get(key, {}).get("version", 0))

    if mode == "stale":
        if cur_ver == 0:
            return 200, {"skipped": True, "reason": "no prior version"}
        stale_ver = cur_ver - 1
        op_id = next_op_id()
        tag = f"stale:{op_id}"
        inv = time.monotonic_ns()
        status, resp = http_json(
            node,
            "PUT",
            f"/v1/kv/{key}",
            {"expected_version": stale_ver, "value": list(tag.encode("utf-8"))},
        )
        comp = time.monotonic_ns()
        if status == 200:
            with LOCK:
                STALE_CAS_ACCEPTED += 1
                HISTORY_WRITES.setdefault(key, []).append(
                    {
                        "id": op_id,
                        "inv": inv,
                        "comp": comp,
                        "exp": stale_ver,
                        "val": tag,
                        "outcome": "ok",
                        "ver": int(resp.get("version", 0)) if isinstance(resp, dict) else 0,
                    }
                )
        return status or 503, {"mode": "stale", "status": status}

    status, resp, tag = execute_single_cas(node, term, key, cur_ver)
    return status, {"mode": "inc", "status": status, "tag": tag, "resp": resp}


def do_kv_race(key):
    """Fire 2 simultaneous competing CAS writes on the exact same expected_version."""
    global RACE_DOUBLE_ACCEPT, KV_RACES_TOTAL
    leader = find_leader()
    if leader is None:
        return 503, {"err": "no leader"}
    node, term, st = leader
    kv_map = st.get("state", {}).get("kv", {})
    cur_ver = int(kv_map.get(key, {}).get("version", 0))

    results = [None, None]
    barrier = threading.Barrier(2)

    def worker(idx):
        try:
            barrier.wait(timeout=1.0)
        except Exception:
            pass
        results[idx] = execute_single_cas(node, term, key, cur_ver)

    t0 = threading.Thread(target=worker, args=(0,))
    t1 = threading.Thread(target=worker, args=(1,))
    t0.start()
    t1.start()
    t0.join(timeout=3.0)
    t1.join(timeout=3.0)

    statuses = [r[0] if r else 503 for r in results]
    ok_count = sum(1 for s in statuses if s == 200)
    with LOCK:
        KV_RACES_TOTAL += 1
        if ok_count > 1:
            RACE_DOUBLE_ACCEPT += 1
    code = 200 if ok_count == 1 else (statuses[0] if statuses[0] in (409, 503, 504) else 503)
    return code, {"race": statuses, "ok_count": ok_count, "exp": cur_ver}


def do_kv_read(key, node_idx):
    """Issue a GET /v1/kv/{key} against a chosen node claiming leadership (exposes stale reads!)."""
    global KV_READS_TOTAL
    states = poll_all_states()
    leaders = all_leaders(states)
    if not leaders:
        return 503, {"err": "no leader"}
    # Pick the requested leader index (modulo active leaders) so partitioned stale leaders get read!
    target_node, _term, _st = leaders[node_idx % len(leaders)]
    op_id = next_op_id()
    inv = time.monotonic_ns()
    status, resp = http_json(target_node, "GET", f"/v1/kv/{key}")
    comp = time.monotonic_ns()

    if status == 200 and isinstance(resp, dict):
        ver = int(resp.get("version", 0))
        val = bytes(resp.get("value", [])).decode("utf-8", errors="replace")
        with LOCK:
            HISTORY_READS.setdefault(key, []).append(
                {"id": op_id, "inv": inv, "comp": comp, "ver": ver, "val": val}
            )
            KV_READS_TOTAL += 1
        return 200, {"node": target_node, "version": ver, "value": val}
    if status == 404:
        with LOCK:
            HISTORY_READS.setdefault(key, []).append(
                {"id": op_id, "inv": inv, "comp": comp, "ver": 0, "val": None}
            )
            KV_READS_TOTAL += 1
        return 200, {"node": target_node, "version": 0, "value": None}
    return status or 503, {"node": target_node, "status": status}


def check_key_linearizability(key, writes, reads):
    """Exact O(N) interval-propagation linearizability checker for a monotonic versioned CAS key.

    Returns (lin_violations, divergent_versions, phantom_values, err_detail).
    """
    # Map every known value to the write operation that invoked it.
    writes_by_val = {w["val"]: w for w in writes}
    # Determine the unique write (if any) responsible for each version v >= 1.
    ver_to_val = {}
    ver_to_write = {}
    divergent = 0
    phantom = 0
    max_v = 0

    for w in writes:
        if w["outcome"] == "ok":
            v = w["ver"]
            if v is None or v < 1 or v != w["exp"] + 1:
                return 1, divergent, phantom, f"{key}: bad ok version {w}"
            max_v = max(max_v, v)
            if v in ver_to_val and ver_to_val[v] != w["val"]:
                divergent += 1
            ver_to_val[v] = w["val"]
            ver_to_write[v] = w

    for r in reads:
        v = r["ver"]
        max_v = max(max_v, v)
        if v == 0:
            if r["val"] is not None:
                phantom += 1
            continue
        val = r["val"]
        if val not in writes_by_val:
            phantom += 1
            continue
        if v in ver_to_val and ver_to_val[v] != val:
            divergent += 1
        ver_to_val[v] = val
        # An Unknown write whose value was later observed by a Read DID take effect!
        if v not in ver_to_write:
            ver_to_write[v] = writes_by_val[val]

    # Also infer Unknown writes for any gap version v < max_v that must have existed!
    # Every version transition t_v must satisfy earliest[v] <= latest[v] and t_0 <= t_1 <= ... <= t_max_v.
    INF = 10**30
    earliest = [0] * (max_v + 1)
    latest = [INF] * (max_v + 1)
    latest[0] = 0

    for v, w in ver_to_write.items():
        earliest[v] = max(earliest[v], w["inv"])
        if w["outcome"] == "ok":
            latest[v] = min(latest[v], w["comp"])

    for r in reads:
        v = r["ver"]
        # Version v must exist by the time R completes: t_v <= R.comp.
        latest[v] = min(latest[v], r["comp"])
        # Version v+1 cannot already have overwritten v before R started: R.inv <= t_{v+1}.
        if v + 1 <= max_v:
            earliest[v + 1] = max(earliest[v + 1], r["inv"])

    # Forward monotonic propagation: t_v >= t_{v-1}
    for v in range(1, max_v + 1):
        if earliest[v] < earliest[v - 1]:
            earliest[v] = earliest[v - 1]
    # Backward monotonic propagation: t_v <= t_{v+1}
    for v in range(max_v - 1, -1, -1):
        if latest[v] > latest[v + 1]:
            latest[v] = latest[v + 1]

    for v in range(max_v + 1):
        if earliest[v] > latest[v]:
            return (
                1,
                divergent,
                phantom,
                f"{key}: non-linearizable at v{v} (earliest={earliest[v]} > latest={latest[v]})",
            )

    return 0, divergent, phantom, ""


def do_lease(name, holder, op):
    global FENCE_REGRESSION, STALE_RENEW_ACCEPTED
    leader = find_leader()
    if leader is None:
        return 503, {"err": "no leader"}
    node, _term, _st = leader

    if op == "acquire":
        status, resp = http_json(
            node,
            "POST",
            "/v1/leases/acquire",
            {"name": name, "holder": holder, "ttl_ms": 2500},
        )
        if status == 200 and isinstance(resp, dict):
            tok = int(resp.get("fence_token", 0))
            with LOCK:
                prev_max = LEASE_MAX_TOKEN.get(name, 0)
                if tok <= prev_max:
                    FENCE_REGRESSION += 1
                else:
                    LEASE_MAX_TOKEN[name] = tok
                prev_act = LEASE_LAST_ACTIVE.get(name)
                if prev_act and prev_act["fence_token"] < tok:
                    stale = LEASE_STALE_TOKENS.setdefault(name, [])
                    stale.append((prev_act["holder"], prev_act["fence_token"]))
                    if len(stale) > 12:
                        del stale[:-12]
                LEASE_LAST_ACTIVE[name] = {"holder": holder, "fence_token": tok}
        return status or 503, {"op": op, "status": status, "resp": resp}

    if op == "renew":
        with LOCK:
            act = LEASE_LAST_ACTIVE.get(name)
        if not act:
            return 200, {"skipped": True}
        status, resp = http_json(
            node,
            "POST",
            "/v1/leases/renew",
            {
                "name": name,
                "holder": act["holder"],
                "fence_token": act["fence_token"],
                "ttl_ms": 2500,
            },
        )
        return status or 503, {"op": op, "status": status, "resp": resp}

    if op == "release":
        with LOCK:
            act = LEASE_LAST_ACTIVE.get(name)
        if not act:
            return 200, {"skipped": True}
        status, resp = http_json(
            node,
            "POST",
            "/v1/leases/release",
            {
                "name": name,
                "holder": act["holder"],
                "fence_token": act["fence_token"],
            },
        )
        if status == 200:
            with LOCK:
                stale = LEASE_STALE_TOKENS.setdefault(name, [])
                stale.append((act["holder"], act["fence_token"]))
                if len(stale) > 12:
                    del stale[:-12]
                if LEASE_LAST_ACTIVE.get(name) == act:
                    LEASE_LAST_ACTIVE.pop(name, None)
        return status or 503, {"op": op, "status": status, "resp": resp}

    if op == "stale_renew":
        with LOCK:
            stale = LEASE_STALE_TOKENS.get(name) or []
            pair = stale[-1] if stale else None
        if not pair:
            return 200, {"skipped": True}
        old_holder, old_tok = pair
        status, resp = http_json(
            node,
            "POST",
            "/v1/leases/renew",
            {
                "name": name,
                "holder": old_holder,
                "fence_token": old_tok,
                "ttl_ms": 2500,
            },
        )
        if status == 200:
            with LOCK:
                STALE_RENEW_ACCEPTED += 1
        return status or 503, {"op": op, "status": status, "resp": resp}

    return 400, {"err": f"unknown op {op}"}


def do_observe():
    global MAX_TERM_SEEN, LAST_LIN_ERR
    # Snapshot durability + linearizability history BEFORE querying cluster (no race false positives).
    with LOCK:
        acked_snap = dict(KV_ACKED)
        writes_snap = {k: [dict(w) for w in v] for k, v in HISTORY_WRITES.items()}
        reads_snap = {k: list(v) for k, v in HISTORY_READS.items()}
        stale_cas = STALE_CAS_ACCEPTED
        race_double = RACE_DOUBLE_ACCEPT
        fence_reg = FENCE_REGRESSION
        stale_ren = STALE_RENEW_ACCEPTED
        acked_total = KV_ACKED_TOTAL
        reads_total = KV_READS_TOTAL
        races_total = KV_RACES_TOTAL
        max_tok = max(LEASE_MAX_TOKEN.values(), default=0)
        joins_ok = NODE_JOINS_OK
        removes_ok = NODE_REMOVES_OK
        id_reuse_viol = NODE_ID_REUSE_VIOLATION

    lin_viol = 0
    divergent_total = 0
    phantom_total = 0
    lin_err = ""
    for k in sorted(set(writes_snap.keys()) | set(reads_snap.keys())):
        lv, dv, pv, err = check_key_linearizability(
            k, writes_snap.get(k, []), reads_snap.get(k, [])
        )
        lin_viol += lv
        divergent_total += dv
        phantom_total += pv
        if err and not lin_err:
            lin_err = err

    states = poll_all_states(include_dynamic=True)
    leader = find_leader(states)

    with LOCK:
        for _node, st in states.items():
            term = int(st.get("term", 0))
            if term > MAX_TERM_SEEN:
                MAX_TERM_SEEN = term
            if st.get("is_leader"):
                LEADERS_BY_TERM.setdefault(term, set()).add(int(st.get("node_id", 0)))
        election_violation = sum(1 for s in LEADERS_BY_TERM.values() if len(s) > 1)
        max_term = MAX_TERM_SEEN
        if lin_err:
            LAST_LIN_ERR = lin_err

    kv_lost = 0
    kv_mismatch = 0
    leader_ready = False
    n4_in_cluster = False
    if leader is not None:
        _lnode, lterm, lst = leader
        leader_ready = bool(lst.get("leader_ready", False))
        n4_id = find_dynamic_member_id(lst)
        n4_in_cluster = n4_id is not None
        # If n4 was removed from Raft state while down/partitioned and later healed, stop it cleanly.
        if (
            os.environ.get("DISABLE_N4_AUTOSTOP") != "1"
            and leader_ready
            and not n4_in_cluster
            and DYNAMIC_NODE in states
            and MEMBERSHIP_LOCK.acquire(blocking=False)
        ):
            try:
                http_json(DYNAMIC_AGENT, "POST", "/stop", {}, timeout=0.6)
            finally:
                MEMBERSHIP_LOCK.release()
        lkv = lst.get("state", {}).get("kv", {})
        # Ongaro §5.4.2: a newly elected leader after reboot cannot apply prior-term WAL entries
        # until it commits its current-term Noop (`leader_ready == True`). Once ready, every
        # previously acknowledged write MUST be present.
        if leader_ready:
            for k, (acked_ver, acked_term) in acked_snap.items():
                if lterm >= acked_term:
                    cur = lkv.get(k)
                    cur_ver = int(cur.get("version", 0)) if cur else 0
                    if cur_ver < acked_ver:
                        kv_lost += 1
        for k, entry in lkv.items():
            if k not in ("k1", "k2", "k3"):
                continue
            ver = int(entry.get("version", 0))
            val = bytes(entry.get("value", [])).decode("utf-8", errors="replace")
            if not val.startswith(f"{ver}:"):
                kv_mismatch += 1

    # Expected active cluster members: base 3 nodes + n4 whenever n4 is joined and persisted on disk.
    expected_nodes = list(NODES)
    if n4_in_cluster:
        hst, hdata = http_json(DYNAMIC_AGENT, "GET", "/health", timeout=0.4)
        if hst == 200 and isinstance(hdata, dict) and hdata.get("joined"):
            expected_nodes.append(DYNAMIC_NODE)
        elif hst != 200:
            # n4 is down/partitioned while in cluster -> still expected for convergence!
            expected_nodes.append(DYNAMIC_NODE)

    active_states = {n: states[n] for n in expected_nodes if n in states}
    reachable = len(active_states)

    converged = False
    if reachable == len(expected_nodes) and leader is not None and leader_ready:
        ref_kv = leader[2].get("state", {}).get("kv", {})
        ref_leases = leader[2].get("state", {}).get("leases", {})
        converged = all(
            st.get("state", {}).get("kv", {}) == ref_kv
            and st.get("state", {}).get("leases", {}) == ref_leases
            for st in active_states.values()
        )

    phase = (
        f"kv{min(acked_total // 2, 5)}"
        f"-r{min(reads_total // 2, 4)}"
        f"-tok{min(max_tok, 4)}"
        f"-m{1 if n4_in_cluster else 0}"
        f"-n{reachable}"
    )
    out = {
        "reachable": reachable,
        "expected_nodes": len(expected_nodes),
        "n4_in_cluster": n4_in_cluster,
        "node_joins_ok": joins_ok,
        "node_removes_ok": removes_ok,
        "node_id_reuse_violation": id_reuse_viol,
        "has_leader": leader is not None,
        "leader_ready": leader_ready,
        "election_violation": election_violation,
        "kv_lost": kv_lost,
        "kv_mismatch": kv_mismatch,
        "stale_cas_accepted": stale_cas,
        "race_double_accept": race_double,
        "linearizability_violation": lin_viol,
        "divergent_version": divergent_total,
        "phantom_value": phantom_total,
        "fence_regression": fence_reg,
        "stale_renew_accepted": stale_ren,
        "converged": converged,
        "kv_acked_total": acked_total,
        "kv_reads_total": reads_total,
        "kv_races_total": races_total,
        "max_fence_token": max_tok,
        "max_term": max_term,
        "phase": phase,
    }
    if lin_err:
        out["lin_err"] = lin_err
    return out


class Handler(BaseHTTPRequestHandler):
    def log_message(self, _fmt, *_args):
        pass

    def _send(self, code, payload):
        raw = json.dumps(payload).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path == "/health":
            return self._send(200, {"ok": True})
        if parsed.path == "/ready":
            states = poll_all_states(include_dynamic=False)
            leader = find_leader(states)
            hst, _ = http_json(DYNAMIC_AGENT, "GET", "/health", timeout=0.6)
            ready = (
                len(states) == len(NODES)
                and hst == 200
                and leader is not None
                and len(leader[2].get("state", {}).get("nodes", {})) == len(NODES)
            )
            return self._send(200 if ready else 503, {"ready": ready, "reachable": len(states)})
        if parsed.path == "/observe":
            return self._send(200, do_observe())
        return self._send(404, {"err": "not found"})

    def do_POST(self):
        parsed = urllib.parse.urlparse(self.path)
        qs = urllib.parse.parse_qs(parsed.query)
        if parsed.path == "/action/kv_cas":
            key = qs.get("key", ["k1"])[0]
            mode = qs.get("mode", ["inc"])[0]
            code, payload = do_kv_cas(key, mode)
            return self._send(code, payload)
        if parsed.path == "/action/kv_race":
            key = qs.get("key", ["k1"])[0]
            code, payload = do_kv_race(key)
            return self._send(code, payload)
        if parsed.path == "/action/kv_read":
            key = qs.get("key", ["k1"])[0]
            node_idx = int(qs.get("node", ["0"])[0])
            code, payload = do_kv_read(key, node_idx)
            return self._send(code, payload)
        if parsed.path == "/action/lease":
            name = qs.get("name", ["pg/primary"])[0]
            holder = qs.get("holder", ["h1"])[0]
            op = qs.get("op", ["acquire"])[0]
            code, payload = do_lease(name, holder, op)
            return self._send(code, payload)
        if parsed.path == "/action/node_join":
            role = qs.get("role", ["voter"])[0]
            code, payload = do_node_join(role)
            return self._send(code, payload)
        if parsed.path == "/action/node_remove":
            code, payload = do_node_remove()
            return self._send(code, payload)
        return self._send(404, {"err": "not found"})


if __name__ == "__main__":
    port = int(os.environ.get("DRIVER_PORT", "9000"))
    server = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    server.serve_forever()
