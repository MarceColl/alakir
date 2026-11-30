#!/usr/bin/env python3
"""Kinoko DST HTTP driver & linearizability oracle for a 3-node Alakir Raft + Chubby cluster."""

import json
import os
import threading
import urllib.error
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODES = os.environ.get("ALAKIR_NODES", "n1:7400,n2:7400,n3:7400").split(",")
API_TOKEN = os.environ.get("API_TOKEN", "kinoko-api-token-0001")
HTTP_TIMEOUT = 1.5

LOCK = threading.Lock()
# key -> (max_acked_version, term_when_acked)
KV_ACKED = {}
# lease_name -> max_granted_fence_token
LEASE_MAX_TOKEN = {}
# lease_name -> {"holder": str, "fence_token": int}
LEASE_LAST_ACTIVE = {}
# lease_name -> list of (holder, old_fence_token)
LEASE_STALE_TOKENS = {}
# term -> set of node_ids that reported is_leader == True
LEADERS_BY_TERM = {}

STALE_CAS_ACCEPTED = 0
FENCE_REGRESSION = 0
STALE_RENEW_ACCEPTED = 0
KV_ACKED_TOTAL = 0
MAX_TERM_SEEN = 0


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


def poll_all_states():
    states = {}
    for node in NODES:
        status, data = http_json(node, "GET", "/v1/state")
        if status == 200 and isinstance(data, dict):
            states[node] = data
    return states


def find_leader(states=None):
    if states is None:
        states = poll_all_states()
    best = None
    for node, st in states.items():
        if st.get("is_leader"):
            term = int(st.get("term", 0))
            if best is None or term > best[1]:
                best = (node, term, st)
    return best  # (node, term, state_dict) or None


def do_kv_cas(key, mode):
    global STALE_CAS_ACCEPTED, KV_ACKED_TOTAL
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
        status, resp = http_json(
            node,
            "PUT",
            f"/v1/kv/{key}",
            {"expected_version": stale_ver, "value": list(b"stale")},
        )
        if status == 200:
            with LOCK:
                STALE_CAS_ACCEPTED += 1
        return status or 503, {"mode": "stale", "status": status, "resp": resp}

    next_ver = cur_ver + 1
    status, resp = http_json(
        node,
        "PUT",
        f"/v1/kv/{key}",
        {"expected_version": cur_ver, "value": list(str(next_ver).encode("utf-8"))},
    )
    if status == 200 and isinstance(resp, dict):
        got_ver = int(resp.get("version", 0))
        with LOCK:
            prev_ver, prev_term = KV_ACKED.get(key, (0, 0))
            if got_ver >= prev_ver:
                KV_ACKED[key] = (got_ver, max(term, prev_term))
            KV_ACKED_TOTAL += 1
    return status or 503, {"mode": "inc", "status": status, "resp": resp}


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
    global MAX_TERM_SEEN
    # CRITICAL (patterns.md §2): snapshot acknowledged durability map BEFORE querying cluster!
    with LOCK:
        acked_snap = dict(KV_ACKED)
        stale_cas = STALE_CAS_ACCEPTED
        fence_reg = FENCE_REGRESSION
        stale_ren = STALE_RENEW_ACCEPTED
        acked_total = KV_ACKED_TOTAL
        max_tok = max(LEASE_MAX_TOKEN.values(), default=0)

    states = poll_all_states()
    reachable = len(states)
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

    kv_lost = 0
    kv_mismatch = 0
    if leader is not None:
        _lnode, lterm, lst = leader
        lkv = lst.get("state", {}).get("kv", {})
        # Leader Completeness: any leader with term >= acked_term MUST contain version >= acked_ver!
        for k, (acked_ver, acked_term) in acked_snap.items():
            if lterm >= acked_term:
                cur = lkv.get(k)
                cur_ver = int(cur.get("version", 0)) if cur else 0
                if cur_ver < acked_ver:
                    kv_lost += 1
        for k, entry in lkv.items():
            ver = int(entry.get("version", 0))
            val = bytes(entry.get("value", [])).decode("utf-8", errors="replace")
            if val != str(ver):
                kv_mismatch += 1

    # Convergence check: all 3 nodes reachable, 1 leader, identical KV + Leases!
    converged = False
    if reachable == len(NODES) and leader is not None:
        ref_kv = leader[2].get("state", {}).get("kv", {})
        ref_leases = leader[2].get("state", {}).get("leases", {})
        converged = all(
            st.get("state", {}).get("kv", {}) == ref_kv
            and st.get("state", {}).get("leases", {}) == ref_leases
            for st in states.values()
        )

    phase = f"kv{min(acked_total // 2, 5)}-tok{min(max_tok, 5)}-t{min(max_term, 4)}-n{reachable}"
    return {
        "reachable": reachable,
        "has_leader": leader is not None,
        "election_violation": election_violation,
        "kv_lost": kv_lost,
        "kv_mismatch": kv_mismatch,
        "stale_cas_accepted": stale_cas,
        "fence_regression": fence_reg,
        "stale_renew_accepted": stale_ren,
        "converged": converged,
        "kv_acked_total": acked_total,
        "max_fence_token": max_tok,
        "max_term": max_term,
        "phase": phase,
    }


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
            states = poll_all_states()
            leader = find_leader(states)
            ready = (
                len(states) == len(NODES)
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
        if parsed.path == "/action/lease":
            name = qs.get("name", ["pg/primary"])[0]
            holder = qs.get("holder", ["h1"])[0]
            op = qs.get("op", ["acquire"])[0]
            code, payload = do_lease(name, holder, op)
            return self._send(code, payload)
        return self._send(404, {"err": "not found"})


if __name__ == "__main__":
    server = ThreadingHTTPServer(("0.0.0.0", 9000), Handler)
    server.serve_forever()
