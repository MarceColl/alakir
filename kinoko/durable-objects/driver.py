#!/usr/bin/env python3
"""Kinoko DST driver for Alakir Elm-Wasm Durable Objects on Mini-Neon.

Exercises real Wasmtime actors (`BankAccount` + `Workflow` + `EdgeWorker`) over
RF=3 range-sharded Multi-Raft + bounded-LRU S3 PageServer + dynamic stateless worker `n4`
under container kills, SIGSTOP pauses, node/S3 network cuts, and latency!
"""

import base64
import concurrent.futures
import http.server
import json
import os
import socketserver
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

NODES = [n.strip() for n in os.environ.get("ALAKIR_NODES", "n1:7400,n2:7400,n3:7400").split(",") if n.strip()]
DYNAMIC_NODE = os.environ.get("DYNAMIC_NODE", "n4:7400")
DYNAMIC_AGENT = os.environ.get("DYNAMIC_AGENT", "n4:7499")
DYNAMIC_HOST = DYNAMIC_NODE.split(":")[0]
DYNAMIC_PEER_ADDR = f"{DYNAMIC_HOST}:7401"
API_TOKEN = os.environ.get("API_TOKEN", "kinoko-do-api-0001")
S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "http://s3:9090").rstrip("/")
WASM_PATH = os.environ.get("WASM_PATH", "/usr/local/share/alakir_do_actors.wasm")
WEBHOOK_BASE = os.environ.get("WEBHOOK_BASE", "http://client:9000")
WORKER_NAME = "demo"
BANK_ACCTS = ["acct-1", "acct-2", "acct-3", "acct-4"]
BANK_INITIAL_TOTAL = 4000

LOCK = threading.Lock()
OBS_LOCK = threading.Lock()
OBS_POOL = concurrent.futures.ThreadPoolExecutor(max_workers=16)

LAST_OBS_TS = 0.0
LAST_OBS_RESULT = None

READY = False
NEXT_SEQ = 1
NEXT_TX = 1
NEXT_FORK = 1
NEXT_ALARM = 1

# Ground-truth ledgers
ACKED_SEQS = {}          # wf_id -> set(int)
MAX_SEEN_LSN = {}        # wf_id -> int
LSN_SNAPSHOTS = {}       # (wf_id, lsn) -> set(int)
FORKS = {}               # fork_id -> {"expected_seqs": set(int)}
SCHEDULED_ALARMS = {}    # wf_id -> set(tag)
PENDING_FETCHES = set()  # wf_ids that ran /fetch
TRANSFERS_SENT = {}      # tx_id -> (src, dst, amt)
BANK_IN_FLIGHT_CALLS = 0
BANK_TRANSFER_EPOCH = 0
MAX_FENCE_BY_SHARD = {}  # shard_id -> int
MAX_TERM_BY_SHARD = {}   # shard_id -> int
LAST_OWNER_BY_OBJ = {}   # obj_key -> node_id
LAST_FENCE_BY_OBJ = {}   # obj_key -> last seen fence_token
EVICTED_FENCE_BY_OBJ = {}  # obj_key -> fence_token proven dead by committed EvictDormant
MIGRATED_OBJS = set()    # obj_keys that changed owner node across failover
MAX_FENCE_TOKEN = 0
SHARD_SPECS = []         # list of {id, start_hash, end_hash, members}

# Violation counters (all must stay == 0)
SPLIT_BRAIN_VIOLATION = 0
FENCE_REGRESSION = 0
ZOMBIE_ACCEPTED = 0
RPO_LOST = 0
LINEARIZABILITY_VIOLATION = 0
CONSERVATION_VIOLATION = 0
DOUBLE_CREDIT_VIOLATION = 0
ATOMIC_STEP_VIOLATION = 0
TIME_TRAVEL_VIOLATION = 0
FORK_ISOLATION_VIOLATION = 0
ALARM_CLOBBER_VIOLATION = 0
WASM_ISOLATION_VIOLATION = 0
MEMORY_BOUND_VIOLATION = 0

# Reachability counters
ACKED_UPDATES = 0
TRANSFERS_COMPLETED = 0
WORKFLOWS_COMPLETED = 0
ALARMS_COMPLETED = 0
COLD_S3_WAKES = 0
N4_VIEW_OK = 0
N4_VOTER_JOINS = 0
DO_MIGRATIONS = 0
DO_MIGRATED_UPDATES = 0
FORKS_OK = 0
ZOMBIE_REJECTED = 0
WASM_TRAPS_CONTAINED = 0
COMPACTIONS_OK = 0
N4_IN_CLUSTER = False
S3_PACK_PUTS = 0
S3_MANIFEST_PUTS = 0
S3_RANGE_GETS = 0
S3_DELETES = 0
S3_LEGACY_TIMELINE_PUTS = 0
S3_RAFT_BACKUP_PUTS = 0
RAFT_BACKUP_VALID = False
RAFT_BACKUP_TERM = 0
RAFT_BACKUP_INDEX = 0
RAFT_BACKUP_REGRESSION = 0
RAFT_BACKUP_PLAINTEXT_LEAK = 0
RAFT_MANUAL_BACKUPS = 0
RAFT_EPOCH = 0
COST_INVARIANT_VIOLATION = 0
COSTS_DO_AND_RAFT_TRACKED = False


def poll_s3_stats(timeout=0.45):
    try:
        req = urllib.request.Request(f"{S3_ENDPOINT}/stats", method="GET")
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            if resp.status == 200:
                return json.loads(resp.read().decode("utf-8", errors="replace"))
    except Exception:
        pass
    return None


def http_json(node, method, path, body=None, timeout=2.5):
    url = f"http://{node}{path}"
    data = json.dumps(body).encode("utf-8") if body is not None else None
    headers = {"Authorization": f"Bearer {API_TOKEN}"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            return resp.status, json.loads(raw) if raw else {}
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", errors="replace")
        try:
            return e.code, json.loads(raw) if raw else {}
        except Exception:
            return e.code, {"raw": raw}
    except Exception as e:
        return 0, {"err": str(e)}


def fnv1a64_key(worker, cls, obj_id):
    h = 0xCBF29CE484222325
    for b in f"{worker}/{cls}/{obj_id}".encode("utf-8"):
        h ^= b
        h = (h * 0x0100000001B3) & 0xFFFFFFFFFFFFFFFF
    return h


def shard_for(worker, cls, obj_id):
    h = fnv1a64_key(worker, cls, obj_id)
    for s in SHARD_SPECS:
        if int(s["start_hash"]) <= h <= int(s["end_hash"]):
            return int(s["id"])
    return 0


def poll_shards(timeout=0.7):
    futs = {OBS_POOL.submit(http_json, n, "GET", "/v1/do/shards", None, timeout): n for n in NODES}
    done, _ = concurrent.futures.wait(futs.keys(), timeout=timeout + 0.1)
    out = {}
    for f in done:
        n = futs[f]
        try:
            st, data = f.result()
            if st == 200 and isinstance(data, list):
                out[n] = data
        except Exception:
            pass
    return out


def state_nodes():
    return list(NODES) + [DYNAMIC_NODE]


def poll_states(timeout=0.7):
    futs = {OBS_POOL.submit(http_json, n, "GET", "/v1/state", None, timeout): n for n in state_nodes()}
    done, _ = concurrent.futures.wait(futs.keys(), timeout=timeout + 0.1)
    out = {}
    for f in done:
        n = futs[f]
        try:
            st, data = f.result()
            if st == 200 and isinstance(data, dict):
                out[n] = data
        except Exception:
            pass
    return out


def poll_states_and_shards(timeout=0.7):
    st_futs = {OBS_POOL.submit(http_json, n, "GET", "/v1/state", None, timeout): ("state", n) for n in state_nodes()}
    sh_futs = {OBS_POOL.submit(http_json, n, "GET", "/v1/do/shards", None, timeout): ("shards", n) for n in NODES}
    all_futs = {**st_futs, **sh_futs}
    done, _ = concurrent.futures.wait(all_futs.keys(), timeout=timeout + 0.15)
    states, shards = {}, {}
    for f in done:
        kind, n = all_futs[f]
        try:
            st, data = f.result()
            if st == 200:
                if kind == "state" and isinstance(data, dict):
                    states[n] = data
                elif kind == "shards" and isinstance(data, list):
                    shards[n] = data
        except Exception:
            pass
    return states, shards


def pick_node(idx=0):
    if idx == 3 and N4_IN_CLUSTER:
        return DYNAMIC_NODE
    return NODES[idx % len(NODES)]


def do_call(node, cls, obj_id, path, payload=None, method="POST", timeout=4.5):
    body = {
        "request": {
            "id": 0,
            "method": method,
            "path": path,
            "query": {},
            "headers": {},
            "body": list(json.dumps(payload).encode("utf-8")) if payload is not None else [],
        },
        "timeout_ms": int(timeout * 1000),
    }
    return http_json(node, "POST", f"/v1/do/{WORKER_NAME}/{cls}/{obj_id}/http", body, timeout=timeout + 1.0)


def do_view(node, cls, obj_id, lsn=None, timeout=2.5):
    q = f"?lsn={lsn}" if lsn is not None else ""
    return http_json(node, "GET", f"/v1/do/{WORKER_NAME}/{cls}/{obj_id}/view{q}", None, timeout=timeout)


def decode_sdk_body(resp_obj):
    if not isinstance(resp_obj, dict):
        return None
    raw = resp_obj.get("body", [])
    if isinstance(raw, list):
        raw = bytes(raw).decode("utf-8", errors="replace")
    try:
        return json.loads(raw)
    except Exception:
        return None


def bootstrap_cluster():
    global READY, SHARD_SPECS
    states = poll_states()
    leader_node = None
    for n, st in states.items():
        if st.get("is_leader") and len(st.get("state", {}).get("nodes", {})) >= 3:
            leader_node = n
            break
    if not leader_node:
        return False

    # Upload alakir_do_actors.wasm into S3 CAS first, then deploy via `wasm_digest` (0 Wasm bytes in Raft!).
    with open(WASM_PATH, "rb") as f:
        wasm_bytes = f.read()
    cas_req = urllib.request.Request(
        f"http://{leader_node}/v1/cas",
        data=wasm_bytes,
        method="POST",
        headers={
            "Authorization": f"Bearer {API_TOKEN}",
            "Content-Type": "application/octet-stream",
        },
    )
    try:
        with urllib.request.urlopen(cas_req, timeout=8.0) as resp:
            cas_info = json.loads(resp.read().decode("utf-8"))
            wasm_digest = cas_info["digest"]
    except Exception:
        return False
    deploy = {
        "name": WORKER_NAME,
        "wasm_digest": wasm_digest,
        "wasm_len": len(wasm_bytes),
        "routes": [
            {"host": "do.local", "path_prefix": "/", "do_class": None},
            {"host": "do.local", "path_prefix": "/wf", "do_class": "Workflow"},
            {"host": "do.local", "path_prefix": "/bank", "do_class": "BankAccount"},
        ],
        "do_classes": [
            {"name": "Workflow", "idle_hibernate_ms": 60000, "max_fuel": 2000000, "max_memory_mb": 16},
            {"name": "BankAccount", "idle_hibernate_ms": 60000, "max_fuel": 5000000, "max_memory_mb": 16},
        ],
        "env": {},
        "databases": [],
    }
    st, _ = http_json(leader_node, "POST", "/v1/workers", deploy, timeout=5.0)
    if st not in (200, 201):
        return False

    # Seed an encrypted secret canary so S3 backup inspection proves zero plaintext leakage!
    st_sec, _ = http_json(
        leader_node,
        "PUT",
        "/v1/secrets/dr_canary",
        {"value": list(b"kinoko-secret-canary")},
        timeout=4.0,
    )
    if st_sec not in (200, 201):
        return False

    # Wait for all 8 shards to be created and elect leaders.
    deadline = time.time() + 15
    while time.time() < deadline:
        st_w, wlist = http_json(leader_node, "GET", "/v1/workers", None, timeout=2.0)
        if st_w == 200 and len(wlist.get("shards", [])) >= 8:
            SHARD_SPECS = wlist["shards"]
            shards_map = poll_shards()
            leaders = sum(1 for sl in shards_map.values() for s in sl if s.get("is_leader"))
            if leaders >= 8:
                # Warm up Wasm compilation before declaring the cluster ready to Kinoko.
                st_w1, _ = do_view(leader_node, "Workflow", "warmup", timeout=5.0)
                if st_w1 == 200:
                    READY = True
                    return True
        time.sleep(0.25)
    return False


def action_do_inc(wf_id, node_idx):
    global NEXT_SEQ, ACKED_UPDATES, DO_MIGRATED_UPDATES, LINEARIZABILITY_VIOLATION, ATOMIC_STEP_VIOLATION
    with LOCK:
        seq = NEXT_SEQ
        NEXT_SEQ += 1
        # Herlihy-Wing strict linearizability: any update starting AFTER `min_lsn_before` was acked
        # MUST commit at `lsn >= min_lsn_before` (concurrent in-flight writes may finish out of order).
        min_lsn_before = MAX_SEEN_LSN.get(wf_id, 0)
    node = pick_node(node_idx)
    st, data = do_call(node, "Workflow", wf_id, "/inc", {"seq": seq})
    if st == 200:
        lsn = int(data.get("lsn", 0))
        body = decode_sdk_body(data.get("response"))
        with LOCK:
            ACKED_UPDATES += 1
            if f"{WORKER_NAME}/Workflow/{wf_id}" in MIGRATED_OBJS:
                DO_MIGRATED_UPDATES += 1
            ACKED_SEQS.setdefault(wf_id, set()).add(seq)
            if lsn < min_lsn_before:
                LINEARIZABILITY_VIOLATION += 1
            MAX_SEEN_LSN[wf_id] = max(MAX_SEEN_LSN.get(wf_id, 0), lsn)
            if isinstance(body, dict):
                seen = set(body.get("seqs", []))
                if seq not in seen:
                    ATOMIC_STEP_VIOLATION += 1
                LSN_SNAPSHOTS[(wf_id, lsn)] = seen
    return st if st in (200, 409, 422, 503, 504) else 503


def action_do_view(wf_id, node_idx):
    global LINEARIZABILITY_VIOLATION, TIME_TRAVEL_VIOLATION, RPO_LOST, N4_VIEW_OK
    node = pick_node(node_idx)
    with LOCK:
        min_lsn_before = MAX_SEEN_LSN.get(wf_id, 0)
        expected_before = set(ACKED_SEQS.get(wf_id, set()))
    st, data = do_view(node, "Workflow", wf_id)
    if st == 200:
        lsn = int(data.get("lsn", 0))
        body = decode_sdk_body(data.get("response"))
        with LOCK:
            if node == DYNAMIC_NODE:
                N4_VIEW_OK += 1
            if lsn < min_lsn_before:
                LINEARIZABILITY_VIOLATION += 1
            MAX_SEEN_LSN[wf_id] = max(MAX_SEEN_LSN.get(wf_id, 0), lsn)
            if isinstance(body, dict):
                seen = set(body.get("seqs", []))
                if not expected_before.issubset(seen):
                    RPO_LOST += 1
            # Also spot-check recent historical `AT LSN` immutability if we have an earlier snapshot!
            # (Older snapshots below `gc_cutoff_lsn` fail closed cleanly after DO auto-GC.)
            hist = sorted(
                ((k[1], v) for k, v in LSN_SNAPSHOTS.items() if k[0] == wf_id and k[1] < lsn),
                key=lambda item: item[0],
            )
        if hist:
            hist_lsn, want_seqs = hist[-1]
            st_h, dh = do_view(node, "Workflow", wf_id, lsn=hist_lsn)
            if st_h == 200:
                hb = decode_sdk_body(dh.get("response"))
                if isinstance(hb, dict) and set(hb.get("seqs", [])) != want_seqs:
                    with LOCK:
                        TIME_TRAVEL_VIOLATION += 1
    return st if st in (200, 409, 422, 503, 504) else 503


def action_bank_transfer(src_i, dst_i, amt):
    global NEXT_TX, BANK_IN_FLIGHT_CALLS, BANK_TRANSFER_EPOCH
    src = f"acct-{src_i}"
    dst = f"acct-{dst_i}"
    with LOCK:
        tx_id = f"tx-{NEXT_TX}"
        NEXT_TX += 1
        BANK_IN_FLIGHT_CALLS += 1
        BANK_TRANSFER_EPOCH += 1
    try:
        st, data = do_call(
            NODES[0],
            "BankAccount",
            src,
            "/transfer",
            {"worker": WORKER_NAME, "to_id": dst, "amount": amt, "tx_id": tx_id},
        )
        if st == 200:
            resp_st = data.get("response", {}).get("status", 0)
            if resp_st == 200:
                with LOCK:
                    TRANSFERS_SENT[tx_id] = (src, dst, amt)
            elif resp_st == 409:
                return 409
        return st if st in (200, 409, 422, 503, 504) else 503
    finally:
        with LOCK:
            BANK_IN_FLIGHT_CALLS -= 1
            BANK_TRANSFER_EPOCH += 1


def action_workflow_fetch(wf_id):
    url = f"{WEBHOOK_BASE}/webhook?id={wf_id}"
    st, data = do_call(NODES[0], "Workflow", wf_id, "/fetch", {"url": url, "defer_reply": False})
    if st in (200, 202):
        with LOCK:
            PENDING_FETCHES.add(wf_id)
        return 202 if st == 202 else 200
    return st if st in (200, 202, 409, 503, 504) else 503


def action_schedule_alarm(wf_id):
    global NEXT_ALARM
    with LOCK:
        tag = f"al-{NEXT_ALARM}"
        NEXT_ALARM += 1
    now_ms = int(time.time() * 1000)
    st, _ = do_call(
        NODES[0],
        "Workflow",
        wf_id,
        "/alarm",
        {"fire_at_ms": now_ms + 300, "tag": tag, "reschedule_next_ms": now_ms + 650},
    )
    if st == 200:
        with LOCK:
            SCHEDULED_ALARMS.setdefault(wf_id, set()).add(tag)
            SCHEDULED_ALARMS[wf_id].add(f"{tag}-next")
    return st if st in (200, 409, 503, 504) else 503


def action_fork(wf_id):
    global NEXT_FORK, FORKS_OK, FORK_ISOLATION_VIOLATION
    with LOCK:
        snaps = [(k[1], set(v)) for k, v in LSN_SNAPSHOTS.items() if k[0] == wf_id]
        if not snaps:
            return 200
        fork_lsn, want_seqs = snaps[-1]
        dst_id = f"{wf_id}-fork-{NEXT_FORK}"
        NEXT_FORK += 1
    st, _ = http_json(
        NODES[0],
        "POST",
        f"/v1/do/{WORKER_NAME}/Workflow/{wf_id}/fork",
        {"dst_id": dst_id, "lsn": fork_lsn},
        timeout=4.0,
    )
    if st == 200:
        st_v, dv = do_view(NODES[0], "Workflow", dst_id)
        if st_v == 200:
            body = decode_sdk_body(dv.get("response"))
            if isinstance(body, dict):
                if set(body.get("seqs", [])) != want_seqs:
                    with LOCK:
                        FORK_ISOLATION_VIOLATION += 1
                else:
                    with LOCK:
                        FORKS[dst_id] = {"expected_seqs": want_seqs}
                        FORKS_OK += 1
    return st if st in (200, 409, 503, 504) else 503


def action_evict_wake(wf_id):
    global COLD_S3_WAKES, RPO_LOST, MEMORY_BOUND_VIOLATION
    sid = shard_for(WORKER_NAME, "Workflow", wf_id)
    target_key = f"{WORKER_NAME}/Workflow/{wf_id}"
    pre_shards = poll_shards()
    pre_tok = 0
    pre_obj_tok = 0
    for sl in pre_shards.values():
        for s in sl:
            if s.get("shard_id") == sid and s.get("is_leader"):
                pre_tok = max(pre_tok, int(s.get("next_fence_token", 0)))
                for o in s.get("objects", []):
                    if o.get("key") == target_key:
                        pre_obj_tok = max(pre_obj_tok, int(o.get("fence_token", 0)))
    st, ev = http_json(NODES[0], "POST", f"/v1/do/{WORKER_NAME}/Workflow/{wf_id}/evict", {}, timeout=4.0)
    if st != 200:
        return st if st in (409, 503, 504) else 503
    if ev.get("evicted"):
        if pre_obj_tok > 0:
            with LOCK:
                EVICTED_FENCE_BY_OBJ[target_key] = max(EVICTED_FENCE_BY_OBJ.get(target_key, 0), pre_obj_tok)
        # Confirm evicted DO has 0 active entry on the highest-term shard leader
        # (unless a concurrent call legitimately re-claimed it with a strictly newer fence_token > pre_tok).
        shards_map = poll_shards()
        best = None
        for sl in shards_map.values():
            for s in sl:
                if s.get("shard_id") == sid and s.get("is_leader"):
                    term = int(s.get("term", 0))
                    if best is None or term > best[0]:
                        best = (term, s)
        if best is not None:
            for o in best[1].get("objects", []):
                if o.get("key") == target_key and int(o.get("fence_token", 0)) <= pre_tok:
                    with LOCK:
                        MEMORY_BOUND_VIOLATION += 1
        # Cold-wake via a read/inc and confirm RPO=0!
        with LOCK:
            expected_before = set(ACKED_SEQS.get(wf_id, set()))
        st_w, dw = do_view(NODES[1], "Workflow", wf_id)
        if st_w == 200:
            body = decode_sdk_body(dw.get("response"))
            with LOCK:
                if isinstance(body, dict) and not expected_before.issubset(set(body.get("seqs", []))):
                    RPO_LOST += 1
                else:
                    COLD_S3_WAKES += 1
    return 200


def action_compact(shard_id):
    global COMPACTIONS_OK
    shards_map = poll_shards()
    for node, sl in shards_map.items():
        for s in sl:
            if s.get("shard_id") == shard_id and s.get("is_leader"):
                st, _ = http_json(node, "POST", f"/v1/do/shards/{shard_id}/compact", {}, timeout=4.0)
                if st == 200:
                    with LOCK:
                        COMPACTIONS_OK += 1
                    return 200
                return st if st in (409, 503, 504) else 503
    return 503


def action_zombie_step(wf_id):
    global ZOMBIE_ACCEPTED, ZOMBIE_REJECTED
    sid = shard_for(WORKER_NAME, "Workflow", wf_id)
    target_key = f"{WORKER_NAME}/Workflow/{wf_id}"
    shards_map = poll_shards()
    # Pick highest-term leader for `sid`
    best = None
    for node, sl in shards_map.items():
        for s in sl:
            if s.get("shard_id") == sid and s.get("is_leader"):
                term = int(s.get("term", 0))
                if best is None or term > best[0]:
                    best = (term, node, s)
    if best is None:
        return 503
    _, node, s = best
    obj = next((o for o in s.get("objects", []) if o.get("key") == target_key), None)
    if obj is not None and obj.get("owner") is not None:
        # Target DO has an active claim: send a strictly stale token (< obj.fence_token).
        # Monotonicity guarantees `obj_tok - 1` can never match any current or future claim!
        obj_tok = int(obj.get("fence_token", 0))
        stale_tok = obj_tok - 1 if obj_tok >= 2 else 0
        expected_lsn = int(obj.get("committed_lsn", 0))
    else:
        # Target DO was unclaimed or evicted in our snapshot: ONLY send a token proven dead
        # by a prior committed EvictDormant (never `LAST_FENCE_BY_OBJ`, which a concurrent
        # `do_inc` could advance to the brand-new live token while `poll_shards()` was running!),
        # or 0 if never evicted.
        with LOCK:
            stale_tok = EVICTED_FENCE_BY_OBJ.get(target_key, 0)
            expected_lsn = MAX_SEEN_LSN.get(wf_id, 0)
    raw = {
        "commit": {
            "key": target_key,
            "fence_token": stale_tok,
            "expected_lsn": expected_lsn,
            "records": [{"PageImage": {"page_id": "1:0", "data": [0] * 4096}}],
            "new_effects": [],
            "set_alarms": [],
            "cancel_alarms": [],
            "now_ms": int(time.time() * 1000),
        }
    }
    st, _ = http_json(node, "POST", f"/v1/do/shards/{sid}/step", raw, timeout=3.0)
    if st == 200:
        with LOCK:
            ZOMBIE_ACCEPTED += 1
    elif st == 409:
        with LOCK:
            ZOMBIE_REJECTED += 1
    return st if st in (200, 409, 503, 504) else 503


def action_wasm_runaway(wf_id):
    global WASM_TRAPS_CONTAINED, WASM_ISOLATION_VIOLATION
    st, _ = do_call(NODES[0], "Workflow", wf_id, "/runaway", {}, timeout=4.0)
    if st == 422:
        with LOCK:
            WASM_TRAPS_CONTAINED += 1
        return 422
    if st == 200:
        with LOCK:
            WASM_ISOLATION_VIOLATION += 1
    return st if st in (409, 422, 503, 504) else 503


def action_node_join(role):
    global N4_IN_CLUSTER, N4_VOTER_JOINS
    states = poll_states()
    leader = next((n for n, s in states.items() if s.get("is_leader")), None)
    if not leader:
        return 503
    st, _ = http_json(
        DYNAMIC_AGENT,
        "POST",
        "/join",
        {"peer": leader, "role": role, "peer_addr": DYNAMIC_PEER_ADDR},
        timeout=5.0,
    )
    if st == 200:
        with LOCK:
            N4_IN_CLUSTER = True
            if role == "voter":
                N4_VOTER_JOINS += 1
        return 200
    return 503


def action_node_remove():
    global N4_IN_CLUSTER
    states = poll_states()
    leader = next((n for n, s in states.items() if s.get("is_leader")), None)
    if not leader:
        return 503
    nodes = states[leader].get("state", {}).get("nodes", {})
    n4_id = None
    for nid, info in nodes.items():
        if info.get("control_addr") == DYNAMIC_PEER_ADDR:
            n4_id = nid
            break
    if n4_id is None:
        http_json(DYNAMIC_AGENT, "POST", "/stop", {}, timeout=2.0)
        with LOCK:
            N4_IN_CLUSTER = False
        return 200
    # Remove from Raft membership BEFORE stopping n4 so 4-voter quorum stays healthy!
    st, _ = http_json(leader, "DELETE", f"/v1/nodes/{n4_id}", None, timeout=4.0)
    if st in (200, 404):
        http_json(DYNAMIC_AGENT, "POST", "/stop", {}, timeout=2.0)
        with LOCK:
            N4_IN_CLUSTER = False
        return 200
    return 503


def action_raft_backup():
    global RAFT_MANUAL_BACKUPS, RAFT_EPOCH
    states = poll_states()
    leader = next((n for n, s in states.items() if s.get("is_leader")), None)
    if not leader:
        return 503
    with LOCK:
        RAFT_EPOCH += 1
        ep = RAFT_EPOCH
    # Advance Core Raft state with a fresh KV marker so periodic/manual backups sync new indexes.
    http_json(
        leader,
        "PUT",
        "/v1/kv/dr-epoch",
        {"value": list(f"epoch-{ep}".encode("utf-8")), "expected_version": None},
        timeout=3.0,
    )
    st, _ = http_json(leader, "POST", "/v1/raft/backup", {}, timeout=4.0)
    if st == 200:
        with LOCK:
            RAFT_MANUAL_BACKUPS += 1
        return 200
    return st if st in (409, 503, 504) else 503


def compute_observe():
    global FENCE_REGRESSION, MAX_FENCE_TOKEN, MEMORY_BOUND_VIOLATION, SPLIT_BRAIN_VIOLATION
    global CONSERVATION_VIOLATION, DOUBLE_CREDIT_VIOLATION, TRANSFERS_COMPLETED
    global WORKFLOWS_COMPLETED, ALARMS_COMPLETED, RPO_LOST
    global LAST_OBS_TS, LAST_OBS_RESULT

    now_t = time.time()
    if LAST_OBS_RESULT is not None and (now_t - LAST_OBS_TS) < 0.35:
        return LAST_OBS_RESULT

    with OBS_LOCK:
        now_t = time.time()
        if LAST_OBS_RESULT is not None and (now_t - LAST_OBS_TS) < 0.35:
            return LAST_OBS_RESULT
        res = _compute_observe_uncached()
        LAST_OBS_TS = time.time()
        LAST_OBS_RESULT = res
        return res


def _compute_observe_uncached():
    global FENCE_REGRESSION, MAX_FENCE_TOKEN, MEMORY_BOUND_VIOLATION, SPLIT_BRAIN_VIOLATION
    global CONSERVATION_VIOLATION, DOUBLE_CREDIT_VIOLATION, TRANSFERS_COMPLETED
    global WORKFLOWS_COMPLETED, ALARMS_COMPLETED, RPO_LOST, DO_MIGRATIONS
    global S3_PACK_PUTS, S3_MANIFEST_PUTS, S3_RANGE_GETS, S3_DELETES, S3_LEGACY_TIMELINE_PUTS
    global S3_RAFT_BACKUP_PUTS, RAFT_BACKUP_VALID, RAFT_BACKUP_TERM, RAFT_BACKUP_INDEX
    global RAFT_BACKUP_REGRESSION, RAFT_BACKUP_PLAINTEXT_LEAK
    global COST_INVARIANT_VIOLATION, COSTS_DO_AND_RAFT_TRACKED
    global N4_IN_CLUSTER, N4_VOTER_JOINS

    s3_fut = OBS_POOL.submit(poll_s3_stats, 0.45)
    states, shards_map = poll_states_and_shards(timeout=0.65)
    try:
        s3_stats = s3_fut.result(timeout=0.15)
    except Exception:
        s3_stats = None
    live_raft_idx = 0
    if isinstance(s3_stats, dict):
        with LOCK:
            S3_PACK_PUTS = max(S3_PACK_PUTS, int(s3_stats.get("pack_puts", 0)))
            S3_MANIFEST_PUTS = max(S3_MANIFEST_PUTS, int(s3_stats.get("manifest_puts", 0)))
            S3_RANGE_GETS = max(S3_RANGE_GETS, int(s3_stats.get("range_gets", 0)))
            S3_DELETES = max(S3_DELETES, int(s3_stats.get("deletes", 0)))
            S3_LEGACY_TIMELINE_PUTS = max(
                S3_LEGACY_TIMELINE_PUTS, int(s3_stats.get("legacy_timeline_puts", 0))
            )
            S3_RAFT_BACKUP_PUTS = max(S3_RAFT_BACKUP_PUTS, int(s3_stats.get("raft_backup_puts", 0)))
            if s3_stats.get("raft_backup_valid"):
                RAFT_BACKUP_VALID = True
            RAFT_BACKUP_TERM = max(RAFT_BACKUP_TERM, int(s3_stats.get("raft_backup_term", 0)))
            RAFT_BACKUP_INDEX = max(RAFT_BACKUP_INDEX, int(s3_stats.get("raft_backup_index", 0)))
            live_raft_idx = int(s3_stats.get("live_raft_max_index", 0))
            RAFT_BACKUP_REGRESSION = max(
                RAFT_BACKUP_REGRESSION, int(s3_stats.get("raft_backup_regression", 0))
            )
            RAFT_BACKUP_PLAINTEXT_LEAK = max(
                RAFT_BACKUP_PLAINTEXT_LEAK, int(s3_stats.get("raft_backup_plaintext_leak", 0))
            )

    best_leader = None
    for n, s in states.items():
        if s.get("is_leader"):
            term = int(s.get("term", 0))
            if best_leader is None or term > best_leader[0]:
                best_leader = (term, n, s)
    has_leader = best_leader is not None
    if best_leader is not None:
        nodes_map = best_leader[2].get("state", {}).get("nodes", {})
        n4_info = next(
            (info for info in nodes_map.values() if info.get("control_addr") == DYNAMIC_PEER_ADDR),
            None,
        )
        with LOCK:
            N4_IN_CLUSTER = n4_info is not None
            if n4_info is not None and n4_info.get("role") == "Voter":
                N4_VOTER_JOINS = max(N4_VOTER_JOINS, 1)
    leader_applied_index = int(best_leader[2].get("applied_index", 0)) if best_leader else 0
    leader_durable_index = (
        int(best_leader[2].get("durable_applied_index") or leader_applied_index)
        if best_leader
        else 0
    )
    backup_slack = int(os.environ.get("RAFT_BACKUP_SYNC_SLACK", "0"))
    raft_backup_synced = bool(
        RAFT_BACKUP_VALID
        and leader_applied_index > 0
        and (live_raft_idx + backup_slack) >= leader_durable_index
    )

    # Verify cluster-wide AWS S3 cost endpoint (`GET /v1/costs`) math & subsystem accounting.
    cost_node = best_leader[1] if best_leader else (next(iter(states.keys()), None))
    if cost_node:
        st_c, cdata = http_json(cost_node, "GET", "/v1/costs", None, timeout=0.65)
        if st_c == 200 and isinstance(cdata, dict) and "cluster_total" in cdata:
            ct = cdata["cluster_total"]
            cnodes = cdata.get("nodes", {})
            tot = ct.get("total", {})
            rates = ct.get("rates", {})
            sum_puts = sum(int(nv.get("total", {}).get("puts", 0)) for nv in cnodes.values())
            sum_rng = sum(int(nv.get("total", {}).get("range_gets", 0)) for nv in cnodes.values())
            est_mo = float(ct.get("estimated_monthly_total_usd", -1.0))
            if (
                rates.get("pricing_model") != "aws-s3-standard"
                or int(tot.get("puts", -1)) != sum_puts
                or int(tot.get("range_gets", -1)) != sum_rng
                or est_mo < 0.0
                or est_mo != est_mo  # NaN check
            ):
                with LOCK:
                    COST_INVARIANT_VIOLATION += 1
            subs = ct.get("by_subsystem", {})
            do_sub = subs.get("do_shards", {})
            raft_sub = subs.get("raft", {})
            if (
                int(do_sub.get("puts", 0)) >= 1
                and int(do_sub.get("range_gets", 0)) >= 1
                and int(raft_sub.get("puts", 0)) >= 1
            ):
                with LOCK:
                    COSTS_DO_AND_RAFT_TRACKED = True

    # Check single-writer ownership, monotonic shard fence_tokens, and bounded layer_cache!
    leaders_by_shard = {}
    owners_by_obj = {}
    for node, sl in shards_map.items():
        for s in sl:
            sid = int(s.get("shard_id", 0))
            if s.get("cached_layers", 0) > s.get("max_cached_layers", 1):
                with LOCK:
                    MEMORY_BOUND_VIOLATION += 1
            if s.get("is_leader"):
                term = int(s.get("term", 0))
                prev = leaders_by_shard.get(sid)
                if prev is None or term > prev[0]:
                    leaders_by_shard[sid] = (term, node, s)

    for sid, (term, _, s) in leaders_by_shard.items():
        tok = int(s.get("next_fence_token", 0))
        with LOCK:
            prev_term = MAX_TERM_BY_SHARD.get(sid, 0)
            if term >= prev_term:
                prev_tok = MAX_FENCE_BY_SHARD.get(sid, 0)
                if tok < prev_tok:
                    FENCE_REGRESSION += 1
                MAX_TERM_BY_SHARD[sid] = term
                MAX_FENCE_BY_SHARD[sid] = max(prev_tok, tok)
            MAX_FENCE_TOKEN = max(MAX_FENCE_TOKEN, tok)
        for obj in s.get("objects", []):
            k = obj.get("key")
            owner = obj.get("owner")
            if owner is not None:
                if k in owners_by_obj and owners_by_obj[k] != owner:
                    with LOCK:
                        SPLIT_BRAIN_VIOLATION += 1
                owners_by_obj[k] = owner
                obj_ft = int(obj.get("fence_token", 0))
                with LOCK:
                    if obj_ft > 0:
                        LAST_FENCE_BY_OBJ[k] = max(LAST_FENCE_BY_OBJ.get(k, 0), obj_ft)
                    prev_owner = LAST_OWNER_BY_OBJ.get(k)
                    if prev_owner is not None and prev_owner != owner:
                        MIGRATED_OBJS.add(k)
                        DO_MIGRATIONS += 1
                    LAST_OWNER_BY_OBJ[k] = owner

    # Check bank balances & workflows in ONE bounded parallel batch when all 8 shards have leaders!
    all_shards_healthy = len(leaders_by_shard) >= 8
    bank_drained = False
    if all_shards_healthy:
        with LOCK:
            has_transfers = bool(TRANSFERS_SENT)
            bank_in_flight_before = BANK_IN_FLIGHT_CALLS
            bank_epoch_before = BANK_TRANSFER_EPOCH
            touched_wfs = sorted(set(ACKED_SEQS.keys()) | set(SCHEDULED_ALARMS.keys()) | set(PENDING_FETCHES))
            expected_wf_before = {wf_id: set(ACKED_SEQS.get(wf_id, set())) for wf_id in touched_wfs}

        in_flight_bank_msgs = sum(
            int(o.get("outbox_len", 0)) + int(o.get("inbox_len", 0))
            for (_, _, s) in leaders_by_shard.values()
            for o in s.get("objects", [])
            if "/BankAccount/" in o.get("key", "")
        )

        def leader_node_for(cls, obj_id):
            sid = shard_for(WORKER_NAME, cls, obj_id)
            entry = leaders_by_shard.get(sid)
            return entry[1] if entry is not None else NODES[0]

        futs = {}
        if not has_transfers:
            bank_drained = True
        else:
            for acct in BANK_ACCTS:
                futs[OBS_POOL.submit(do_view, leader_node_for("BankAccount", acct), "BankAccount", acct, None, 0.9)] = ("bank", acct)
        for wf_id in touched_wfs:
            futs[OBS_POOL.submit(do_view, leader_node_for("Workflow", wf_id), "Workflow", wf_id, None, 0.9)] = ("wf", wf_id)

        if futs:
            done, _ = concurrent.futures.wait(futs.keys(), timeout=1.05)
            balances = []
            applied_counts = {}
            wf_done = 0
            al_done = 0
            for f in done:
                kind, obj_id = futs[f]
                try:
                    st, dv = f.result()
                except Exception:
                    continue
                if st != 200:
                    continue
                b = decode_sdk_body(dv.get("response"))
                if not isinstance(b, dict):
                    continue
                if kind == "bank":
                    balances.append(int(b.get("balance", 1000)))
                    for tx in b.get("applied_txs", []):
                        applied_counts[tx] = applied_counts.get(tx, 0) + 1
                else:
                    with LOCK:
                        if not expected_wf_before.get(obj_id, set()).issubset(set(b.get("seqs", []))):
                            RPO_LOST += 1
                        if b.get("status") == "done":
                            wf_done += 1
                        fired = set(b.get("alarms_fired", []))
                        for tag in SCHEDULED_ALARMS.get(obj_id, set()):
                            if tag in fired:
                                al_done += 1

            suspect_conservation = False
            if has_transfers and len(balances) == len(BANK_ACCTS):
                with LOCK:
                    TRANSFERS_COMPLETED = max(TRANSFERS_COMPLETED, len(applied_counts))
                    for cnt in applied_counts.values():
                        if cnt > 1:
                            DOUBLE_CREDIT_VIOLATION += 1
                    quiet_bank = (
                        in_flight_bank_msgs == 0
                        and bank_in_flight_before == 0
                        and BANK_IN_FLIGHT_CALLS == 0
                        and BANK_TRANSFER_EPOCH == bank_epoch_before
                    )
                    if quiet_bank:
                        if sum(balances) == BANK_INITIAL_TOTAL:
                            bank_drained = True
                        else:
                            suspect_conservation = True
            if suspect_conservation:
                # 2nd-pass Chandy-Lamport confirmation: eliminates false positives when a SendDo
                # message jumped from src.outbox to dst.inbox across a non-atomic multi-node poll!
                sh2 = poll_shards(timeout=0.5)
                l2 = {}
                for node, sl in sh2.items():
                    for s in sl:
                        if s.get("is_leader"):
                            sid = int(s.get("shard_id", 0))
                            term = int(s.get("term", 0))
                            prev = l2.get(sid)
                            if prev is None or term > prev[0]:
                                l2[sid] = (term, s)
                in_flight_2 = sum(
                    int(o.get("outbox_len", 0)) + int(o.get("inbox_len", 0))
                    for (_, s) in l2.values()
                    for o in s.get("objects", [])
                    if "/BankAccount/" in o.get("key", "")
                )
                if len(l2) >= 8 and in_flight_2 == 0:
                    bf2 = {OBS_POOL.submit(do_view, NODES[0], "BankAccount", acct, None, 0.5): acct for acct in BANK_ACCTS}
                    d2, _ = concurrent.futures.wait(bf2.keys(), timeout=0.6)
                    bal2 = []
                    for f in d2:
                        try:
                            st, dv = f.result()
                            if st == 200:
                                b = decode_sdk_body(dv.get("response"))
                                if isinstance(b, dict):
                                    bal2.append(int(b.get("balance", 1000)))
                        except Exception:
                            pass
                    if len(bal2) == len(BANK_ACCTS):
                        with LOCK:
                            if (
                                BANK_IN_FLIGHT_CALLS == 0
                                and BANK_TRANSFER_EPOCH == bank_epoch_before
                            ):
                                if sum(bal2) == BANK_INITIAL_TOTAL:
                                    bank_drained = True
                                else:
                                    CONSERVATION_VIOLATION += 1
            if touched_wfs:
                with LOCK:
                    WORKFLOWS_COMPLETED = max(WORKFLOWS_COMPLETED, wf_done)
                    ALARMS_COMPLETED = max(ALARMS_COMPLETED, al_done)

    # Check that every active DO across all 8 shard leaders has flushed its latest committed LSN to S3!
    all_dos_flushed_to_s3 = all_shards_healthy and all(
        int(o.get("flushed_to_s3_lsn", 0)) >= int(o.get("committed_lsn", 0))
        for (_, _, s) in leaders_by_shard.values()
        for o in s.get("objects", [])
    )

    with LOCK:
        converged = (
            READY
            and has_leader
            and all_shards_healthy
            and bank_drained
            and all_dos_flushed_to_s3
            and raft_backup_synced
            and RPO_LOST == 0
            and CONSERVATION_VIOLATION == 0
        )
        return {
            "phase": f"sh{len(leaders_by_shard)}_u{min(ACKED_UPDATES,8)}_t{min(TRANSFERS_COMPLETED,3)}_w{min(WORKFLOWS_COMPLETED,2)}",
            "has_leader": has_leader,
            "n4_in_cluster": N4_IN_CLUSTER,
            "converged": converged,
            "all_dos_flushed_to_s3": all_dos_flushed_to_s3,
            "raft_backup_synced": raft_backup_synced,
            "max_fence_token": MAX_FENCE_TOKEN,
            "split_brain_violation": SPLIT_BRAIN_VIOLATION,
            "fence_regression": FENCE_REGRESSION,
            "zombie_accepted": ZOMBIE_ACCEPTED,
            "rpo_lost": RPO_LOST,
            "linearizability_violation": LINEARIZABILITY_VIOLATION,
            "conservation_violation": CONSERVATION_VIOLATION,
            "double_credit_violation": DOUBLE_CREDIT_VIOLATION,
            "atomic_step_violation": ATOMIC_STEP_VIOLATION,
            "time_travel_violation": TIME_TRAVEL_VIOLATION,
            "fork_isolation_violation": FORK_ISOLATION_VIOLATION,
            "alarm_clobber_violation": ALARM_CLOBBER_VIOLATION,
            "wasm_isolation_violation": WASM_ISOLATION_VIOLATION,
            "memory_bound_violation": MEMORY_BOUND_VIOLATION,
            "acked_updates": ACKED_UPDATES,
            "transfers_completed": TRANSFERS_COMPLETED,
            "workflows_completed": WORKFLOWS_COMPLETED,
            "alarms_completed": ALARMS_COMPLETED,
            "cold_s3_wakes": COLD_S3_WAKES,
            "n4_view_ok": N4_VIEW_OK,
            "n4_voter_joins": N4_VOTER_JOINS,
            "do_migrations": DO_MIGRATIONS,
            "do_migrated_updates": DO_MIGRATED_UPDATES,
            "forks_ok": FORKS_OK,
            "zombie_rejected": ZOMBIE_REJECTED,
            "wasm_traps_contained": WASM_TRAPS_CONTAINED,
            "compactions_ok": COMPACTIONS_OK,
            "s3_pack_puts": S3_PACK_PUTS,
            "s3_manifest_puts": S3_MANIFEST_PUTS,
            "s3_range_gets": S3_RANGE_GETS,
            "s3_deletes": S3_DELETES,
            "s3_legacy_timeline_puts": S3_LEGACY_TIMELINE_PUTS,
            "s3_raft_backup_puts": S3_RAFT_BACKUP_PUTS,
            "raft_backup_regression": RAFT_BACKUP_REGRESSION,
            "raft_backup_plaintext_leak": RAFT_BACKUP_PLAINTEXT_LEAK,
            "raft_manual_backups": RAFT_MANUAL_BACKUPS,
            "cost_invariant_violation": COST_INVARIANT_VIOLATION,
            "costs_do_and_raft_tracked": COSTS_DO_AND_RAFT_TRACKED,
        }


class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        pass

    def _send(self, code, payload):
        body = json.dumps(payload).encode("utf-8") if not isinstance(payload, bytes) else payload
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path == "/health":
            return self._send(200, {"ok": True})
        if parsed.path == "/ready":
            if READY or bootstrap_cluster():
                return self._send(200, {"ready": True})
            return self._send(503, {"ready": False})
        if parsed.path == "/observe":
            return self._send(200, compute_observe())
        if parsed.path == "/webhook":
            qs = urllib.parse.parse_qs(parsed.query)
            return self._send(200, {"webhook": "ok", "id": qs.get("id", [""])[0]})
        return self._send(404, {"err": "not found"})

    def do_POST(self):
        parsed = urllib.parse.urlparse(self.path)
        qs = urllib.parse.parse_qs(parsed.query)
        p = parsed.path
        if p == "/action/do_inc":
            code = action_do_inc(qs.get("id", ["wf-1"])[0], int(qs.get("node", ["0"])[0]))
        elif p == "/action/do_view":
            code = action_do_view(qs.get("id", ["wf-1"])[0], int(qs.get("node", ["0"])[0]))
        elif p == "/action/bank_transfer":
            code = action_bank_transfer(
                int(qs.get("src", ["1"])[0]),
                int(qs.get("dst", ["2"])[0]),
                int(qs.get("amt", ["50"])[0]),
            )
        elif p == "/action/workflow_fetch":
            code = action_workflow_fetch(qs.get("id", ["wf-1"])[0])
        elif p == "/action/schedule_alarm":
            code = action_schedule_alarm(qs.get("id", ["wf-1"])[0])
        elif p == "/action/fork":
            code = action_fork(qs.get("id", ["wf-1"])[0])
        elif p == "/action/evict_wake":
            code = action_evict_wake(qs.get("id", ["wf-1"])[0])
        elif p == "/action/compact":
            code = action_compact(int(qs.get("shard", ["0"])[0]))
        elif p == "/action/zombie_step":
            code = action_zombie_step(qs.get("id", ["wf-1"])[0])
        elif p == "/action/wasm_runaway":
            code = action_wasm_runaway(qs.get("id", ["wf-1"])[0])
        elif p == "/action/node_join":
            code = action_node_join(qs.get("role", ["worker"])[0])
        elif p == "/action/node_remove":
            code = action_node_remove()
        elif p == "/action/raft_backup":
            code = action_raft_backup()
        else:
            return self._send(404, {"err": "unknown action"})
        return self._send(code, {"status": code})


class ThreadedServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True


if __name__ == "__main__":
    port = int(os.environ.get("DRIVER_PORT", "9000"))
    srv = ThreadedServer(("0.0.0.0", port), Handler)
    srv.serve_forever()
