#!/usr/bin/env python3
"""Kinoko workload driver for 3-node Alakir Managed Postgres (real PostgreSQL 15).

Verifies:
  1. Zero split-brain primaries (at most one writable PostgreSQL instance at any instant)
  2. RPO = 0 under ANY 1 synchronous replication (every acknowledged SQL COMMIT survives
     primary kills, pauses, and network partitions)
  3. Single-primary VIP routing (`pg-app.alakir:5432` has <= 1 backend on every Alakir node)
  4. Strict serializability (linearizability) of SQL CAS + direct primary reads
  5. Strictly monotonic primary fencing tokens & automatic `pg_rewind` rejoin on heal
"""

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

import psycopg2

NODES = [n.strip() for n in os.environ.get("ALAKIR_NODES", "n1:7400,n2:7400,n3:7400").split(",") if n.strip()]
API_TOKEN = os.environ.get("API_TOKEN", "kinoko-pg-api-0001")
DB_NAME = "app"
LEASE_NAME = f"pg/{DB_NAME}/primary"
NODE_HOST_BY_ID = {1: "n1", 2: "n2", 3: "n3"}


def update_host_map(states):
    """Derive NodeId -> container hostname dynamically from ClusterState.nodes."""
    for st in states.values():
        for raw_id, node in st.get("state", {}).get("nodes", {}).items():
            ctrl = str(node.get("control_addr", ""))
            host = ctrl.rsplit(":", 1)[0] if ":" in ctrl else ctrl
            if host:
                NODE_HOST_BY_ID[int(raw_id)] = host

LOCK = threading.Lock()
OBS_LOCK = threading.Lock()
LAST_OBS_TS = 0.0
LAST_OBS_RESULT = None
MAX_LEADER_TERM = 0
OP_SEQ = 0
PG_PASSWORD = None
INITIAL_PRIMARY = None
MAX_FENCE_TOKEN = 0
FENCE_REGRESSION = 0
ACKED_SEQS = set()
CAS_ACKED_TOTAL = 0
SQL_READS_TOTAL = 0
CAS_WRITES = {}
CAS_READS = {}
REJOINED_STANDBY = False
READY_DONE = False

POOL = concurrent.futures.ThreadPoolExecutor(max_workers=16)
OBS_POOL = concurrent.futures.ThreadPoolExecutor(max_workers=24)


def next_seq():
    global OP_SEQ
    with LOCK:
        OP_SEQ += 1
        return OP_SEQ


def http_json(node, method, path, body=None, timeout=1.5):
    url = f"http://{node}{path}"
    data = json.dumps(body).encode("utf-8") if body is not None else None
    headers = {"Authorization": f"Bearer {API_TOKEN}"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            return resp.status, json.loads(raw) if raw else None
    except urllib.error.HTTPError as e:
        raw = e.read()
        try:
            parsed = json.loads(raw) if raw else None
        except Exception:
            parsed = raw.decode("utf-8", errors="replace")
        return e.code, parsed
    except Exception:
        return None, None


def poll_alakir_states(pool=None, timeout=0.6):
    use_pool = pool or POOL

    def fetch(node):
        status, data = http_json(node, "GET", "/v1/state", timeout=timeout)
        return node, data if status == 200 and isinstance(data, dict) else None

    futs = [use_pool.submit(fetch, n) for n in NODES]
    out = {}
    for f in futs:
        node, data = f.result()
        if data is not None:
            out[node] = data
    if out:
        update_host_map(out)
    return out


def find_raft_leader(states):
    leaders = []
    for node, st in states.items():
        if st.get("is_leader"):
            leaders.append((node, int(st.get("term", 0)), st))
    leaders.sort(key=lambda x: x[1], reverse=True)
    return leaders[0] if leaders else None


def pg_connect(host, timeout_s=1, stmt_ms=1800, user="app", dbname="app"):
    return psycopg2.connect(
        host=host,
        port=5432,
        user=user,
        password=PG_PASSWORD,
        dbname=dbname,
        connect_timeout=timeout_s,
        tcp_user_timeout=1500,
        options=f"-c statement_timeout={stmt_ms}",
    )


def probe_pg_node(host, stmt_ms=500):
    """Directly probe a PostgreSQL container: (reachable, in_recovery, seq_set)."""
    if not PG_PASSWORD:
        return {"reachable": False, "in_recovery": None, "seqs": None}
    conn = None
    try:
        conn = pg_connect(host, timeout_s=1, stmt_ms=stmt_ms)
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute("SELECT pg_is_in_recovery()")
            in_rec = bool(cur.fetchone()[0])
            seqs = set()
            try:
                cur.execute("SELECT client_seq FROM ledger")
                seqs = {int(r[0]) for r in cur.fetchall()}
            except Exception:
                seqs = None
            return {"reachable": True, "in_recovery": in_rec, "seqs": seqs}
    except Exception:
        return {"reachable": False, "in_recovery": None, "seqs": None}
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


def parse_password_from_url(url):
    parsed = urllib.parse.urlparse(url)
    return parsed.password


def ensure_ready():
    global PG_PASSWORD, INITIAL_PRIMARY, MAX_FENCE_TOKEN, READY_DONE
    if READY_DONE:
        return True

    states = poll_alakir_states()
    if len(states) != len(NODES):
        return False
    leader = find_raft_leader(states)
    if not leader or not leader[2].get("leader_ready"):
        return False
    lnode, _lterm, lst = leader
    if len(lst.get("state", {}).get("nodes", {})) < len(NODES):
        return False

    # 1. Provision 3-replica Managed Postgres `app` with ANY 1 sync replication.
    dbs = lst.get("state", {}).get("databases", {})
    if DB_NAME not in dbs:
        status, _ = http_json(
            lnode,
            "POST",
            "/v1/databases",
            {
                "name": DB_NAME,
                "replicas": 3,
                "pg_port": 5432,
                "lease_ttl_ms": 6000,
                "fence_margin_ms": 1500,
                "sync_replication": True,
            },
            timeout=3.0,
        )
        if status not in (200, 409):
            return False
        return False

    # 2. Fetch generated credentials.
    if not PG_PASSWORD:
        status, res = http_json(lnode, "GET", f"/v1/databases/{DB_NAME}/url", timeout=2.0)
        if status != 200 or not isinstance(res, dict) or not res.get("url"):
            return False
        PG_PASSWORD = parse_password_from_url(res["url"])
        if not PG_PASSWORD:
            return False

    # 3. Wait for 1 Primary + 2 Healthy Standbys reported in Alakir AND reachable in PostgreSQL.
    db = dbs.get(DB_NAME, {})
    mstates = db.get("member_states", {})
    primaries = [int(nid) for nid, ms in mstates.items() if ms.get("role") == "Primary" and ms.get("healthy")]
    standbys = [int(nid) for nid, ms in mstates.items() if ms.get("role") == "Standby" and ms.get("healthy")]
    if len(primaries) != 1 or len(standbys) != 2:
        return False

    primary_id = primaries[0]
    primary_host = NODE_HOST_BY_ID[primary_id]

    # 4. Verify real Postgres sync replication is active & create test tables!
    conn = None
    try:
        conn = pg_connect(primary_host, timeout_s=2, stmt_ms=3000, user="postgres", dbname="app")
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute("SELECT pg_is_in_recovery()")
            if cur.fetchone()[0]:
                return False
            cur.execute(
                "SELECT count(*) FROM pg_stat_replication WHERE sync_state IN ('sync', 'quorum')"
            )
            sync_cnt = int(cur.fetchone()[0])
            if sync_cnt < 1:
                return False
            cur.execute(
                "CREATE TABLE IF NOT EXISTS ledger ("
                "  id SERIAL PRIMARY KEY,"
                "  client_seq BIGINT UNIQUE NOT NULL,"
                "  writer TEXT NOT NULL"
                ")"
            )
            cur.execute(
                "CREATE TABLE IF NOT EXISTS reg ("
                "  k TEXT PRIMARY KEY,"
                "  ver BIGINT NOT NULL,"
                "  val TEXT NOT NULL"
                ")"
            )
            cur.execute("GRANT ALL ON TABLE ledger, reg TO app")
            cur.execute("GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO app")
    except Exception:
        return False
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass

    # 5. Confirm both standbys have replayed the DDL so queries work immediately on all 3 nodes.
    for sid in standbys:
        p = probe_pg_node(NODE_HOST_BY_ID[sid])
        if not p["reachable"] or p["in_recovery"] is not True or p["seqs"] is None:
            return False

    lease = lst.get("state", {}).get("leases", {}).get(LEASE_NAME, {})
    with LOCK:
        INITIAL_PRIMARY = primary_id
        MAX_FENCE_TOKEN = int(lease.get("fence_token", 1))
        READY_DONE = True
    return True


def active_primary_host(states=None):
    if states is None:
        states = poll_alakir_states()
    leader = find_raft_leader(states)
    if not leader:
        return None, None
    lst = leader[2]
    ep = lst.get("service_endpoints", {}).get(f"pg-{DB_NAME}", {})
    backends = ep.get("backends", [])
    if not backends:
        return None, None
    pid = int(backends[0]["node_id"])
    return pid, NODE_HOST_BY_ID.get(pid)


def do_sql_write():
    pid, host = active_primary_host()
    if not host:
        return 503, {"err": "no active primary"}
    seq = next_seq()
    conn = None
    try:
        conn = pg_connect(host, timeout_s=1, stmt_ms=2000)
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO ledger (client_seq, writer) VALUES (%s, %s) RETURNING id",
                (seq, f"n{pid}"),
            )
            row_id = int(cur.fetchone()[0])
        conn.commit()
        # PostgreSQL's statement_timeout cancels SyncRepWaitForLSN with a WARNING
        # (not an ERROR!) and returns COMMIT success even though the WAL was NOT
        # replicated to any synchronous standby. Never count that as an RPO=0 ack!
        if any("synchronous replication" in n for n in conn.notices):
            return 503, {"err": "sync_rep_wait_canceled", "node": host}
        with LOCK:
            ACKED_SEQS.add(seq)
        return 200, {"seq": seq, "id": row_id, "node": host}
    except Exception as e:
        if conn is not None:
            try:
                conn.rollback()
            except Exception:
                pass
        return 503, {"err": str(e)[:120], "node": host}
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


def do_sql_cas(key):
    global CAS_ACKED_TOTAL
    pid, host = active_primary_host()
    if not host:
        return 503, {"err": "no active primary"}
    seq = next_seq()
    conn = None
    try:
        conn = pg_connect(host, timeout_s=1, stmt_ms=2000)
        with conn.cursor() as cur:
            cur.execute("SELECT ver FROM reg WHERE k = %s", (key,))
            row = cur.fetchone()
            exp_ver = int(row[0]) if row else 0
            new_ver = exp_ver + 1
            tag = f"{new_ver}:{seq}"
            inv = time.monotonic_ns()
            rec = {
                "id": seq,
                "inv": inv,
                "comp": None,
                "exp": exp_ver,
                "val": tag,
                "outcome": "unknown",
                "ver": None,
            }
            with LOCK:
                CAS_WRITES.setdefault(key, []).append(rec)

            if exp_ver == 0:
                cur.execute(
                    "INSERT INTO reg (k, ver, val) VALUES (%s, 1, %s) "
                    "ON CONFLICT (k) DO NOTHING RETURNING ver",
                    (key, tag),
                )
            else:
                cur.execute(
                    "UPDATE reg SET ver = %s, val = %s WHERE k = %s AND ver = %s RETURNING ver",
                    (new_ver, tag, key, exp_ver),
                )
            res = cur.fetchone()
        conn.commit()
        if any("synchronous replication" in n for n in conn.notices):
            # Committed locally only; keep rec["outcome"] = "unknown" for linearizability.
            return 503, {"err": "sync_rep_wait_canceled", "node": host}
        comp = time.monotonic_ns()
        if res is not None:
            got_ver = int(res[0])
            with LOCK:
                rec["comp"] = comp
                rec["outcome"] = "ok"
                rec["ver"] = got_ver
                CAS_ACKED_TOTAL += 1
            return 200, {"key": key, "ver": got_ver, "val": tag, "node": host}
        with LOCK:
            rec["comp"] = comp
            rec["outcome"] = "conflict"
        return 409, {"key": key, "exp": exp_ver, "conflict": True}
    except Exception as e:
        if conn is not None:
            try:
                conn.rollback()
            except Exception:
                pass
        return 503, {"err": str(e)[:120], "node": host}
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


def do_sql_read(key, node_idx):
    global SQL_READS_TOTAL
    # Directly query any reachable writable PostgreSQL node (exposes stale reads if any!).
    hosts = [NODE_HOST_BY_ID[i] for i in (1, 2, 3)]
    target = hosts[node_idx % len(hosts)]
    # Prefer the chosen node if it's a writable primary; otherwise fall back to any writable primary.
    order = [target] + [h for h in hosts if h != target]
    for host in order:
        conn = None
        try:
            inv = time.monotonic_ns()
            conn = pg_connect(host, timeout_s=1, stmt_ms=1500)
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute("SELECT pg_is_in_recovery()")
                if cur.fetchone()[0]:
                    continue
                cur.execute("SELECT ver, val FROM reg WHERE k = %s", (key,))
                row = cur.fetchone()
            comp = time.monotonic_ns()
            ver = int(row[0]) if row else 0
            val = str(row[1]) if row else None
            with LOCK:
                CAS_READS.setdefault(key, []).append(
                    {"inv": inv, "comp": comp, "ver": ver, "val": val}
                )
                SQL_READS_TOTAL += 1
            return 200, {"key": key, "ver": ver, "val": val, "node": host}
        except Exception:
            continue
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass
    return 503, {"err": "no writable primary reachable"}


def do_failover():
    states = poll_alakir_states()
    leader = find_raft_leader(states)
    if not leader or not leader[2].get("leader_ready"):
        return 503, {"err": "no ready raft leader"}
    status, resp = http_json(leader[0], "POST", f"/v1/databases/{DB_NAME}/failover", timeout=2.0)
    return status or 503, {"status": status, "resp": resp}


def check_key_linearizability(key, writes, reads):
    writes_by_val = {w["val"]: w for w in writes}
    ver_to_val = {}
    ver_to_write = {}
    divergent = 0
    phantom = 0
    max_v = 0

    for w in writes:
        if w["outcome"] == "ok":
            v = w["ver"]
            if v is None or v < 1 or v != w["exp"] + 1:
                return 1, divergent, phantom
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
        if v not in ver_to_write:
            ver_to_write[v] = writes_by_val[val]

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
        latest[v] = min(latest[v], r["comp"])
        if v + 1 <= max_v:
            earliest[v + 1] = max(earliest[v + 1], r["inv"])

    for v in range(1, max_v + 1):
        if earliest[v] < earliest[v - 1]:
            earliest[v] = earliest[v - 1]
    for v in range(max_v - 1, -1, -1):
        if latest[v] > latest[v + 1]:
            latest[v] = latest[v + 1]

    for v in range(max_v + 1):
        if earliest[v] > latest[v]:
            return 1, divergent, phantom
    return 0, divergent, phantom


def do_observe():
    global LAST_OBS_TS, LAST_OBS_RESULT
    # Serialize `/observe` and deduplicate simultaneous `obs` + `phase` reads on the same tick
    # so overlapping probes can never race on MAX_FENCE_TOKEN or double-load PostgreSQL!
    with OBS_LOCK:
        now_t = time.monotonic()
        if LAST_OBS_RESULT is not None and (now_t - LAST_OBS_TS) < 0.04:
            return LAST_OBS_RESULT
        res = _do_observe_uncached()
        LAST_OBS_RESULT = res
        LAST_OBS_TS = time.monotonic()
        return res


def _do_observe_uncached():
    global MAX_FENCE_TOKEN, FENCE_REGRESSION, REJOINED_STANDBY, MAX_LEADER_TERM
    with LOCK:
        acked_snap = set(ACKED_SEQS)
        writes_snap = {k: [dict(w) for w in v] for k, v in CAS_WRITES.items()}
        reads_snap = {k: list(v) for k, v in CAS_READS.items()}
        cas_acked = CAS_ACKED_TOTAL
        reads_total = SQL_READS_TOTAL
        init_primary = INITIAL_PRIMARY

    lin_viol = 0
    divergent_total = 0
    phantom_total = 0
    for k in sorted(set(writes_snap.keys()) | set(reads_snap.keys())):
        lv, dv, pv = check_key_linearizability(
            k, writes_snap.get(k, []), reads_snap.get(k, [])
        )
        lin_viol += lv
        divergent_total += dv
        phantom_total += pv

    # Probe Alakir control plane and all 3 real Postgres instances directly on OBS_POOL
    # with bounded per-future timeouts so a stalled socket can NEVER starve OBS_LOCK!
    def _fetch_alakir(node):
        status, data = http_json(node, "GET", "/v1/state", timeout=0.35)
        return node, data if status == 200 and isinstance(data, dict) else None

    alakir_futs = [OBS_POOL.submit(_fetch_alakir, n) for n in NODES]
    pg_futs = {nid: OBS_POOL.submit(probe_pg_node, NODE_HOST_BY_ID[nid], 500) for nid in (1, 2, 3)}
    states = {}
    for f in alakir_futs:
        try:
            node, data = f.result(timeout=0.8)
            if data is not None:
                states[node] = data
        except Exception:
            pass
    if states:
        update_host_map(states)
    pg_probes = {}
    for nid, f in pg_futs.items():
        try:
            pg_probes[nid] = f.result(timeout=1.2)
        except Exception:
            pg_probes[nid] = {"reachable": False, "in_recovery": None, "seqs": None}

    reachable = len(states)
    leader = find_raft_leader(states)
    has_leader = leader is not None and bool(leader[2].get("leader_ready"))

    vip_multi_backend = 0
    for st in states.values():
        ep = st.get("service_endpoints", {}).get(f"pg-{DB_NAME}", {})
        if len(ep.get("backends", [])) > 1:
            vip_multi_backend += 1

    # Only read monotonic fence token from the highest-term ready Raft leader (never stale/deposed leaders!).
    cur_fence_token = 0
    leader_term = leader[1] if leader else 0
    if has_leader and leader_term >= MAX_LEADER_TERM:
        MAX_LEADER_TERM = leader_term
        lstate = leader[2].get("state", {})
        lease = lstate.get("leases", {}).get(LEASE_NAME)
        if lease:
            cur_fence_token = int(lease.get("fence_token", 0))
        else:
            db_meta = lstate.get("databases", {}).get(DB_NAME, {})
            cur_fence_token = int(db_meta.get("last_fence_token", 0))

    with LOCK:
        if cur_fence_token > 0:
            if cur_fence_token < MAX_FENCE_TOKEN:
                FENCE_REGRESSION += 1
            else:
                MAX_FENCE_TOKEN = cur_fence_token
        max_tok = MAX_FENCE_TOKEN
        fence_reg = FENCE_REGRESSION

    writable_nodes = [nid for nid, p in pg_probes.items() if p["reachable"] and p["in_recovery"] is False]
    standby_nodes = [nid for nid, p in pg_probes.items() if p["reachable"] and p["in_recovery"] is True]
    # Double-check if >1 node reported writable during a single parallel sweep: a sequential
    # handoff (old primary stops BEFORE new primary promotes) can skew across two async probes,
    # whereas a real split-brain remains writable on BOTH nodes in an immediate confirmation sweep.
    if len(writable_nodes) > 1:
        recheck_futs = {
            nid: OBS_POOL.submit(probe_pg_node, NODE_HOST_BY_ID[nid], 400)
            for nid in writable_nodes
        }
        for nid, f in recheck_futs.items():
            try:
                pg_probes[nid] = f.result(timeout=1.0)
            except Exception:
                pg_probes[nid] = {"reachable": False, "in_recovery": None, "seqs": None}
        writable_nodes = [nid for nid, p in pg_probes.items() if p["reachable"] and p["in_recovery"] is False]
        standby_nodes = [nid for nid, p in pg_probes.items() if p["reachable"] and p["in_recovery"] is True]
    writable_primaries = len(writable_nodes)
    standbys_up = len(standby_nodes)
    split_brain_primaries = 1 if writable_primaries > 1 else 0

    # RPO = 0 check: every acknowledged SQL commit MUST exist on the active writable primary!
    rpo_lost = 0
    if writable_primaries == 1:
        pinfo = pg_probes[writable_nodes[0]]
        if pinfo["seqs"] is not None:
            missing = acked_snap - pinfo["seqs"]
            rpo_lost = len(missing)

    # Check if initial primary has rewound and rejoined as a hot standby after failover!
    if max_tok >= 2 and init_primary is not None:
        ip = pg_probes.get(init_primary)
        if ip and ip["reachable"] and ip["in_recovery"] is True and ip["seqs"] is not None:
            if acked_snap.issubset(ip["seqs"]):
                with LOCK:
                    REJOINED_STANDBY = True

    with LOCK:
        rejoined = REJOINED_STANDBY

    converged = (
        reachable == len(NODES)
        and has_leader
        and writable_primaries == 1
        and standbys_up == 2
        and all(
            pg_probes[nid]["seqs"] is not None and acked_snap.issubset(pg_probes[nid]["seqs"])
            for nid in (1, 2, 3)
        )
    )

    phase = (
        f"w{min(len(acked_snap) // 2, 4)}"
        f"-c{min(cas_acked, 3)}"
        f"-f{min(max_tok, 3)}"
        f"-p{writable_primaries}s{standbys_up}"
    )
    return {
        "reachable": reachable,
        "has_leader": has_leader,
        "writable_primaries": writable_primaries,
        "standbys_up": standbys_up,
        "split_brain_primaries": split_brain_primaries,
        "rpo_lost": rpo_lost,
        "vip_multi_backend": vip_multi_backend,
        "linearizability_violation": lin_viol,
        "divergent_version": divergent_total,
        "phantom_value": phantom_total,
        "fence_regression": fence_reg,
        "max_fence_token": max_tok,
        "acked_writes": len(acked_snap),
        "cas_acked": cas_acked,
        "sql_reads": reads_total,
        "rejoined_standby": rejoined,
        "converged": converged,
        "phase": phase,
    }


class DriverHandler(http.server.BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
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
            self._send(200, {"ok": True})
        elif parsed.path == "/ready":
            if ensure_ready():
                self._send(200, {"ready": True})
            else:
                self._send(503, {"ready": False})
        elif parsed.path == "/observe":
            self._send(200, do_observe())
        else:
            self._send(404, {"err": "not found"})

    def do_POST(self):
        parsed = urllib.parse.urlparse(self.path)
        q = urllib.parse.parse_qs(parsed.query)
        if parsed.path == "/action/sql_write":
            code, payload = do_sql_write()
            self._send(code, payload)
        elif parsed.path == "/action/sql_cas":
            key = q.get("key", ["k1"])[0]
            code, payload = do_sql_cas(key)
            self._send(code, payload)
        elif parsed.path == "/action/sql_read":
            key = q.get("key", ["k1"])[0]
            node_idx = int(q.get("node", ["0"])[0])
            code, payload = do_sql_read(key, node_idx)
            self._send(code, payload)
        elif parsed.path == "/action/failover":
            code, payload = do_failover()
            self._send(code, payload)
        else:
            self._send(404, {"err": "not found"})


class ThreadedHTTPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


if __name__ == "__main__":
    srv = ThreadedHTTPServer(("0.0.0.0", 9000), DriverHandler)
    srv.serve_forever()
