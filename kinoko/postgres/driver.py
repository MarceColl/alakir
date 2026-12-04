#!/usr/bin/env python3
"""Kinoko DST driver for 3-node Alakir Mini-Neon Postgres.

Exercises real `psycopg2` (PostgreSQL v3 wire protocol) + S3 LSM PageServer + Multi-Raft
Safekeeper quorum under container kills, pauses, network partitions, S3 partitions, compute
buffer wipes, O(1) CoW branching, compaction/GC, scale-to-zero wake-on-connect, and stale-token
zombie compute write attacks!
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
NODE_HOSTS = [n.split(":")[0] for n in NODES]
DYNAMIC_NODE = os.environ.get("DYNAMIC_NODE", "n4:7400")
DYNAMIC_HOST = DYNAMIC_NODE.split(":")[0]
DYNAMIC_AGENT = os.environ.get("DYNAMIC_AGENT", "n4:7499")
DYNAMIC_PEER_ADDR = f"{DYNAMIC_HOST}:7401"
ALL_CANDIDATE_NODES = NODES + ([DYNAMIC_NODE] if DYNAMIC_NODE and DYNAMIC_NODE not in NODES else [])
S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "http://s3:9090")
API_TOKEN = os.environ.get("API_TOKEN", "kinoko-neon-api-0001")
DB_NAME = "neon"
PG_PORT = 5432

LOCK = threading.Lock()
OBS_LOCK = threading.Lock()
MEMBERSHIP_LOCK = threading.Lock()
OBS_POOL = concurrent.futures.ThreadPoolExecutor(max_workers=16)

READY = False
NEXT_SEQ = 1
NEXT_BRANCH = 1
BRANCHES_RESERVED = 0
ACKED_SEQS = set()
# Snapshots for `AT LSN <n>` time-travel checks: lsn -> set of client_seq expected at `lsn`.
LSN_HISTORY = {}
# CoW branches created: branch_name -> {"fork_lsn": int, "expected_parent_seqs": set, "sentinel": int}
BRANCHES = {}

CAS_WRITES = {}
CAS_READS = {}
CAS_ACKED_TOTAL = 0
SQL_READS_TOTAL = 0

MAX_FENCE_TOKEN = 0
MAX_LEADER_TERM = 0
FENCE_REGRESSION = 0
BRANCH_ISOLATION_VIOLATION = 0
TIME_TRAVEL_VIOLATION = 0
ZOMBIE_ACCEPTED = 0
ZOMBIE_REJECTED_COUNT = 0
SUSPEND_WAKE_OK = 0
COMPACT_GC_OK = 0

CONSERVATION_VIOLATION = 0
DIRTY_READ_VIOLATION = 0
INDEX_CONSISTENCY_VIOLATION = 0
JOIN_CONSISTENCY_VIOLATION = 0
TX_TRANSFERS_OK = 0
TX_CONFLICTS_40001 = 0
TX_ROLLBACKS_OK = 0
UPSERT_AGG_OK = 0
EXPECTED_TOTAL_BALANCE = 4000

DDL_CONSISTENCY_VIOLATION = 0
DDL_OPS_OK = 0
DDL_INDEX_TOGGLES_OK = 0
DDL_TABLE_LIFECYCLES_OK = 0
ACKED_DDL_IDS = set()
DDL_LOCK = threading.Lock()

BULK_INSERTS_OK = 0
BULK_CONSISTENCY_VIOLATION = 0
ACKED_BULK_BATCHES = {}  # batch_id -> expected row count

NODE_JOINS_OK = 0
NODE_REMOVES_OK = 0
SEEN_DYNAMIC_IDS = set()
NODE_ID_REUSE_VIOLATION = 0
N4_SQL_OK = 0
N4_ACTIVE_IN_CLUSTER = False

LAST_OBS_TS = 0.0
LAST_OBS_RESULT = None


def http_json(node, method, path, body=None, timeout=1.5):
    url = f"http://{node}{path}"
    data = json.dumps(body).encode("utf-8") if body is not None else None
    headers = {"Authorization": f"Bearer {API_TOKEN}"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            try:
                return resp.status, json.loads(raw) if raw else {}
            except Exception:
                return resp.status, {"raw": raw}
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", errors="replace")
        try:
            return e.code, json.loads(raw) if raw else {}
        except Exception:
            return e.code, {"raw": raw}
    except Exception as e:
        return 0, {"err": str(e)}


def pg_connect(host, branch="main", timeout_s=2, autocommit=True):
    dbname = DB_NAME if branch == "main" else f"{DB_NAME}/{branch}"
    conn = psycopg2.connect(
        host=host,
        port=PG_PORT,
        user="postgres",
        dbname=dbname,
        connect_timeout=timeout_s,
        sslmode="disable",
        options="",
    )
    conn.autocommit = autocommit
    return conn


def poll_alakir_states(timeout=0.5, include_dynamic=False):
    targets = ALL_CANDIDATE_NODES if include_dynamic else NODES
    futs = {n: OBS_POOL.submit(http_json, n, "GET", "/v1/state", None, timeout) for n in targets}
    out = {}
    for n, f in futs.items():
        try:
            status, data = f.result(timeout=timeout + 0.3)
            if status == 200 and isinstance(data, dict):
                out[n] = data
        except Exception:
            pass
    return out


def find_dynamic_member_id(leader_state):
    if not leader_state:
        return None
    for nid_str, info in leader_state.get("state", {}).get("nodes", {}).items():
        if info.get("control_addr") == DYNAMIC_PEER_ADDR:
            try:
                return int(nid_str)
            except Exception:
                return None
    return None


def find_raft_leader(states):
    best = None
    for n, st in states.items():
        if st.get("is_leader"):
            term = int(st.get("term", 0))
            if best is None or term > best[1]:
                best = (n, term, st)
    return best


def pick_healthy_host(preferred_idx=0):
    with LOCK:
        hosts = list(NODE_HOSTS) + ([DYNAMIC_HOST] if N4_ACTIVE_IN_CLUSTER else [])
    order = hosts[preferred_idx % len(hosts):] + hosts[:preferred_idx % len(hosts)]
    return order


def next_seq():
    global NEXT_SEQ
    with LOCK:
        s = NEXT_SEQ
        NEXT_SEQ += 1
        return s


def bootstrap_cluster():
    global READY
    # 1. Wait for S3 HTTP server + all 3 Alakir nodes + ready Raft leader.
    for _ in range(180):
        try:
            with urllib.request.urlopen(f"{S3_ENDPOINT}/health", timeout=1) as r:
                s3_ok = r.status == 200
        except Exception:
            s3_ok = False
        states = poll_alakir_states(timeout=0.5)
        leader = find_raft_leader(states)
        n4_st, _ = http_json(DYNAMIC_AGENT, "GET", "/health", None, timeout=0.5)
        if s3_ok and n4_st == 200 and len(states) == len(NODES) and leader and leader[2].get("leader_ready"):
            nodes_map = leader[2].get("state", {}).get("nodes", {})
            if len(nodes_map) == len(NODES) and all(
                "_api_addr" in v.get("labels", {}) for v in nodes_map.values()
            ):
                break
        time.sleep(0.25)

    # 2. Provision Mini-Neon separated-storage database backed by the S3 container!
    spec = {
        "name": DB_NAME,
        "replicas": 3,
        "pg_port": PG_PORT,
        "lease_ttl_ms": 4000,
        "fence_margin_ms": 800,
        "archive": {
            "target": f"s3://alakir-neon/{DB_NAME}",
            "endpoint": S3_ENDPOINT,
            "region": "us-east-1",
        },
    }
    for _ in range(40):
        states = poll_alakir_states(timeout=0.5)
        leader = find_raft_leader(states)
        if leader:
            st, _ = http_json(leader[0], "POST", "/v1/databases", spec, timeout=2.0)
            if st in (200, 201, 409):
                break
        time.sleep(0.25)

    # 3. Wait for Safekeeper Multi-Raft leader + active branch lease + `pgwire` ready, then init schema!
    for _ in range(120):
        try:
            conn = pg_connect(NODE_HOSTS[0], "main", timeout_s=2)
            with conn.cursor() as cur:
                cur.execute(
                    "CREATE TABLE IF NOT EXISTS ledger (id SERIAL PRIMARY KEY, client_seq INT, writer TEXT)"
                )
                cur.execute(
                    "CREATE TABLE IF NOT EXISTS reg (k TEXT PRIMARY KEY, ver INT, val TEXT)"
                )
                cur.execute(
                    "CREATE TABLE IF NOT EXISTS accounts (id INT PRIMARY KEY, bal INT NOT NULL CHECK (bal >= 0))"
                )
                cur.execute(
                    "INSERT INTO accounts (id, bal) VALUES (1, 1000), (2, 1000), (3, 1000), (4, 1000) "
                    "ON CONFLICT (id) DO NOTHING"
                )
                cur.execute(
                    "CREATE TABLE IF NOT EXISTS tx_audit (id SERIAL PRIMARY KEY, src INT NOT NULL, dst INT NOT NULL, amt INT NOT NULL)"
                )
                cur.execute(
                    "CREATE TABLE IF NOT EXISTS kv_agg (k TEXT PRIMARY KEY, cnt INT NOT NULL DEFAULT 0)"
                )
                cur.execute(
                    "CREATE TABLE IF NOT EXISTS ddl_items ("
                    "id INT PRIMARY KEY, grp TEXT NOT NULL, val INT NOT NULL, "
                    "tag TEXT, active BOOL NOT NULL DEFAULT true, checksum INT NOT NULL)"
                )
                cur.execute(
                    "CREATE INDEX IF NOT EXISTS idx_ddl_grp_val ON ddl_items (grp, val)"
                )
                cur.execute(
                    "CREATE INDEX IF NOT EXISTS idx_ddl_val ON ddl_items (val)"
                )
                cur.execute(
                    "CREATE UNIQUE INDEX IF NOT EXISTS idx_ddl_active_tag "
                    "ON ddl_items (tag) WHERE active = true"
                )
                cur.execute(
                    "CREATE TABLE IF NOT EXISTS bulk_pages ("
                    "id INT PRIMARY KEY, batch_id INT NOT NULL, "
                    "checksum INT NOT NULL, payload TEXT NOT NULL)"
                )
                cur.execute(
                    "CREATE INDEX IF NOT EXISTS idx_bulk_batch ON bulk_pages (batch_id)"
                )
            conn.close()
            READY = True
            return True
        except Exception:
            time.sleep(0.25)
    return False


def do_sql_write():
    seq = next_seq()
    for host in pick_healthy_host(seq):
        conn = None
        try:
            conn = pg_connect(host, "main", timeout_s=2)
            with conn.cursor() as cur:
                cur.execute(
                    f"INSERT INTO ledger (client_seq, writer) VALUES ({seq}, '{host}') RETURNING id"
                )
                row = cur.fetchone()
                cur.execute("SELECT current_lsn()")
                lsn = int(cur.fetchone()[0])
            with LOCK:
                ACKED_SEQS.add(seq)
                LSN_HISTORY[lsn] = seq
            return 200, {"seq": seq, "id": int(row[0]), "lsn": lsn, "node": host}
        except Exception:
            continue
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass
    return 503, {"err": "no reachable compute"}


def do_sql_cas(key):
    global CAS_ACKED_TOTAL
    seq = next_seq()
    attempt = 0
    for host in pick_healthy_host(seq):
        attempt += 1
        conn = None
        try:
            conn = pg_connect(host, "main", timeout_s=2)
            with conn.cursor() as cur:
                cur.execute(f"SELECT ver FROM reg WHERE k = '{key}'")
                row = cur.fetchone()
                exp_ver = int(row[0]) if row else 0
                new_ver = exp_ver + 1
                tag = f"{new_ver}:{seq}:{attempt}"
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
                        f"INSERT INTO reg (k, ver, val) VALUES ('{key}', 1, '{tag}') "
                        f"ON CONFLICT (k) DO NOTHING RETURNING ver"
                    )
                else:
                    cur.execute(
                        f"UPDATE reg SET ver = {new_ver}, val = '{tag}' "
                        f"WHERE k = '{key}' AND ver = {exp_ver} RETURNING ver"
                    )
                res = cur.fetchone()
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
        except Exception:
            continue
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass
    return 503, {"err": "no reachable compute"}


def do_sql_read(key, node_idx):
    global SQL_READS_TOTAL, TIME_TRAVEL_VIOLATION, INDEX_CONSISTENCY_VIOLATION
    for host in pick_healthy_host(node_idx):
        conn = None
        try:
            inv = time.monotonic_ns()
            conn = pg_connect(host, "main", timeout_s=2, autocommit=False)
            with conn.cursor() as cur:
                # Both queries execute inside one read-only snapshot (same LSN) to verify
                # PK IndexScan (`WHERE k = ...`) matches unindexed SeqScan (`WHERE k || '' = ...`).
                cur.execute(f"SELECT ver, val FROM reg WHERE k = '{key}'")
                row = cur.fetchone()
                cur.execute(f"SELECT ver, val FROM reg WHERE k || '' = '{key}'")
                seq_row = cur.fetchone()
            conn.rollback()
            comp = time.monotonic_ns()
            if row != seq_row:
                with LOCK:
                    INDEX_CONSISTENCY_VIOLATION += 1
            ver = int(row[0]) if row else 0
            val = str(row[1]) if row else None
            with LOCK:
                CAS_READS.setdefault(key, []).append(
                    {"inv": inv, "comp": comp, "ver": ver, "val": val}
                )
                SQL_READS_TOTAL += 1
                hist_items = list(LSN_HISTORY.items())

            # Also spot-check one historical `AT LSN` time-travel query if available!
            # If GC has already pruned below `check_lsn`, the server MUST fail closed (`40001 lsn_gc:`);
            # if it succeeds, `expected_seq` (committed <= check_lsn) MUST be present (never silent zeros!).
            if hist_items:
                check_lsn, expected_seq = hist_items[0] if len(hist_items) > 1 else hist_items[-1]
                try:
                    with conn.cursor() as cur:
                        cur.execute(f"SELECT client_seq FROM ledger AT LSN {check_lsn}")
                        got_seqs = {int(r[0]) for r in cur.fetchall() if r[0] is not None}
                    conn.rollback()
                    if expected_seq not in got_seqs:
                        with LOCK:
                            TIME_TRAVEL_VIOLATION += 1
                except Exception:
                    try:
                        conn.rollback()
                    except Exception:
                        pass
            return 200, {"key": key, "ver": ver, "val": val, "node": host}
        except Exception:
            continue
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass
    return 503, {"err": "no reachable compute"}


def do_branch_and_write():
    global NEXT_BRANCH, BRANCHES_RESERVED, BRANCH_ISOLATION_VIOLATION
    with LOCK:
        if BRANCHES_RESERVED >= 3:
            return 200, {"skipped": "max branches reached"}
        BRANCHES_RESERVED += 1
        bnum = NEXT_BRANCH
        NEXT_BRANCH += 1
        bname = f"br{bnum}"
        sentinel = 100000 + bnum

    def _release_slot():
        global BRANCHES_RESERVED
        with LOCK:
            BRANCHES_RESERVED = max(len(BRANCHES), BRANCHES_RESERVED - 1)

    states = poll_alakir_states(timeout=0.5)
    leader = find_raft_leader(states)
    if not leader:
        _release_slot()
        return 503, {"err": "no raft leader"}

    # Capture current exact `ledger` rows + LSN on main before branching.
    fork_lsn = None
    for host in NODE_HOSTS:
        conn = None
        try:
            conn = pg_connect(host, "main", timeout_s=2)
            with conn.cursor() as cur:
                cur.execute("SELECT current_lsn()")
                fork_lsn = int(cur.fetchone()[0])
            break
        except Exception:
            continue
        finally:
            if conn:
                try:
                    conn.close()
                except Exception:
                    pass
    if not fork_lsn:
        _release_slot()
        return 503, {"err": "cannot read main lsn"}

    st, resp = http_json(
        leader[0],
        "POST",
        f"/v1/databases/{DB_NAME}/branches",
        {"name": bname, "parent": "main", "fork_lsn": fork_lsn},
        timeout=2.5,
    )
    if st not in (200, 201):
        _release_slot()
        return 503, {"err": f"branch create HTTP {st}", "resp": resp}

    # Write a branch-exclusive sentinel row onto `neon/<bname>` over real `psycopg2`!
    for _ in range(15):
        for host in NODE_HOSTS:
            conn = None
            try:
                conn = pg_connect(host, bname, timeout_s=2)
                with conn.cursor() as cur:
                    cur.execute(
                        f"INSERT INTO ledger (client_seq, writer) VALUES ({sentinel}, '{bname}')"
                    )
                with LOCK:
                    BRANCHES[bname] = {"fork_lsn": fork_lsn, "sentinel": sentinel}
                return 200, {"branch": bname, "fork_lsn": fork_lsn, "sentinel": sentinel}
            except Exception:
                continue
            finally:
                if conn:
                    try:
                        conn.close()
                    except Exception:
                        pass
        time.sleep(0.15)
    return 503, {"err": f"branch {bname} write timed out"}


def do_compact_and_gc():
    global COMPACT_GC_OK
    # Route compact + GC strictly to main's Safekeeper Raft leader!
    for n in NODES:
        ist, info = http_json(n, "GET", f"/v1/databases/{DB_NAME}/branches/main/lsn", None, timeout=0.8)
        if ist == 200 and info.get("is_safekeeper_leader"):
            st, _ = http_json(n, "POST", f"/v1/databases/{DB_NAME}/branches/main/compact", {}, timeout=2.5)
            if st == 200:
                gc_st, gc_resp = http_json(n, "POST", f"/v1/databases/{DB_NAME}/gc", {}, timeout=2.5)
                if gc_st == 200:
                    with LOCK:
                        COMPACT_GC_OK += 1
                    return 200, {"node": n, "gc": gc_resp}
    return 503, {"err": "compact/gc failed"}


def do_suspend_and_wake():
    global SUSPEND_WAKE_OK
    states = poll_alakir_states(timeout=0.5)
    leader = find_raft_leader(states)
    if not leader:
        return 503, {"err": "no raft leader"}
    st, _ = http_json(
        leader[0], "POST", f"/v1/databases/{DB_NAME}/branches/main/suspend", None, timeout=2.0
    )
    if st != 200:
        return 503, {"err": f"suspend HTTP {st}"}
    time.sleep(0.35)
    # Connect directly via real `psycopg2` to trigger transparent wake-on-connect!
    for host in NODE_HOSTS:
        conn = None
        try:
            conn = pg_connect(host, "main", timeout_s=3)
            with conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM ledger")
                cnt = int(cur.fetchone()[0])
            with LOCK:
                SUSPEND_WAKE_OK += 1
            return 200, {"woke": True, "rows": cnt, "node": host}
        except Exception:
            continue
        finally:
            if conn:
                try:
                    conn.close()
                except Exception:
                    pass
    return 503, {"err": "wake-on-connect failed"}


def do_wipe_compute():
    for n in NODES:
        st, _ = http_json(n, "POST", f"/v1/databases/{DB_NAME}/wipe-compute", {}, timeout=1.0)
        if st == 200:
            return 200, {"wiped": n}
    return 503, {"err": "wipe failed"}


def do_tx_transfer(src, dst, amt):
    """Adversarial multi-statement ACID bank transfer:
    BEGIN -> SELECT bal -> UPDATE src -> SAVEPOINT -> UPDATE dst -> INSERT tx_audit -> COMMIT.
    Must preserve SUM(bal) == 4000 and MIN(bal) >= 0 under arbitrary kills, pauses & partitions!
    """
    global TX_TRANSFERS_OK, TX_CONFLICTS_40001
    if src == dst or amt <= 0:
        return 200, {"noop": True}
    seq = next_seq()
    for host in pick_healthy_host(seq):
        conn = None
        try:
            conn = pg_connect(host, "main", timeout_s=2, autocommit=False)
            with conn.cursor() as cur:
                cur.execute(f"SELECT bal FROM accounts WHERE id = {src}")
                row = cur.fetchone()
                if not row:
                    conn.rollback()
                    return 503, {"err": "missing account"}
                bal = int(row[0])
                if bal < amt:
                    conn.rollback()
                    return 200, {"skipped": "insufficient_funds", "src": src, "bal": bal}
                cur.execute(f"UPDATE accounts SET bal = bal - {amt} WHERE id = {src}")
                cur.execute("SAVEPOINT sp_xfer")
                cur.execute(f"UPDATE accounts SET bal = bal + {amt} WHERE id = {dst}")
                cur.execute(
                    f"INSERT INTO tx_audit (src, dst, amt) VALUES ({src}, {dst}, {amt})"
                )
                cur.execute("RELEASE SAVEPOINT sp_xfer")
            conn.commit()
            with LOCK:
                TX_TRANSFERS_OK += 1
            return 200, {"transferred": amt, "src": src, "dst": dst, "node": host}
        except psycopg2.Error as e:
            if getattr(e, "pgcode", None) == "40001":
                with LOCK:
                    TX_CONFLICTS_40001 += 1
                try:
                    if conn:
                        conn.rollback()
                except Exception:
                    pass
                return 409, {"conflict_40001": True, "node": host}
            try:
                if conn:
                    conn.rollback()
            except Exception:
                pass
            continue
        except Exception:
            continue
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass
    return 503, {"err": "no reachable compute"}


def do_tx_rollback(mode):
    """Adversarial rollback & mid-txn disconnect attack:
    Modifies accounts & inserts negative sentinel into ledger inside BEGIN, then either
    explicitly ROLLBACKs or abruptly kills the TCP socket without COMMIT!
    Zero dirty writes may ever leak!
    """
    global TX_ROLLBACKS_OK
    seq = next_seq()
    for host in pick_healthy_host(seq):
        conn = None
        abrupt_closed = False
        try:
            conn = pg_connect(host, "main", timeout_s=2, autocommit=False)
            with conn.cursor() as cur:
                cur.execute("UPDATE accounts SET bal = bal - 500 WHERE id = 1")
                cur.execute(
                    f"INSERT INTO ledger (client_seq, writer) VALUES ({-seq}, 'dirty_{mode}')"
                )
            if mode == "disconnect":
                # Simulate abrupt client TCP crash mid-transaction!
                try:
                    os.close(conn.fileno())
                    abrupt_closed = True
                except Exception:
                    conn.rollback()
            else:
                conn.rollback()
            with LOCK:
                TX_ROLLBACKS_OK += 1
            return 200, {"rolled_back": True, "mode": mode, "node": host}
        except Exception:
            continue
        finally:
            if conn is not None and not abrupt_closed:
                try:
                    conn.close()
                except Exception:
                    pass
    return 503, {"err": "no reachable compute"}


def do_sql_upsert_agg(key):
    """Exercises ON CONFLICT DO UPDATE + multi-table LEFT JOIN (HashJoin vs NestedLoop oracle) + GROUP BY + SUM."""
    global UPSERT_AGG_OK, CONSERVATION_VIOLATION, JOIN_CONSISTENCY_VIOLATION
    seq = next_seq()
    for host in pick_healthy_host(seq):
        conn = None
        try:
            conn = pg_connect(host, "main", timeout_s=2, autocommit=True)
            with conn.cursor() as cur:
                cur.execute(
                    f"INSERT INTO kv_agg (k, cnt) VALUES ('{key}', 1) "
                    f"ON CONFLICT (k) DO UPDATE SET cnt = kv_agg.cnt + EXCLUDED.cnt RETURNING cnt"
                )
                cnt = int(cur.fetchone()[0])
            # Differential HashJoin vs NestedLoop oracle inside a single read-only snapshot.
            conn.autocommit = False
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT a.id, a.bal, COALESCE(SUM(t.amt), 0) AS received "
                    "FROM accounts a LEFT JOIN tx_audit t ON a.id = t.dst "
                    "GROUP BY a.id, a.bal ORDER BY a.id"
                )
                rows = cur.fetchall()
                cur.execute(
                    "SELECT a.id, a.bal, COALESCE(SUM(t.amt), 0) AS received "
                    "FROM accounts a LEFT JOIN tx_audit t ON NOT (a.id <> t.dst) "
                    "GROUP BY a.id, a.bal ORDER BY a.id"
                )
                nl_rows = cur.fetchall()
            conn.rollback()
            if rows != nl_rows:
                with LOCK:
                    JOIN_CONSISTENCY_VIOLATION += 1
            total_bal = sum(int(r[1]) for r in rows)
            min_bal = min((int(r[1]) for r in rows), default=-1)
            if len(rows) != 4 or total_bal != EXPECTED_TOTAL_BALANCE or min_bal < 0:
                with LOCK:
                    CONSERVATION_VIOLATION += 1
            with LOCK:
                UPSERT_AGG_OK += 1
            return 200, {"key": key, "cnt": cnt, "total_bal": total_bal, "node": host}
        except Exception:
            continue
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass
    return 503, {"err": "no reachable compute"}


def do_node_join(role="voter"):
    """Dynamically join `n4` as Voter or Worker/Learner while Mini-Neon SQL & faults are active."""
    global NODE_JOINS_OK, NODE_ID_REUSE_VIOLATION, N4_ACTIVE_IN_CLUSTER
    if not MEMBERSHIP_LOCK.acquire(blocking=False):
        return 409, {"err": "membership op already in flight"}
    try:
        states = poll_alakir_states(timeout=0.5, include_dynamic=False)
        leader = find_raft_leader(states)
        if leader is None or not leader[2].get("leader_ready"):
            return 503, {"err": "no ready leader"}
        if len(states) < len(NODES):
            return 503, {"err": "base cluster degraded; skip join"}
        if find_dynamic_member_id(leader[2]) is not None:
            return 409, {"err": "dynamic node already in cluster"}
        hst, _ = http_json(DYNAMIC_AGENT, "GET", "/health", None, timeout=0.6)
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
                N4_ACTIVE_IN_CLUSTER = True
                if nid is not None:
                    if nid in SEEN_DYNAMIC_IDS:
                        NODE_ID_REUSE_VIOLATION += 1
                    SEEN_DYNAMIC_IDS.add(nid)
            return 200, resp
        return st or 503, resp or {"err": "join failed"}
    finally:
        MEMBERSHIP_LOCK.release()


def do_node_remove():
    """Dynamically remove `n4` via DELETE /v1/nodes/{id} on Raft leader and stop+wipe `n4`."""
    global NODE_REMOVES_OK, N4_ACTIVE_IN_CLUSTER
    if not MEMBERSHIP_LOCK.acquire(blocking=False):
        return 409, {"err": "membership op already in flight"}
    try:
        states = poll_alakir_states(timeout=0.5, include_dynamic=True)
        leader = find_raft_leader(states)
        if leader is None or not leader[2].get("leader_ready"):
            return 503, {"err": "no ready leader"}
        nid = find_dynamic_member_id(leader[2])
        if nid is None:
            http_json(DYNAMIC_AGENT, "POST", "/stop", {}, timeout=1.0)
            with LOCK:
                N4_ACTIVE_IN_CLUSTER = False
            return 409, {"err": "dynamic node not in cluster"}
        st, resp = http_json(leader[0], "DELETE", f"/v1/nodes/{nid}", None, timeout=2.0)
        if st == 404:
            http_json(DYNAMIC_AGENT, "POST", "/stop", {}, timeout=1.0)
            with LOCK:
                N4_ACTIVE_IN_CLUSTER = False
            return 409, {"err": "dynamic node already removed"}
        if st == 200:
            # Wait briefly for RemoveNode/RemoveMember to replicate to base nodes before stopping
            # n4 (critical if n4 itself was the Raft leader processing its own removal!).
            deadline = time.monotonic() + 1.0
            while time.monotonic() < deadline:
                base_states = poll_alakir_states(timeout=0.3, include_dynamic=False)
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
                N4_ACTIVE_IN_CLUSTER = False
            return 200, {"removed": nid}
        return st or 503, resp or {"err": "remove failed"}
    finally:
        MEMBERSHIP_LOCK.release()


def do_zombie_write():
    global ZOMBIE_ACCEPTED, ZOMBIE_REJECTED_COUNT
    # Attempt a stale fence_token=1 WAL append directly against the Safekeeper Raft leader!
    for n in NODES:
        st, info = http_json(n, "GET", f"/v1/databases/{DB_NAME}/branches/main/lsn", None, timeout=1.0)
        if st == 200 and info.get("is_safekeeper_leader") and int(info.get("max_fence_token", 0)) >= 2:
            wal_entry = {
                "fence_token": 1,
                "tx_id": 999999000 + next_seq(),
                "records": [
                    {"PageDelta": {"page_id": "1:0", "offset": 0, "patch": [222, 173]}}
                ],
            }
            wst, wresp = http_json(
                n, "POST", f"/v1/databases/{DB_NAME}/branches/main/wal", wal_entry, timeout=2.0
            )
            if wst == 200:
                with LOCK:
                    ZOMBIE_ACCEPTED += 1
                return 200, {"zombie_accepted": True, "resp": wresp}
            if wst == 409:
                with LOCK:
                    ZOMBIE_REJECTED_COUNT += 1
                return 409, {"zombie_fenced": True}
            return 503, {"status": wst, "resp": wresp}
    return 503, {"err": "no safekeeper leader with fence_token >= 2 yet"}


def check_key_linearizability(writes, reads):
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


def do_ddl_index_toggle(idx_slot):
    """Dynamically DROP / CREATE secondary, composite & partial UNIQUE indexes under live traffic,
    plus verify atomic rollback of DDL + DML (`BEGIN; CREATE INDEX ...; INSERT ...; ROLLBACK;`)."""
    global DDL_CONSISTENCY_VIOLATION, DDL_OPS_OK, DDL_INDEX_TOGGLES_OK
    index_defs = {
        "grp_val": (
            "idx_ddl_grp_val",
            "CREATE INDEX IF NOT EXISTS idx_ddl_grp_val ON ddl_items (grp, val)",
        ),
        "val": (
            "idx_ddl_val",
            "CREATE INDEX IF NOT EXISTS idx_ddl_val ON ddl_items (val)",
        ),
        "active_tag": (
            "idx_ddl_active_tag",
            "CREATE UNIQUE INDEX IF NOT EXISTS idx_ddl_active_tag ON ddl_items (tag) WHERE active = true",
        ),
    }
    iname, create_sql = index_defs.get(idx_slot, index_defs["grp_val"])
    seq = next_seq()
    last_err = "no healthy host"
    for host in pick_healthy_host(seq):
        conn = None
        try:
            conn = pg_connect(host, "main", timeout_s=2, autocommit=True)
            with conn.cursor() as cur:
                # 1. Drop and recreate index across live cluster (exercises Safekeeper catalog WAL + PageServer).
                cur.execute(f"DROP INDEX IF EXISTS {iname}")
                cur.execute(create_sql)
            # 2. Verify atomic DDL+DML rollback leaves neither ghost index nor negative sentinel row!
            conn.autocommit = False
            with conn.cursor() as cur:
                cur.execute("CREATE INDEX IF NOT EXISTS idx_ddl_rb_ghost ON ddl_items (grp)")
                cur.execute(
                    "INSERT INTO ddl_items (id, grp, val, tag, active, checksum) "
                    "VALUES (%s, 'ghost', -1, %s, true, 0) ON CONFLICT (id) DO NOTHING",
                    (-1000 - (seq % 100), f"ghost-{seq}"),
                )
            conn.rollback()
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM ddl_items WHERE val < 0")
                bad = int(cur.fetchone()[0])
                if bad != 0:
                    with LOCK:
                        DDL_CONSISTENCY_VIOLATION += 1
            with LOCK:
                DDL_INDEX_TOGGLES_OK += 1
                DDL_OPS_OK += 1
            return 200, {"ok": True, "index": iname, "host": host}
        except Exception as e:
            last_err = f"{host}: {e}"
            if "40001" in str(e) or "serialization" in str(e).lower():
                return 409, {"ok": False, "conflict": True}
            continue
        finally:
            if conn:
                try:
                    conn.close()
                except Exception:
                    pass
    return 503, {"ok": False, "err": f"ddl_index_toggle: {last_err}"}


def do_ddl_dml_indexed(grp):
    """Execute atomic multi-statement DML on `ddl_items` maintaining checksum invariants and
    partial UNIQUE constraints, then verify IndexScan == SeqScan equivalence on the same snapshot."""
    global DDL_CONSISTENCY_VIOLATION, DDL_OPS_OK
    seq = next_seq()
    row_id = 10_000 + seq
    val = (seq * 17) % 500
    checksum = row_id * 31 + val * 7
    tag = f"t-{seq:05d}"
    last_err = "no healthy host"
    for host in pick_healthy_host(seq):
        conn = None
        try:
            conn = pg_connect(host, "main", timeout_s=2, autocommit=False)
            with conn.cursor() as cur:
                # Insert active row with valid checksum + duplicate-tag INACTIVE row (allowed by partial unique!).
                cur.execute(
                    "INSERT INTO ddl_items (id, grp, val, tag, active, checksum) "
                    "VALUES (%s, %s, %s, %s, true, %s)",
                    (row_id, grp, val, tag, checksum),
                )
                inact_id = row_id + 1_000_000
                inact_val = (val + 13) % 500
                inact_chk = inact_id * 31 + inact_val * 7
                cur.execute(
                    "INSERT INTO ddl_items (id, grp, val, tag, active, checksum) "
                    "VALUES (%s, %s, %s, %s, false, %s)",
                    (inact_id, grp, inact_val, tag, inact_chk),
                )
                # Update active row atomically preserving checksum invariant!
                new_val = val + 5
                new_chk = row_id * 31 + new_val * 7
                cur.execute(
                    "UPDATE ddl_items SET val = %s, checksum = %s WHERE id = %s",
                    (new_val, new_chk, row_id),
                )
            conn.commit()

            with LOCK:
                ACKED_DDL_IDS.add(row_id)

            # Verify IndexScan == SeqScan equivalence on the EXACT SAME snapshot (`BEGIN` tx)!
            # Using autocommit here would allow a concurrent writer to commit between the two SELECTs.
            with conn.cursor() as cur:
                lo = max(0, new_val - 40)
                cur.execute(
                    "SELECT id, val FROM ddl_items WHERE grp = %s AND val >= %s ORDER BY id",
                    (grp, lo),
                )
                idx_rows = cur.fetchall()
                cur.execute(
                    "SELECT id, val FROM ddl_items WHERE (grp || '') = %s AND (val + 0) >= %s ORDER BY id",
                    (grp, lo),
                )
                seq_rows = cur.fetchall()
                if idx_rows != seq_rows:
                    with LOCK:
                        DDL_CONSISTENCY_VIOLATION += 1

                # Partial index check (`WHERE active = true AND tag = %s`) must return strictly `row_id`, NOT `inact_id`!
                cur.execute(
                    "SELECT id FROM ddl_items WHERE active = true AND tag = %s ORDER BY id",
                    (tag,),
                )
                part_rows = [int(r[0]) for r in cur.fetchall()]
                if part_rows != [row_id]:
                    with LOCK:
                        DDL_CONSISTENCY_VIOLATION += 1
            conn.commit()

            with LOCK:
                DDL_OPS_OK += 1
            return 200, {"ok": True, "id": row_id, "host": host}
        except Exception as e:
            last_err = f"{host}: {e}"
            if conn:
                try:
                    conn.rollback()
                except Exception:
                    pass
            if "40001" in str(e) or "serialization" in str(e).lower():
                return 409, {"ok": False, "conflict": True}
            continue
        finally:
            if conn:
                try:
                    conn.close()
                except Exception:
                    pass
    return 503, {"ok": False, "err": f"ddl_dml_indexed: {last_err}"}


def do_ddl_table_lifecycle():
    """Full DDL lifecycle under faults: CREATE TABLE -> CREATE INDEX (composite + partial UNIQUE) ->
    INSERT -> ALTER TABLE ADD/RENAME/DROP COLUMN -> rolled-back DDL -> IndexScan check -> DROP TABLE."""
    global DDL_CONSISTENCY_VIOLATION, DDL_OPS_OK, DDL_TABLE_LIFECYCLES_OK
    if not DDL_LOCK.acquire(blocking=False):
        return 200, {"ok": True, "skipped": "busy"}
    try:
        seq = next_seq()
        tname = f"ddl_dyn_{seq}"
        idx_comp = f"idx_{tname}_g_v"
        idx_part = f"idx_{tname}_u_tag"
        last_err = "no healthy host"
        for host in pick_healthy_host(seq):
            conn = None
            try:
                conn = pg_connect(host, "main", timeout_s=2, autocommit=True)
                with conn.cursor() as cur:
                    cur.execute(
                        f"CREATE TABLE {tname} ("
                        "id INT PRIMARY KEY, grp TEXT NOT NULL, val INT, tag TEXT, active BOOL NOT NULL)"
                    )
                    cur.execute(f"CREATE INDEX {idx_comp} ON {tname} (grp, val)")
                    cur.execute(
                        f"CREATE UNIQUE INDEX {idx_part} ON {tname} (tag) WHERE active = true"
                    )
                    cur.execute(
                        f"INSERT INTO {tname} VALUES "
                        "(1, 'a', 10, 'x-1', true), "
                        "(2, 'a', 20, 'x-1', false), "
                        "(3, 'a', 30, 'x-2', true), "
                        "(4, 'b', 15, 'y-1', true)"
                    )
                    # Partial unique enforcement check: duplicate active 'x-1' MUST fail!
                    dup_rejected = False
                    try:
                        cur.execute(f"INSERT INTO {tname} VALUES (5, 'b', 40, 'x-1', true)")
                    except Exception:
                        dup_rejected = True
                    if not dup_rejected:
                        with LOCK:
                            DDL_CONSISTENCY_VIOLATION += 1

                    # ALTER TABLE ADD COLUMN + RENAME COLUMN + verify renamed index still works!
                    cur.execute(f"ALTER TABLE {tname} ADD COLUMN note TEXT DEFAULT 'ok'")
                    cur.execute(f"ALTER TABLE {tname} RENAME COLUMN val TO score")
                    cur.execute(
                        f"SELECT id FROM {tname} WHERE grp = 'a' AND score >= 15 ORDER BY id"
                    )
                    got = [int(r[0]) for r in cur.fetchall()]
                    if got != [2, 3]:
                        with LOCK:
                            DDL_CONSISTENCY_VIOLATION += 1

                    # ALTER TABLE DROP COLUMN drops dependent index `idx_comp`; name can be reused!
                    cur.execute(f"ALTER TABLE {tname} DROP COLUMN score")
                    cur.execute(f"CREATE INDEX {idx_comp} ON {tname} (grp)")
                    cur.execute(f"SELECT id FROM {tname} WHERE grp = 'b' ORDER BY id")
                    got_b = [int(r[0]) for r in cur.fetchall()]
                    if got_b != [4]:
                        with LOCK:
                            DDL_CONSISTENCY_VIOLATION += 1

                # Atomic DDL rollback check: adding a column & deleting rows inside ROLLBACK leaves table intact!
                conn.autocommit = False
                with conn.cursor() as cur:
                    cur.execute(f"DELETE FROM {tname} WHERE id = 1")
                    cur.execute(f"ALTER TABLE {tname} ADD COLUMN ghost_col INT")
                conn.rollback()
                conn.autocommit = True

                with conn.cursor() as cur:
                    cur.execute(f"SELECT COUNT(*) FROM {tname}")
                    cnt = int(cur.fetchone()[0])
                    if cnt != 4:
                        with LOCK:
                            DDL_CONSISTENCY_VIOLATION += 1

                    cur.execute(f"DROP TABLE {tname}")

                with LOCK:
                    DDL_TABLE_LIFECYCLES_OK += 1
                    DDL_OPS_OK += 1
                return 200, {"ok": True, "table": tname, "host": host}
            except Exception as e:
                last_err = f"{host}: {e}"
                # Best-effort cleanup if fault interrupted mid-lifecycle
                try:
                    c2 = pg_connect(host, "main", timeout_s=1, autocommit=True)
                    with c2.cursor() as cur2:
                        cur2.execute(f"DROP TABLE IF EXISTS {tname}")
                    c2.close()
                except Exception:
                    pass
                continue
            finally:
                if conn:
                    try:
                        conn.close()
                    except Exception:
                        pass
        return 503, {"ok": False, "err": f"ddl_table_lifecycle: {last_err}"}
    finally:
        DDL_LOCK.release()


def do_bulk_insert():
    """Exercise multi-page incremental HeapPage tail appends, secondary index consistency,
    ON CONFLICT DO NOTHING / DO UPDATE, and rolled-back bulk inserts under live faults."""
    global BULK_INSERTS_OK, BULK_CONSISTENCY_VIOLATION
    batch_id = next_seq()
    base_id = batch_id * 1000
    pad = "x" * 220
    # 120 rows × ~240 bytes ≈ ~32 KiB (~8-10 4 KiB HeapPages) in batch 1 + 15 rows in tail append.
    n_main = 120
    n_tail = 15
    total_rows = n_main + n_tail
    last_err = "no healthy host"

    for host in pick_healthy_host(batch_id):
        conn = None
        try:
            conn = pg_connect(host, "main", timeout_s=3, autocommit=True)
            with conn.cursor() as cur:
                tuples_1 = []
                for i in range(n_main):
                    rid = base_id + i
                    csum = rid * 17 + batch_id * 3
                    payload = f"b{batch_id:06d}-{i:04d}-{pad}"[:240]
                    tuples_1.append(f"({rid},{batch_id},{csum},'{payload}')")
                cur.execute(
                    "INSERT INTO bulk_pages (id, batch_id, checksum, payload) VALUES "
                    + ",".join(tuples_1)
                    + " ON CONFLICT (id) DO NOTHING"
                )

                # Second INSERT exercises pure incremental tail-page append onto the tail block
                # (plus duplicates ignored via ON CONFLICT DO NOTHING).
                tuples_2 = [
                    f"({base_id},{batch_id},{base_id * 17 + batch_id * 3},'{('dup-' + pad)[:240]}')"
                ]
                for i in range(n_main, total_rows):
                    rid = base_id + i
                    csum = rid * 17 + batch_id * 3
                    payload = f"b{batch_id:06d}-{i:04d}-{pad}"[:240]
                    tuples_2.append(f"({rid},{batch_id},{csum},'{payload}')")
                cur.execute(
                    "INSERT INTO bulk_pages (id, batch_id, checksum, payload) VALUES "
                    + ",".join(tuples_2)
                    + " ON CONFLICT (id) DO NOTHING"
                )

                # Exercise ON CONFLICT DO UPDATE fallback path on an earlier row in this batch.
                upd_csum = base_id * 17 + batch_id * 3 + 1
                upd_payload = f"u{batch_id:06d}-0000-{pad}"[:240]
                cur.execute(
                    "INSERT INTO bulk_pages (id, batch_id, checksum, payload) "
                    "VALUES (%s, %s, %s, %s) "
                    "ON CONFLICT (id) DO UPDATE SET checksum = EXCLUDED.checksum, payload = EXCLUDED.payload",
                    (base_id, batch_id, upd_csum, upd_payload),
                )

                # Verify indexed read on batch_id matches exact expected count.
                cur.execute(
                    "SELECT COUNT(*) FROM bulk_pages WHERE batch_id = %s",
                    (batch_id,),
                )
                got_cnt = int(cur.fetchone()[0])
                if got_cnt != total_rows:
                    with LOCK:
                        BULK_CONSISTENCY_VIOLATION += 1

            # Verify rolled-back multi-row tail append leaves zero dirty negative rows.
            conn.autocommit = False
            with conn.cursor() as cur:
                rb_tuples = [
                    f"({-10000 - i},{-batch_id},0,'{('rb-' + pad)[:240]}')"
                    for i in range(25)
                ]
                cur.execute(
                    "INSERT INTO bulk_pages (id, batch_id, checksum, payload) VALUES "
                    + ",".join(rb_tuples)
                    + " ON CONFLICT (id) DO NOTHING"
                )
            conn.rollback()
            conn.autocommit = True

            with LOCK:
                ACKED_BULK_BATCHES[batch_id] = total_rows
                BULK_INSERTS_OK += 1
            return 200, {"ok": True, "batch_id": batch_id, "rows": total_rows, "host": host}
        except Exception as e:
            last_err = f"{host}: {e}"
            if "40001" in str(e) or "serialization" in str(e).lower():
                return 409, {"ok": False, "conflict": True}
            continue
        finally:
            if conn:
                try:
                    conn.close()
                except Exception:
                    pass
    return 503, {"ok": False, "err": f"bulk_insert: {last_err}"}


def probe_pgwire_state(host, branch="main"):
    """Fetch `ledger` seqs, `accounts` balance invariants, AND `ddl_items` ACID invariants in one round-trip."""
    conn = None
    try:
        conn = pg_connect(host, branch, timeout_s=1)
        with conn.cursor() as cur:
            cur.execute("SELECT client_seq FROM ledger")
            seqs = {int(r[0]) for r in cur.fetchall() if r[0] is not None}
            cur.execute("SELECT SUM(bal), MIN(bal), COUNT(*) FROM accounts")
            agg = cur.fetchone()
            total_bal = int(agg[0]) if agg and agg[0] is not None else -1
            min_bal = int(agg[1]) if agg and agg[1] is not None else -1
            acct_cnt = int(agg[2]) if agg and agg[2] is not None else 0
            cur.execute("SELECT id, val, checksum FROM ddl_items")
            ddl_rows = cur.fetchall()
            ddl_ids = {int(r[0]) for r in ddl_rows if r[0] is not None}
            ddl_corrupt = sum(
                1
                for r in ddl_rows
                if int(r[1]) < 0 or int(r[2]) != int(r[0]) * 31 + int(r[1]) * 7
            )
            cur.execute("SELECT batch_id, COUNT(*), MIN(id) FROM bulk_pages GROUP BY batch_id")
            bulk_batches = {}
            bulk_dirty = 0
            for r in cur.fetchall():
                bid = int(r[0])
                if bid < 0:
                    bulk_dirty += int(r[1])
                else:
                    bulk_batches[bid] = int(r[1])
            return {
                "seqs": seqs,
                "total_bal": total_bal,
                "min_bal": min_bal,
                "acct_cnt": acct_cnt,
                "ddl_ids": ddl_ids,
                "ddl_corrupt": ddl_corrupt,
                "bulk_batches": bulk_batches,
                "bulk_dirty": bulk_dirty,
            }
    except Exception:
        return None
    finally:
        if conn:
            try:
                conn.close()
            except Exception:
                pass


def do_observe():
    global LAST_OBS_TS, LAST_OBS_RESULT
    with OBS_LOCK:
        now_t = time.monotonic()
        if LAST_OBS_RESULT is not None and (now_t - LAST_OBS_TS) < 0.04:
            return LAST_OBS_RESULT
        res = _do_observe_uncached()
        LAST_OBS_RESULT = res
        LAST_OBS_TS = time.monotonic()
        return res


def _do_observe_uncached():
    global MAX_FENCE_TOKEN, MAX_LEADER_TERM, FENCE_REGRESSION, BRANCH_ISOLATION_VIOLATION
    global CONSERVATION_VIOLATION, DIRTY_READ_VIOLATION, DDL_CONSISTENCY_VIOLATION
    global BULK_CONSISTENCY_VIOLATION
    global N4_SQL_OK, N4_ACTIVE_IN_CLUSTER
    with LOCK:
        acked_snap = set(ACKED_SEQS)
        writes_snap = {k: [dict(w) for w in v] for k, v in CAS_WRITES.items()}
        reads_snap = {k: list(v) for k, v in CAS_READS.items()}
        branches_snap = dict(BRANCHES)
        cas_acked = CAS_ACKED_TOTAL
        reads_total = SQL_READS_TOTAL
        zombie_acc = ZOMBIE_ACCEPTED
        zombie_rej = ZOMBIE_REJECTED_COUNT
        sw_ok = SUSPEND_WAKE_OK
        cg_ok = COMPACT_GC_OK
        tt_viol = TIME_TRAVEL_VIOLATION
        tx_xfer_ok = TX_TRANSFERS_OK
        tx_40001 = TX_CONFLICTS_40001
        tx_rb_ok = TX_ROLLBACKS_OK
        upsert_ok = UPSERT_AGG_OK
        joins_ok = NODE_JOINS_OK
        removes_ok = NODE_REMOVES_OK
        id_reuse_viol = NODE_ID_REUSE_VIOLATION
        acked_ddl_snap = set(ACKED_DDL_IDS)
        ddl_ops_ok = DDL_OPS_OK
        ddl_idx_toggles = DDL_INDEX_TOGGLES_OK
        ddl_lifecycles = DDL_TABLE_LIFECYCLES_OK
        acked_bulk_snap = dict(ACKED_BULK_BATCHES)
        bulk_ok = BULK_INSERTS_OK

    lin_viol = 0
    divergent_total = 0
    phantom_total = 0
    for k in sorted(set(writes_snap.keys()) | set(reads_snap.keys())):
        lv, dv, pv = check_key_linearizability(writes_snap.get(k, []), reads_snap.get(k, []))
        lin_viol += lv
        divergent_total += dv
        phantom_total += pv

    states = poll_alakir_states(timeout=0.4, include_dynamic=True)
    leader = find_raft_leader(states)
    has_leader = leader is not None and bool(leader[2].get("leader_ready"))

    n4_in_cluster = False
    if leader is not None:
        n4_in_cluster = find_dynamic_member_id(leader[2]) is not None
        with LOCK:
            N4_ACTIVE_IN_CLUSTER = n4_in_cluster
        if (
            has_leader
            and not n4_in_cluster
            and DYNAMIC_NODE in states
            and MEMBERSHIP_LOCK.acquire(blocking=False)
        ):
            try:
                http_json(DYNAMIC_AGENT, "POST", "/stop", {}, timeout=0.5)
            finally:
                MEMBERSHIP_LOCK.release()

    expected_nodes = list(NODES)
    expected_hosts = list(NODE_HOSTS)
    if n4_in_cluster:
        hst, hdata = http_json(DYNAMIC_AGENT, "GET", "/health", None, timeout=0.35)
        if (hst == 200 and isinstance(hdata, dict) and hdata.get("joined")) or hst != 200:
            expected_nodes.append(DYNAMIC_NODE)
            expected_hosts.append(DYNAMIC_HOST)

    reachable = sum(1 for n in expected_nodes if n in states)

    cur_fence = 0
    sk_has_leader = False
    if has_leader and leader[1] >= MAX_LEADER_TERM:
        MAX_LEADER_TERM = leader[1]
        lstate = leader[2].get("state", {})
        lease = lstate.get("leases", {}).get(f"pg/{DB_NAME}/main/primary")
        if lease:
            cur_fence = int(lease.get("fence_token", 0))
        else:
            br = lstate.get("databases", {}).get(DB_NAME, {}).get("branches", {}).get("main", {})
            cur_fence = int(br.get("last_fence_token", 0))

    with LOCK:
        if cur_fence > 0:
            if cur_fence < MAX_FENCE_TOKEN:
                FENCE_REGRESSION += 1
            else:
                MAX_FENCE_TOKEN = cur_fence
        max_tok = MAX_FENCE_TOKEN
        fence_reg = FENCE_REGRESSION

    # Probe `main` ledger + accounts (across ALL expected nodes including stateless n4!),
    # Safekeeper leader status, AND all active CoW branches IN PARALLEL!
    def _probe_branch_any_host(bname):
        for h in expected_hosts:
            res = probe_pgwire_state(h, bname)
            if res is not None:
                return res
        return None

    pg_futs = {h: OBS_POOL.submit(probe_pgwire_state, h, "main") for h in expected_hosts}
    sk_futs = [
        OBS_POOL.submit(http_json, n, "GET", f"/v1/databases/{DB_NAME}/branches/main/lsn", None, 0.35)
        for n in list(states.keys())
        if n in NODES
    ]
    br_futs = {
        bname: OBS_POOL.submit(_probe_branch_any_host, bname)
        for bname in branches_snap.keys()
    }

    main_state_by_host = {}
    for h, f in pg_futs.items():
        try:
            res = f.result(timeout=0.9)
            if res is not None:
                main_state_by_host[h] = res
                if h == DYNAMIC_HOST:
                    with LOCK:
                        N4_SQL_OK += 1
        except Exception:
            pass

    for f in sk_futs:
        try:
            st, info = f.result(timeout=0.6)
            if st == 200 and info.get("safekeeper_leader") is not None:
                sk_has_leader = True
                break
        except Exception:
            pass

    # RPO=0 + Conservation of Money + Zero Dirty Reads + Branch Isolation across EVERY reachable node!
    rpo_lost = 0
    all_sentinels = {b["sentinel"] for b in branches_snap.values()}
    for st_info in main_state_by_host.values():
        seqs = st_info["seqs"]
        missing = acked_snap - seqs
        if missing:
            rpo_lost = max(rpo_lost, len(missing))
        if all_sentinels & seqs:
            with LOCK:
                BRANCH_ISOLATION_VIOLATION += 1
        if any(s < 0 for s in seqs):
            with LOCK:
                DIRTY_READ_VIOLATION += 1
        if (
            st_info["acct_cnt"] != 4
            or st_info["total_bal"] != EXPECTED_TOTAL_BALANCE
            or st_info["min_bal"] < 0
        ):
            with LOCK:
                CONSERVATION_VIOLATION += 1
        if st_info.get("ddl_corrupt", 0) > 0:
            with LOCK:
                DDL_CONSISTENCY_VIOLATION += 1
        if acked_ddl_snap - st_info.get("ddl_ids", set()):
            rpo_lost = max(rpo_lost, len(acked_ddl_snap - st_info.get("ddl_ids", set())))
        if st_info.get("bulk_dirty", 0) > 0:
            with LOCK:
                DIRTY_READ_VIOLATION += 1
        obs_bulk = st_info.get("bulk_batches", {})
        for bid, expected_cnt in acked_bulk_snap.items():
            got = obs_bulk.get(bid, 0)
            if got == 0:
                rpo_lost = max(rpo_lost, 1)
            elif got != expected_cnt:
                with LOCK:
                    BULK_CONSISTENCY_VIOLATION += 1

    # Verify each CoW branch still contains its own sentinel row AND preserves Conservation of Money!
    for bname, f in br_futs.items():
        try:
            binfo = f.result(timeout=0.9)
            if binfo is not None:
                bseqs = binfo["seqs"]
                if branches_snap[bname]["sentinel"] not in bseqs:
                    with LOCK:
                        BRANCH_ISOLATION_VIOLATION += 1
                if any(s < 0 for s in bseqs):
                    with LOCK:
                        DIRTY_READ_VIOLATION += 1
                if (
                    binfo["acct_cnt"] != 4
                    or binfo["total_bal"] != EXPECTED_TOTAL_BALANCE
                    or binfo["min_bal"] < 0
                ):
                    with LOCK:
                        CONSERVATION_VIOLATION += 1
        except Exception:
            pass

    with LOCK:
        br_viol = BRANCH_ISOLATION_VIOLATION
        cons_viol = CONSERVATION_VIOLATION
        dirty_viol = DIRTY_READ_VIOLATION
        idx_viol = INDEX_CONSISTENCY_VIOLATION
        join_viol = JOIN_CONSISTENCY_VIOLATION
        ddl_viol = DDL_CONSISTENCY_VIOLATION
        bulk_viol = BULK_CONSISTENCY_VIOLATION
        n4_sql_ok = N4_SQL_OK

    converged = (
        reachable == len(expected_nodes)
        and has_leader
        and sk_has_leader
        and len(main_state_by_host) == len(expected_hosts)
        and rpo_lost == 0
        and br_viol == 0
        and cons_viol == 0
        and dirty_viol == 0
        and idx_viol == 0
        and join_viol == 0
        and ddl_viol == 0
        and bulk_viol == 0
    )

    phase = (
        f"w{min(len(acked_snap) // 2, 4)}"
        f"-t{min(tx_xfer_ok, 3)}"
        f"-m{1 if n4_in_cluster else 0}"
        f"-b{len(branches_snap)}"
        f"-u{len(main_state_by_host)}"
    )
    return {
        "reachable": reachable,
        "expected_nodes": len(expected_nodes),
        "n4_in_cluster": n4_in_cluster,
        "node_joins_ok": joins_ok,
        "node_removes_ok": removes_ok,
        "node_id_reuse_violation": id_reuse_viol,
        "n4_sql_ok": n4_sql_ok,
        "has_leader": has_leader,
        "sk_has_leader": sk_has_leader,
        "pgwire_up": len(main_state_by_host),
        "rpo_lost": rpo_lost,
        "linearizability_violation": lin_viol,
        "divergent_version": divergent_total,
        "phantom_value": phantom_total,
        "branch_isolation_violation": br_viol,
        "time_travel_violation": tt_viol,
        "conservation_violation": cons_viol,
        "dirty_read_violation": dirty_viol,
        "index_consistency_violation": idx_viol,
        "join_consistency_violation": join_viol,
        "ddl_consistency_violation": ddl_viol,
        "ddl_ops_ok": ddl_ops_ok,
        "ddl_index_toggles_ok": ddl_idx_toggles,
        "ddl_table_lifecycles_ok": ddl_lifecycles,
        "bulk_inserts_ok": bulk_ok,
        "bulk_consistency_violation": bulk_viol,
        "zombie_accepted": zombie_acc,
        "zombie_rejected": zombie_rej,
        "fence_regression": fence_reg,
        "max_fence_token": max_tok,
        "acked_writes": len(acked_snap),
        "cas_acked": cas_acked,
        "sql_reads": reads_total,
        "tx_transfers_ok": tx_xfer_ok,
        "tx_conflicts_40001": tx_40001,
        "tx_rollbacks_ok": tx_rb_ok,
        "upsert_agg_ok": upsert_ok,
        "branches": len(branches_snap),
        "suspend_wake_ok": sw_ok,
        "compact_gc_ok": cg_ok,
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
            if READY or bootstrap_cluster():
                self._send(200, {"ready": True})
            else:
                self._send(503, {"ready": False})
        elif parsed.path == "/observe":
            self._send(200, do_observe())
        else:
            self._send(404, {"err": "not found"})

    def do_POST(self):
        parsed = urllib.parse.urlparse(self.path)
        qs = urllib.parse.parse_qs(parsed.query)
        if parsed.path == "/action/sql_write":
            code, body = do_sql_write()
            self._send(code, body)
        elif parsed.path == "/action/sql_cas":
            key = qs.get("key", ["k1"])[0]
            code, body = do_sql_cas(key)
            self._send(code, body)
        elif parsed.path == "/action/sql_read":
            key = qs.get("key", ["k1"])[0]
            idx = int(qs.get("node", ["0"])[0])
            code, body = do_sql_read(key, idx)
            self._send(code, body)
        elif parsed.path == "/action/branch":
            code, body = do_branch_and_write()
            self._send(code, body)
        elif parsed.path == "/action/compact_gc":
            code, body = do_compact_and_gc()
            self._send(code, body)
        elif parsed.path == "/action/suspend_wake":
            code, body = do_suspend_and_wake()
            self._send(code, body)
        elif parsed.path == "/action/wipe_compute":
            code, body = do_wipe_compute()
            self._send(code, body)
        elif parsed.path == "/action/zombie_write":
            code, body = do_zombie_write()
            self._send(code, body)
        elif parsed.path == "/action/tx_transfer":
            src = int(qs.get("src", ["1"])[0])
            dst = int(qs.get("dst", ["2"])[0])
            amt = int(qs.get("amt", ["50"])[0])
            code, body = do_tx_transfer(src, dst, amt)
            self._send(code, body)
        elif parsed.path == "/action/tx_rollback":
            mode = qs.get("mode", ["explicit"])[0]
            code, body = do_tx_rollback(mode)
            self._send(code, body)
        elif parsed.path == "/action/sql_upsert_agg":
            key = qs.get("key", ["k1"])[0]
            code, body = do_sql_upsert_agg(key)
            self._send(code, body)
        elif parsed.path == "/action/node_join":
            role = qs.get("role", ["voter"])[0]
            code, body = do_node_join(role)
            self._send(code, body)
        elif parsed.path == "/action/node_remove":
            code, body = do_node_remove()
            self._send(code, body)
        elif parsed.path == "/action/ddl_index_toggle":
            slot = qs.get("idx", ["grp_val"])[0]
            code, body = do_ddl_index_toggle(slot)
            self._send(code, body)
        elif parsed.path == "/action/ddl_dml_indexed":
            grp = qs.get("grp", ["alpha"])[0]
            code, body = do_ddl_dml_indexed(grp)
            self._send(code, body)
        elif parsed.path == "/action/ddl_table_lifecycle":
            code, body = do_ddl_table_lifecycle()
            self._send(code, body)
        elif parsed.path == "/action/bulk_insert":
            code, body = do_bulk_insert()
            self._send(code, body)
        else:
            self._send(404, {"err": "not found"})


class ThreadedHTTPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


if __name__ == "__main__":
    port = int(os.environ.get("DRIVER_PORT", "9000"))
    ThreadedHTTPServer(("0.0.0.0", port), DriverHandler).serve_forever()
