"""3-node Alakir Mini-Neon Postgres (Multi-Raft Safekeeper + S3 LSM PageServer + pgwire v3 Compute).

Verifies RPO=0, strict serializability, ACID Conservation of Money, isolation, CoW branch isolation,
zombie fencing, IndexScan == SeqScan, HashJoin oracle equivalence, DDL/index chaos, and dynamic scaling.
"""
import json
import time
import urllib.error
import urllib.request

from kinoko import Property, config, domain, fault, flow, resource, setup

config(
    container="client",
    ready_deadline_s=120,
    observe_ms=150,
    settle_s=12,
    max_fault_s=5,
    action_timeout_s=15,
)

DRIVER = "http://127.0.0.1:9000"


def _req(method: str, path: str, timeout: float = 10.0) -> dict:
    req = urllib.request.Request(f"{DRIVER}{path}", method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read()
            return {"status": r.status, "json": json.loads(raw) if raw else None}
    except urllib.error.HTTPError as e:
        raw = e.read()
        try:
            body = json.loads(raw) if raw else None
        except Exception:
            body = raw.decode("utf-8", errors="replace")
        return {"status": e.code, "json": body}


@setup
def init():
    while True:
        try:
            if _req("GET", "/health", timeout=2.0)["status"] == 200:
                break
        except Exception:
            pass
        time.sleep(0.2)
    while True:
        try:
            if _req("GET", "/ready", timeout=5.0)["status"] == 200:
                break
        except Exception:
            pass
        time.sleep(0.3)


@resource(steer=True)
def obs():
    r = _req("GET", "/observe", timeout=6.0)
    assert r["status"] == 200 and isinstance(r["json"], dict), f"bad /observe: {r}"
    return r["json"]


@obs.dimension
def phase(obs):
    return obs["phase"]


# ── Flows ─────────────────────────────────────────────────────────────────────

@flow()
def sql_write():
    return _req("POST", "/action/sql_write")


@flow(key=domain.of("k1", "k2"))
def sql_cas(key):
    return _req("POST", f"/action/sql_cas?key={key}")


@flow(
    key=domain.of("k1", "k2"),
    node=domain.of(0, 1, 2),
)
def sql_read(key, node):
    return _req("POST", f"/action/sql_read?key={key}&node={node}")


@flow(when=lambda obs: obs["acked_writes"] >= 1 and obs["branches"] < 3)
def branch_and_write():
    return _req("POST", "/action/branch")


@flow(when=lambda obs: obs["acked_writes"] >= 2)
def compact_and_gc():
    return _req("POST", "/action/compact_gc")


@flow(when=lambda obs: obs["has_leader"] is True and obs["acked_writes"] >= 1)
def suspend_and_wake():
    return _req("POST", "/action/suspend_wake")


@flow()
def wipe_compute():
    return _req("POST", "/action/wipe_compute")


@flow(when=lambda obs: obs["max_fence_token"] >= 2)
def zombie_write():
    return _req("POST", "/action/zombie_write")


@flow(
    src=domain.of(1, 2, 3, 4),
    offset=domain.of(0, 1, 2),
    amt=domain.of(25, 50, 100, 150),
)
def tx_transfer(src, offset, amt):
    dst = ((src + offset) % 4) + 1
    return _req("POST", f"/action/tx_transfer?src={src}&dst={dst}&amt={amt}")


@flow(mode=domain.of("explicit", "disconnect"))
def tx_rollback(mode):
    return _req("POST", f"/action/tx_rollback?mode={mode}")


@flow(key=domain.of("k1", "k2"))
def sql_upsert_agg(key):
    return _req("POST", f"/action/sql_upsert_agg?key={key}")


@flow(idx=domain.of("grp_val", "val", "active_tag"))
def ddl_index_toggle(idx):
    return _req("POST", f"/action/ddl_index_toggle?idx={idx}")


@flow(grp=domain.of("alpha", "beta", "gamma"))
def ddl_dml_indexed(grp):
    return _req("POST", f"/action/ddl_dml_indexed?grp={grp}")


@flow()
def ddl_table_lifecycle():
    return _req("POST", "/action/ddl_table_lifecycle")


@flow(when=lambda obs: obs["bulk_inserts_ok"] < 6)
def bulk_insert():
    return _req("POST", "/action/bulk_insert")


@flow(
    when=lambda obs: obs["has_leader"] is True and obs["n4_in_cluster"] is False,
    role=domain.of("voter", "worker"),
)
def node_join(role):
    return _req("POST", f"/action/node_join?role={role}")


@flow(when=lambda obs: obs["has_leader"] is True and obs["n4_in_cluster"] is True)
def node_remove():
    return _req("POST", "/action/node_remove")


# ── Properties ────────────────────────────────────────────────────────────────

acid_durability = Property(
    "postgres-acid-and-rpo",
    what="RPO=0 durability, ACID Conservation of Money, strict isolation, and linearizable SQL CAS under faults.",
    why="Lost commits, dirty reads, or non-atomic transfers violate Postgres ACID semantics.",
)


@acid_durability.always
def acid_invariants_hold(obs):
    assert obs["rpo_lost"] == 0, "acknowledged SQL commit lost (RPO>0)"
    assert obs["node_id_reuse_violation"] == 0, "removed node ID reused across join/remove"
    assert obs["conservation_violation"] == 0, "ACID Conservation of Money violated"
    assert obs["dirty_read_violation"] == 0, "uncommitted or rolled-back write visible"
    assert obs["linearizability_violation"] == 0, "SQL CAS history violated strict serializability"
    assert obs["divergent_version"] == 0, "two distinct SQL values occupied same CAS version"
    assert obs["phantom_value"] == 0, "SQL read observed un-invoked value"


@acid_durability.eventually
def postgres_converges(obs):
    assert obs["converged"] is True, "Mini-Neon nodes did not converge with 100% of acknowledged commits"


@acid_durability.sometimes
def writes_and_transfers_reached(obs):
    assert obs["acked_writes"] >= 4 and obs["tx_transfers_ok"] >= 3


@acid_durability.sometimes
def rollbacks_and_upserts_reached(obs):
    assert obs["tx_rollbacks_ok"] >= 2 and obs["upsert_agg_ok"] >= 2


@acid_durability.sometimes
def cas_and_reads_reached(obs):
    assert obs["cas_acked"] >= 2 and obs["sql_reads"] >= 2


storage_and_fencing = Property(
    "postgres-storage-fencing-and-indexes",
    what="CoW branches stay isolated, zombie WAL writes are fenced, fencing tokens are monotonic, and IndexScan/HashJoin/DDL/bulk inserts match oracle.",
    why="Split-brain compute writes or stale index/GC state corrupt multi-branch Postgres storage.",
)


@storage_and_fencing.always
def storage_invariants_hold(obs):
    assert obs["branch_isolation_violation"] == 0, "CoW branch isolation violated"
    assert obs["zombie_accepted"] == 0, "stale-token zombie compute WAL write accepted"
    assert obs["fence_regression"] == 0, "compute fencing token regressed"
    assert obs["index_consistency_violation"] == 0, "IndexScan diverged from SeqScan"
    assert obs["join_consistency_violation"] == 0, "HashJoin diverged from NestedLoop oracle"
    assert obs["time_travel_violation"] == 0, "AT LSN time-travel read broke after GC/compaction"
    assert obs["ddl_consistency_violation"] == 0, "DDL + secondary/partial index consistency violated"
    assert obs["bulk_consistency_violation"] == 0, "multi-page bulk insert count/integrity violated"


@storage_and_fencing.sometimes
def branch_suspend_compact_reached(obs):
    assert obs["branches"] >= 1 and obs["suspend_wake_ok"] >= 1 and obs["compact_gc_ok"] >= 1


@storage_and_fencing.sometimes
def ddl_and_bulk_reached(obs):
    assert obs["ddl_ops_ok"] >= 3 and obs["ddl_index_toggles_ok"] >= 1 and obs["ddl_table_lifecycles_ok"] >= 1 and obs["bulk_inserts_ok"] >= 2


@storage_and_fencing.sometimes
def dynamic_scaling_reached(obs):
    assert obs["node_joins_ok"] >= 1 and obs["n4_sql_ok"] >= 1 and obs["node_removes_ok"] >= 1


clean_replies = Property(
    "postgres-clean-replies",
    what="All Mini-Neon flows return clean HTTP statuses without unhandled 500s.",
    why="Unhandled server errors during faults indicate uncaught failure paths.",
)

for _fname in (
    "sql_write", "sql_cas", "sql_read", "branch_and_write", "compact_and_gc",
    "suspend_and_wake", "wipe_compute", "zombie_write", "tx_transfer", "tx_rollback",
    "sql_upsert_agg", "node_join", "node_remove", "ddl_index_toggle",
    "ddl_dml_indexed", "ddl_table_lifecycle", "bulk_insert",
):
    @clean_replies.per_call(flow=_fname, id=f"reply-{_fname}")
    def _check_reply(call):
        if call.error:
            return
        assert call.answer["status"] in (200, 409, 503, 504), f"unexpected status: {call.answer}"


# ── Faults ────────────────────────────────────────────────────────────────────
fault.down("n1")
fault.down("n2")
fault.down("n3")
fault.down("n4")
fault.pause("n1")
fault.pause("n2")
fault.pause("n3")
fault.pause("n4")
fault.cut("n1", "n2")
fault.cut("n2", "n3")
fault.cut("n1", "n3")
fault.cut("n1", "n4")
fault.cut("n1", "s3")
fault.slow("n1", ms=120)
