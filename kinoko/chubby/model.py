"""3-node Alakir Raft + Chubby (Leases with Monotonic Fencing Tokens + Linearizable CAS-KV).

Verifies strict serializability / linearizability of CAS-KV reads & racing writes,
Raft election safety, WAL durability, dynamic membership, and monotonic lease fencing under faults.
"""
import json
import time
import urllib.error
import urllib.request

from kinoko import Property, config, domain, fault, flow, resource, setup

config(
    container="client",
    ready_deadline_s=120,
    observe_ms=50,
    settle_s=10,
    max_fault_s=6,
    action_timeout_s=10,
)

DRIVER = "http://127.0.0.1:9000"


def _req(method: str, path: str, timeout: float = 8.0) -> dict:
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
            if _req("GET", "/ready", timeout=3.0)["status"] == 200:
                break
        except Exception:
            pass
        time.sleep(0.3)


@resource(steer=True)
def obs():
    r = _req("GET", "/observe", timeout=5.0)
    assert r["status"] == 200 and isinstance(r["json"], dict), f"bad /observe: {r}"
    return r["json"]


@obs.dimension
def phase(obs):
    return obs["phase"]


# ── Flows ─────────────────────────────────────────────────────────────────────

@flow(
    key=domain.of("k1", "k2", "k3"),
    mode=domain.of("inc", "inc", "inc", "stale"),
)
def kv_cas(key, mode):
    return _req("POST", f"/action/kv_cas?key={key}&mode={mode}")


@flow(key=domain.of("k1", "k2", "k3"))
def kv_race(key):
    return _req("POST", f"/action/kv_race?key={key}")


@flow(
    key=domain.of("k1", "k2", "k3"),
    node=domain.of(0, 1, 2),
)
def kv_read(key, node):
    return _req("POST", f"/action/kv_read?key={key}&node={node}")


@flow(
    lease=domain.of("pg/primary", "worker/billing"),
    holder=domain.of("h1", "h2", "h3"),
)
def lease_acquire(lease, holder):
    return _req("POST", f"/action/lease?name={lease}&holder={holder}&op=acquire")


@flow(
    when=lambda obs: obs["max_fence_token"] >= 1,
    lease=domain.of("pg/primary", "worker/billing"),
    op=domain.of("renew", "release", "stale_renew"),
)
def lease_manage(lease, op):
    return _req("POST", f"/action/lease?name={lease}&holder=h1&op={op}")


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

raft_safety = Property(
    "raft-election-and-membership",
    what="At most one leader per Raft term and removed node IDs are never reused.",
    why="Split-brain leaders or reused node IDs corrupt replicated state and quorum voting.",
)


@raft_safety.always
def election_and_membership_safe(obs):
    assert obs["election_violation"] == 0, "two leaders elected in the same term"
    assert obs["node_id_reuse_violation"] == 0, "removed node ID reused across join/remove"


@raft_safety.eventually
def leader_and_convergence_hold(obs):
    assert obs["has_leader"] is True and obs["leader_ready"] is True, "cluster did not elect a ready leader"
    assert obs["converged"] is True, "active cluster nodes did not converge to identical KV and lease state"


@raft_safety.sometimes
def elections_and_membership_reached(obs):
    assert obs["max_term"] >= 2


@raft_safety.sometimes
def dynamic_join_reached(obs):
    assert obs["node_joins_ok"] >= 1


@raft_safety.sometimes
def dynamic_remove_reached(obs):
    assert obs["node_removes_ok"] >= 1


kv_linearizability = Property(
    "kv-strict-serializability",
    what="CAS-KV history is strictly serializable with zero lost writes, phantom values, divergent versions, or stale CAS accepts.",
    why="Alakir uses CAS-KV as its Chubby lock/config store; stale writes or lost commits break cluster coordination.",
)


@kv_linearizability.always
def kv_invariants_hold(obs):
    assert obs["linearizability_violation"] == 0, "KV history violated strict serializability"
    assert obs["race_double_accept"] == 0, "concurrent racing CAS on same version accepted >1 writer"
    assert obs["divergent_version"] == 0, "two distinct values occupied the same KV version"
    assert obs["phantom_value"] == 0, "read observed un-invoked or corrupted KV value"
    assert obs["kv_lost"] == 0, "acknowledged CAS-KV write was lost"
    assert obs["kv_mismatch"] == 0, "committed KV value prefix did not match version"
    assert obs["stale_cas_accepted"] == 0, "stale CAS version was accepted"


@kv_linearizability.sometimes
def kv_writes_reached(obs):
    assert obs["kv_acked_total"] >= 4


@kv_linearizability.sometimes
def kv_reads_and_races_reached(obs):
    assert obs["kv_reads_total"] >= 3 and obs["kv_races_total"] >= 2


lease_fencing = Property(
    "lease-monotonic-fencing",
    what="Lease fencing tokens are strictly monotonic and stale/released tokens cannot be renewed.",
    why="Non-monotonic fencing tokens allow zombie primary writers to corrupt storage.",
)


@lease_fencing.always
def lease_invariants_hold(obs):
    assert obs["fence_regression"] == 0, "lease fencing token regressed"
    assert obs["stale_renew_accepted"] == 0, "stale or released lease token was renewed"


@lease_fencing.sometimes
def lease_tokens_advanced(obs):
    assert obs["max_fence_token"] >= 3


clean_replies = Property(
    "chubby-clean-replies",
    what="All Chubby flows return clean HTTP statuses without unhandled 500s.",
    why="Unhandled 500 responses during failover indicate uncaught edge cases.",
)

for _fname in ("kv_cas", "kv_race", "kv_read", "lease_acquire", "lease_manage", "node_join", "node_remove"):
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
fault.slow("n1", ms=150)
fault.slow("n2", ms=150)
