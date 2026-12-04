"""3-voter Alakir Mini-Temporal (gRPC SDK v1.43.0 on Multi-Raft + S3 DO shards) DST model.

Exercises real Temporal Go SDK workflows, retries, non-retryable errors, signals,
child workflows, sleep timers, S3 eviction/cold wake, and schedules under faults.
"""
import json
import time
import urllib.error
import urllib.request

from kinoko import Property, config, domain, fault, flow, resource, setup

config(
    container="client",
    ready_deadline_s=120,
    observe_ms=200,
    settle_s=16,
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

@flow(node=domain.of(0, 1, 2))
def hello_workflow(node):
    return _req("POST", f"/action/hello?node={node}")


@flow(
    node=domain.of(0, 1, 2),
    bad=domain.of("0", "0", "1"),
)
def retry_workflow(node, bad):
    return _req("POST", f"/action/retry?node={node}&bad={bad}")


@flow(
    when=lambda obs: obs["pending_parents"] < 3,
    node=domain.of(0, 1, 2),
)
def start_parent_signal(node):
    return _req("POST", f"/action/start_parent?node={node}")


@flow(
    when=lambda obs: obs["pending_parents"] > 0,
    node=domain.of(0, 1, 2),
)
def signal_parent(node):
    return _req("POST", f"/action/signal_parent?node={node}")


@flow(when=lambda obs: obs["pending_parents"] > 0)
def evict_parent():
    return _req("POST", "/action/evict_parent")


@flow(
    when=lambda obs: obs["schedule_ops_ok"] < 4,
    node=domain.of(0, 1, 2),
)
def schedule_ops(node):
    return _req("POST", f"/action/schedule?node={node}")


# ── Properties ────────────────────────────────────────────────────────────────

temporal_safety = Property(
    "temporal-workflow-safety",
    what="Zero replay non-determinism, non-retryable errors fail fast, duplicate workflows/schedules are rejected, and DO ownership has zero split-brain.",
    why="History corruption or duplicate execution violates Temporal workflow durability guarantees.",
)


@temporal_safety.always
def workflow_invariants_hold(obs):
    assert obs["integrity_violations"] == 0, "replay non-determinism or output corruption"
    assert obs["non_retryable_violations"] == 0, "non-retryable BadEventPayload retried past attempt 1"
    assert obs["dup_wf_violations"] == 0, "duplicate running WorkflowID was not rejected"
    assert obs["dup_schedule_violations"] == 0, "duplicate Schedule was not rejected"
    assert obs["split_brain_violations"] == 0, "DO split-brain ownership detected"


@temporal_safety.eventually
def cluster_settles(obs):
    assert obs["has_leader"] is True, "cluster has no leader after settle"
    assert obs["integrity_violations"] == 0 and obs["split_brain_violations"] == 0


temporal_coverage = Property(
    "temporal-sdk-features",
    what="All Temporal Go SDK workflow features execute cleanly across failovers and S3 hibernation.",
    why="Ensures every Temporal primitive is exercised under chaos.",
)


@temporal_coverage.sometimes
def hello_completed(obs):
    assert obs["hello_ok"] >= 1


@temporal_coverage.sometimes
def retry_completed(obs):
    assert obs["retry_ok"] >= 1


@temporal_coverage.sometimes
def non_retryable_failed_fast(obs):
    assert obs["non_retryable_ok"] >= 1


@temporal_coverage.sometimes
def parent_child_signal_completed(obs):
    assert obs["parent_signal_ok"] >= 1


@temporal_coverage.sometimes
def evicted_workflow_cold_woke(obs):
    assert obs["evicted_wake_ok"] >= 1


@temporal_coverage.sometimes
def schedule_ops_completed(obs):
    assert obs["schedule_ops_ok"] >= 1


@temporal_coverage.sometimes
def failover_workflow_completed(obs):
    assert obs["failover_observed"] is True and (obs["hello_ok"] + obs["parent_signal_ok"]) >= 2


# ── Faults ────────────────────────────────────────────────────────────────────
fault.down("n1")
fault.down("n2")
fault.down("n3")
fault.pause("n1")
fault.pause("n2")
fault.pause("n3")
fault.cut("n1", "n2")
fault.cut("n2", "n3")
fault.cut("n1", "n3")
fault.cut("n1", "s3")
fault.cut("n2", "s3")
fault.slow("n1", ms=120)
fault.slow("s3", ms=80)
