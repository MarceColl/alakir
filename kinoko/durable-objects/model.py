"""3-voter + dynamic worker Alakir Elm-Wasm Durable Objects on Mini-Neon DST model.

Verifies PROPERTIES.md §9-10 under container kills, SIGSTOP pauses, node/S3 partitions, and latency:
single-writer DO ownership, fencing, RPO=0, linearizability, cross-shard Conservation of Money,
atomic steps, time-travel/forks, alarms, Wasm fault isolation, packed S3 shards + 206 Range GET,
auto-GC, encrypted Core Raft S3 backups, and cluster AWS S3 cost metrics.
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
    settle_s=14,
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

@flow(
    id=domain.of("wf-1", "wf-2", "wf-3"),
    node=domain.of(0, 1, 2),
)
def do_inc(id, node):
    return _req("POST", f"/action/do_inc?id={id}&node={node}")


@flow(
    id=domain.of("wf-1", "wf-2", "wf-3"),
    node=domain.of(0, 1, 2, 3),
)
def do_view(id, node):
    return _req("POST", f"/action/do_view?id={id}&node={node}")


@flow(
    src=domain.of(1, 2, 3, 4),
    offset=domain.of(0, 1, 2),
    amt=domain.of(25, 50, 100, 150),
)
def bank_transfer(src, offset, amt):
    dst = ((src + offset) % 4) + 1
    return _req("POST", f"/action/bank_transfer?src={src}&dst={dst}&amt={amt}")


@flow(id=domain.of("wf-1", "wf-2", "wf-3"))
def workflow_fetch(id):
    return _req("POST", f"/action/workflow_fetch?id={id}")


@flow(id=domain.of("wf-1", "wf-2", "wf-3"))
def schedule_alarm(id):
    return _req("POST", f"/action/schedule_alarm?id={id}")


@flow(
    when=lambda obs: obs["acked_updates"] >= 2 and obs["forks_ok"] < 4,
    id=domain.of("wf-1", "wf-2", "wf-3"),
)
def fork_and_check(id):
    return _req("POST", f"/action/fork?id={id}")


@flow(
    when=lambda obs: obs["acked_updates"] >= 1,
    id=domain.of("wf-1", "wf-2", "wf-3"),
)
def evict_and_wake(id):
    return _req("POST", f"/action/evict_wake?id={id}")


@flow(
    when=lambda obs: obs["acked_updates"] >= 2,
    shard=domain.of(0, 1, 2, 3, 4, 5, 6, 7),
)
def compact_shard(shard):
    return _req("POST", f"/action/compact?shard={shard}")


@flow(
    when=lambda obs: obs["max_fence_token"] >= 2,
    id=domain.of("wf-1", "wf-2", "wf-3"),
)
def zombie_step(id):
    return _req("POST", f"/action/zombie_step?id={id}")


@flow(id=domain.of("wf-1", "wf-2", "wf-3"))
def wasm_runaway(id):
    return _req("POST", f"/action/wasm_runaway?id={id}")


@flow(
    when=lambda obs: obs["has_leader"] is True and obs["n4_in_cluster"] is False,
    role=domain.of("worker", "voter"),
)
def node_join(role):
    return _req("POST", f"/action/node_join?role={role}")


@flow(when=lambda obs: obs["has_leader"] is True and obs["n4_in_cluster"] is True)
def node_remove():
    return _req("POST", "/action/node_remove")


@flow(when=lambda obs: obs["has_leader"] is True)
def raft_backup():
    return _req("POST", "/action/raft_backup")


# ── Properties ────────────────────────────────────────────────────────────────

do_safety = Property(
    "do-ownership-and-durability",
    what="Single-writer DO ownership, monotonic fencing, zero zombie commits, RPO=0, linearizable views, and cross-shard Conservation of Money.",
    why="Split-brain writers or lost steps violate Durable Object strong consistency guarantees.",
)


@do_safety.always
def ownership_and_consistency_hold(obs):
    assert obs["split_brain_violation"] == 0, "split-brain DO ownership detected"
    assert obs["fence_regression"] == 0, "per-shard fencing token regressed"
    assert obs["zombie_accepted"] == 0, "stale-token zombie CommitStep accepted"
    assert obs["rpo_lost"] == 0, "acknowledged DO update lost (RPO>0)"
    assert obs["linearizability_violation"] == 0, "stale view or divergent DO state"
    assert obs["conservation_violation"] == 0 and obs["double_credit_violation"] == 0, "cross-shard Conservation of Money violated"
    assert obs["atomic_step_violation"] == 0, "state/outbox/alarms half-applied"
    assert obs["time_travel_violation"] == 0 and obs["fork_isolation_violation"] == 0, "AT LSN view or fork isolation violated"
    assert obs["alarm_clobber_violation"] == 0, "ClearDueAlarm clobbered newly scheduled alarm"
    assert obs["wasm_isolation_violation"] == 0, "Wasm fuel trap corrupted DO state or crashed daemon"
    assert obs["memory_bound_violation"] == 0, "evicted DO left active entries or exceeded layer_cache cap"


@do_safety.eventually
def do_shards_and_raft_converge(obs):
    assert obs["converged"] is True, "DO shards did not converge"
    assert obs["all_dos_flushed_to_s3"] is True, "not all DOs flushed cleanly to S3"
    assert obs["raft_backup_synced"] is True, "Core Raft S3 backup did not sync"


s3_packing_and_backups = Property(
    "do-s3-packing-and-raft-backups",
    what="DO shards pack layers into S3 packfiles (zero legacy timeline PUTs), Core Raft backups are encrypted & monotonic, and AWS S3 costs aggregate accurately.",
    why="Unpacked S3 writes explode AWS bills; unencrypted or regressed backups break disaster recovery.",
)


@s3_packing_and_backups.always
def s3_and_backup_invariants_hold(obs):
    assert obs["s3_legacy_timeline_puts"] == 0, "legacy unpacked per-DO timeline index PUT detected"
    assert obs["raft_backup_plaintext_leak"] == 0, "Core Raft S3 backup leaked plaintext canary"
    assert obs["raft_backup_regression"] == 0, "Core Raft S3 backup index regressed"
    assert obs["cost_invariant_violation"] == 0, "cluster AWS S3 cost aggregation violated"


@do_safety.sometimes
def updates_and_transfers_reached(obs):
    assert obs["acked_updates"] >= 8 and obs["transfers_completed"] >= 3


@do_safety.sometimes
def workflows_and_alarms_reached(obs):
    assert obs["workflows_completed"] >= 2 and obs["alarms_completed"] >= 1


@do_safety.sometimes
def hibernation_and_forks_reached(obs):
    assert obs["cold_s3_wakes"] >= 2 and obs["forks_ok"] >= 1


@do_safety.sometimes
def worker_views_and_voter_joins_reached(obs):
    assert obs["n4_view_ok"] >= 1 and obs["n4_voter_joins"] >= 1


@do_safety.sometimes
def adversarial_isolation_and_compaction_reached(obs):
    assert obs["zombie_rejected"] >= 1 and obs["wasm_traps_contained"] >= 1 and obs["compactions_ok"] >= 1


@do_safety.sometimes
def do_migration_reached(obs):
    assert obs["do_migrations"] >= 1 and obs["do_migrated_updates"] >= 1


@s3_packing_and_backups.sometimes
def s3_packs_ranges_gc_reached(obs):
    assert obs["s3_pack_puts"] >= 2 and obs["s3_manifest_puts"] >= 2 and obs["s3_range_gets"] >= 1 and obs["s3_deletes"] >= 1


@s3_packing_and_backups.sometimes
def raft_backups_and_costs_reached(obs):
    assert obs["s3_raft_backup_puts"] >= 2 and obs["raft_manual_backups"] >= 1 and obs["raft_backup_synced"] is True and obs["costs_do_and_raft_tracked"] is True


clean_replies = Property(
    "do-clean-replies",
    what="All Durable Object flows return clean HTTP statuses without unhandled 500s.",
    why="Unhandled server errors during faults indicate uncaught failure paths.",
)

for _fname in (
    "do_inc", "do_view", "bank_transfer", "workflow_fetch", "schedule_alarm",
    "fork_and_check", "evict_and_wake", "compact_shard", "zombie_step",
    "wasm_runaway", "node_join", "node_remove", "raft_backup",
):
    @clean_replies.per_call(flow=_fname, id=f"reply-{_fname}")
    def _check_reply(call):
        if call.error:
            return
        assert call.answer["status"] in (200, 202, 409, 422, 503, 504), f"unexpected status: {call.answer}"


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
fault.cut("n2", "s3")
fault.slow("n1", ms=120)
fault.slow("s3", ms=80)
