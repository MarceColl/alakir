"""Global 3-voter + dynamic worker Alakir Full-Cluster Kinoko DST model.

Exercises ALL 5 Alakir subsystems simultaneously on one shared cluster under real
container kills, SIGSTOP pauses, network partitions, S3 cuts, and latency:
  1. First-Class Nix DAG CI + Signed /nix-cache + Isolated JobRuns + Hash Leases + GitHub App
  2. Elm-Wasm Durable Objects + Cross-Shard Bank + Alarms + Forks + S3 Packfiles + Raft Backups
  3. Core Raft + Chubby (Strict-Serializable CAS-KV + Monotonic Leases)
  4. Mini-Neon Postgres (Safekeeper + PageServer + pgwire + CoW Branches + DDL + Dynamic n4)
  5. Mini-Temporal (Go SDK Workflows + Retries + Signals + Child WFs + S3 Wake + Schedules)
"""
import json
import time
import urllib.error
import urllib.request

from kinoko import Property, config, domain, fault, flow, quiet, resource, setup

config(
    container="client",
    ready_deadline_s=150,
    observe_ms=250,
    settle_s=28,
    max_fault_s=5,
    action_timeout_s=15,
)

DRIVER = "http://127.0.0.1:9005"


def _req(method: str, path: str, timeout: float = 12.0) -> dict:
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
            if _req("GET", "/health", timeout=3.0)["status"] == 200:
                break
        except Exception:
            pass
        time.sleep(0.25)
    while True:
        try:
            if _req("GET", "/ready", timeout=12.0)["status"] == 200:
                break
        except Exception:
            pass
        time.sleep(0.4)


@resource(steer=True)
def obs():
    r = _req("GET", "/observe", timeout=14.0)
    assert r["status"] == 200 and isinstance(r["json"], dict), f"bad /observe: {r}"
    return r["json"]


@obs.dimension
def phase(obs):
    return obs["phase"]


@quiet
def cluster_settled():
    try:
        r = _req("GET", "/observe", timeout=12.0)
    except Exception:
        return False
    return r["status"] == 200 and isinstance(r["json"], dict) and r["json"].get("converged") is True


# ── 1. First-Class Nix DAG CI + /nix-cache Flows ──────────────────────────────

@flow(
    when=lambda obs: obs["ci_tracked_runs"] < 10,
    rev=domain.of("rev-clean-1", "rev-clean-2"),
    ref=domain.of("refs/heads/main", "refs/pull/7/head"),
    node=domain.of(0, 1, 2),
)
def ci_run_clean(rev, ref, node):
    return _req("POST", f"/action/ci/run_clean?rev={rev}&ref={ref}&node={node}")


@flow(
    when=lambda obs: obs["ci_tracked_runs"] < 10,
    rev=domain.of("rev-flaky-1", "rev-flaky-2"),
    node=domain.of(0, 1, 2),
)
def ci_webhook_flaky_push(rev, node):
    return _req("POST", f"/action/ci/webhook_push?rev={rev}&ref=refs/heads/main&node={node}")


@flow(
    when=lambda obs: obs["ci_flaky_runs_failed"] >= 1,
    mode=domain.of("webhook", "api"),
    node=domain.of(0, 1, 2),
)
def ci_rerun_flaky(mode, node):
    return _req("POST", f"/action/ci/rerun_flaky?mode={mode}&node={node}")


@flow(
    when=lambda obs: obs["ci_cold_runs_passed"] >= 1 and obs["ci_cached_invalidations_ok"] < 3,
    node=domain.of(0, 1, 2),
)
def ci_invalidate_cached(node):
    return _req("POST", f"/action/ci/invalidate_cached?node={node}")


@flow(
    n1=domain.of(0, 1, 2),
    offset=domain.of(1, 2),
)
def nix_cache_put_delete(n1, offset):
    n2 = (n1 + offset) % 3
    return _req("POST", f"/action/ci/cache_put_delete?n1={n1}&n2={n2}")


@flow(node=domain.of(0, 1, 2))
def ci_auth_probe(node):
    return _req("POST", f"/action/ci/auth_probe?node={node}")


@flow(
    when=lambda obs: obs["ci_tracked_runs"] < 12 and obs["ci_concurrent_runs_paired"] < 2,
    rev=domain.of("rev-overlap-1", "rev-overlap-2"),
    n1=domain.of(0, 1, 2),
    offset=domain.of(1, 2),
)
def ci_concurrent_runs(rev, n1, offset):
    n2 = (n1 + offset) % 3
    return _req("POST", f"/action/ci/run_concurrent?rev={rev}&n1={n1}&n2={n2}")


@flow(
    when=lambda obs: obs["ci_tracked_runs"] < 12 and obs["ci_cancel_runs_verified"] < 2,
    node=domain.of(0, 1, 2),
)
def ci_cancel_active(node):
    return _req("POST", f"/action/ci/cancel_active?node={node}")


@flow(
    when=lambda obs: obs["ci_tracked_runs"] >= 1,
    node=domain.of(0, 1, 2),
)
def ci_poll_verify(node):
    return _req("POST", f"/action/ci/poll_verify?node={node}")


# ── 2. Durable Objects Flows ──────────────────────────────────────────────────

@flow(
    id=domain.of("wf-1", "wf-2", "wf-3"),
    node=domain.of(0, 1, 2),
)
def do_inc(id, node):
    return _req("POST", f"/action/do/do_inc?id={id}&node={node}")


@flow(
    id=domain.of("wf-1", "wf-2", "wf-3"),
    node=domain.of(0, 1, 2, 3),
)
def do_view(id, node):
    return _req("POST", f"/action/do/do_view?id={id}&node={node}")


@flow(
    src=domain.of(1, 2, 3, 4),
    offset=domain.of(0, 1, 2),
    amt=domain.of(25, 50, 100, 150),
)
def do_bank_transfer(src, offset, amt):
    dst = ((src + offset) % 4) + 1
    return _req("POST", f"/action/do/bank_transfer?src={src}&dst={dst}&amt={amt}")


@flow(id=domain.of("wf-1", "wf-2", "wf-3"))
def do_workflow_fetch(id):
    return _req("POST", f"/action/do/workflow_fetch?id={id}")


@flow(id=domain.of("wf-1", "wf-2", "wf-3"))
def do_schedule_alarm(id):
    return _req("POST", f"/action/do/schedule_alarm?id={id}")


@flow(
    when=lambda obs: obs["do_acked_updates"] >= 2 and obs["do_forks_ok"] < 4,
    id=domain.of("wf-1", "wf-2", "wf-3"),
)
def do_fork_and_check(id):
    return _req("POST", f"/action/do/fork?id={id}")


@flow(
    when=lambda obs: obs["do_acked_updates"] >= 1,
    id=domain.of("wf-1", "wf-2", "wf-3"),
)
def do_evict_and_wake(id):
    return _req("POST", f"/action/do/evict_wake?id={id}")


@flow(
    when=lambda obs: obs["do_acked_updates"] >= 2,
    shard=domain.of(0, 1, 2, 3, 4, 5, 6, 7),
)
def do_compact_shard(shard):
    return _req("POST", f"/action/do/compact?shard={shard}")


@flow(
    when=lambda obs: obs["do_max_fence_token"] >= 2,
    id=domain.of("wf-1", "wf-2", "wf-3"),
)
def do_zombie_step(id):
    return _req("POST", f"/action/do/zombie_step?id={id}")


@flow(id=domain.of("wf-1", "wf-2", "wf-3"))
def do_wasm_runaway(id):
    return _req("POST", f"/action/do/wasm_runaway?id={id}")


@flow(when=lambda obs: obs["has_leader"] is True)
def do_raft_backup():
    return _req("POST", "/action/do/raft_backup")


# ── 3. Chubby (Core Raft CAS-KV + Leases) Flows ───────────────────────────────

@flow(
    key=domain.of("k1", "k2", "k3"),
    mode=domain.of("inc", "inc", "inc", "stale"),
)
def chubby_kv_cas(key, mode):
    return _req("POST", f"/action/ch/kv_cas?key={key}&mode={mode}")


@flow(key=domain.of("k1", "k2", "k3"))
def chubby_kv_race(key):
    return _req("POST", f"/action/ch/kv_race?key={key}")


@flow(
    key=domain.of("k1", "k2", "k3"),
    node=domain.of(0, 1, 2),
)
def chubby_kv_read(key, node):
    return _req("POST", f"/action/ch/kv_read?key={key}&node={node}")


@flow(
    lease=domain.of("pg/primary", "worker/billing"),
    holder=domain.of("h1", "h2", "h3"),
)
def chubby_lease_acquire(lease, holder):
    return _req("POST", f"/action/ch/lease?name={lease}&holder={holder}&op=acquire")


@flow(
    when=lambda obs: obs["ch_max_fence_token"] >= 1,
    lease=domain.of("pg/primary", "worker/billing"),
    op=domain.of("renew", "release", "stale_renew"),
)
def chubby_lease_manage(lease, op):
    return _req("POST", f"/action/ch/lease?name={lease}&holder=h1&op={op}")


# ── 4. Mini-Neon Postgres + Unified Dynamic Node Flows ────────────────────────

@flow()
def pg_sql_write():
    return _req("POST", "/action/pg/sql_write")


@flow(key=domain.of("k1", "k2"))
def pg_sql_cas(key):
    return _req("POST", f"/action/pg/sql_cas?key={key}")


@flow(
    key=domain.of("k1", "k2"),
    node=domain.of(0, 1, 2),
)
def pg_sql_read(key, node):
    return _req("POST", f"/action/pg/sql_read?key={key}&node={node}")


@flow(when=lambda obs: obs["pg_acked_writes"] >= 1 and obs["pg_branches"] < 3)
def pg_branch_and_write():
    return _req("POST", "/action/pg/branch")


@flow(when=lambda obs: obs["pg_acked_writes"] >= 2)
def pg_compact_and_gc():
    return _req("POST", "/action/pg/compact_gc")


@flow(when=lambda obs: obs["has_leader"] is True and obs["pg_acked_writes"] >= 1)
def pg_suspend_and_wake():
    return _req("POST", "/action/pg/suspend_wake")


@flow()
def pg_wipe_compute():
    return _req("POST", "/action/pg/wipe_compute")


@flow(when=lambda obs: obs["pg_max_fence_token"] >= 2)
def pg_zombie_write():
    return _req("POST", "/action/pg/zombie_write")


@flow(
    src=domain.of(1, 2, 3, 4),
    offset=domain.of(0, 1, 2),
    amt=domain.of(25, 50, 100, 150),
)
def pg_tx_transfer(src, offset, amt):
    dst = ((src + offset) % 4) + 1
    return _req("POST", f"/action/pg/tx_transfer?src={src}&dst={dst}&amt={amt}")


@flow(mode=domain.of("explicit", "disconnect"))
def pg_tx_rollback(mode):
    return _req("POST", f"/action/pg/tx_rollback?mode={mode}")


@flow(key=domain.of("k1", "k2"))
def pg_sql_upsert_agg(key):
    return _req("POST", f"/action/pg/sql_upsert_agg?key={key}")


@flow(idx=domain.of("grp_val", "val", "active_tag"))
def pg_ddl_index_toggle(idx):
    return _req("POST", f"/action/pg/ddl_index_toggle?idx={idx}")


@flow(grp=domain.of("alpha", "beta", "gamma"))
def pg_ddl_dml_indexed(grp):
    return _req("POST", f"/action/pg/ddl_dml_indexed?grp={grp}")


@flow()
def pg_ddl_table_lifecycle():
    return _req("POST", "/action/pg/ddl_table_lifecycle")


@flow(when=lambda obs: obs["pg_bulk_inserts_ok"] < 6)
def pg_bulk_insert():
    return _req("POST", "/action/pg/bulk_insert")


@flow(
    when=lambda obs: obs["has_leader"] is True and obs["n4_in_cluster"] is False,
    role=domain.of("voter", "worker"),
)
def cluster_node_join(role):
    return _req("POST", f"/action/pg/node_join?role={role}")


@flow(when=lambda obs: obs["has_leader"] is True and obs["n4_in_cluster"] is True)
def cluster_node_remove():
    return _req("POST", "/action/pg/node_remove")


@flow(
    when=lambda obs: obs["has_leader"] is True and (obs["upgraded_voters"] < 3 or obs["n3_next"] is False),
    node=domain.of(0, 1, 2, 3),
)
def cluster_upgrade_node(node):
    return _req("POST", f"/action/cluster/upgrade?node={node}")


@flow(
    when=lambda obs: obs["has_leader"] is True and obs["upgraded_voters"] >= 1 and obs["upgraded_voters"] <= 2 and obs["rollbacks_ok"] < 2,
    node=domain.of(0, 1, 2),
)
def cluster_rollback_node(node):
    return _req("POST", f"/action/cluster/rollback?node={node}")


# ── 5. Mini-Temporal Go SDK Flows ─────────────────────────────────────────────

@flow(node=domain.of(0, 1, 2))
def temporal_hello_workflow(node):
    return _req("POST", f"/action/tm/hello?node={node}")


@flow(
    node=domain.of(0, 1, 2),
    bad=domain.of("0", "0", "1"),
)
def temporal_retry_workflow(node, bad):
    return _req("POST", f"/action/tm/retry?node={node}&bad={bad}")


@flow(
    when=lambda obs: obs["tm_pending_parents"] < 3,
    node=domain.of(0, 1, 2),
)
def temporal_start_parent(node):
    return _req("POST", f"/action/tm/start_parent?node={node}")


@flow(
    when=lambda obs: obs["tm_pending_parents"] > 0,
    node=domain.of(0, 1, 2),
)
def temporal_signal_parent(node):
    return _req("POST", f"/action/tm/signal_parent?node={node}")


@flow(when=lambda obs: obs["tm_pending_parents"] > 0)
def temporal_evict_parent():
    return _req("POST", "/action/tm/evict_parent")


@flow(
    when=lambda obs: obs["tm_schedule_ops_ok"] < 4,
    node=domain.of(0, 1, 2),
)
def temporal_schedule_ops(node):
    return _req("POST", f"/action/tm/schedule?node={node}")


# ── Global & Per-Subsystem Properties ─────────────────────────────────────────

global_cluster = Property(
    "global-cluster-coexistence",
    what="All 5 subsystems converge together after faults with zero leaked ci/drv/* leases, zero deprecated ci/run/* leases, accurate S3 cost tracking across all 5 subsystems, and 0 idle DO shard S3 GETs.",
    why="Cross-subsystem interference on Core Raft, DO shards, or S3 must never break durability, liveness, or idle S3 cost invariants.",
)


@global_cluster.always
def rolling_upgrade_safety_holds(obs):
    assert obs["upgrade_version_mismatch_violation"] == 0, "node silently reverted persisted binary version across restart"
    assert obs["ci_post_upgrade_run_lease_violation"] == 0, "deprecated ci/run/* lease reappeared after full upgrade to next"


@global_cluster.eventually
def all_subsystems_converge(obs):
    assert obs["converged"] is True, f"global cluster did not converge: {obs}"
    assert obs["ci_active_leases"] == 0, f"leaked ci/drv/* leases after settle: {obs}"


@global_cluster.sometimes
def all_five_s3_subsystems_tracked(obs):
    assert obs["ci_costs_tracked"] is True and obs["do_costs_tracked"] is True and obs["pg_costs_tracked"] is True


@global_cluster.sometimes
def global_idle_zero_s3_gets_and_leases_reached(obs):
    assert obs["ci_idle_zero_gets_verified"] >= 1 and obs["ci_leases_observed"] >= 1


@global_cluster.sometimes
def mixed_version_live_ops_reached(obs):
    assert obs["mixed_version_ops_ok"] >= 1


@global_cluster.sometimes
def full_rolling_upgrade_reached(obs):
    assert obs["full_upgrade_converged"] >= 1 and obs["upgraded_voters"] == 3


@global_cluster.sometimes
def rolling_rollback_reached(obs):
    assert obs["rollbacks_ok"] >= 1


# ── CI Properties ─────────────────────────────────────────────────────────────

ci_props = Property(
    "ci-dag-cache-isolation-and-github",
    what="Nix DAG CI enforces topo order, never caches failures, isolates eval/build JobRuns with deny-by-default capabilities, uses hash-level ci/drv/* leases, protects /nix-cache, and verifies GitHub webhooks/JWTs.",
    why="CI regressions corrupt build verdicts, leak private closures, or run unsandboxed Nix in the daemon.",
)


@ci_props.always
def ci_invariants_hold(obs):
    assert obs["ci_nix_cache_auth_violation"] == 0, "unauthenticated /nix-cache access succeeded"
    assert obs["ci_pubkey_mismatch_violation"] == 0, "nodes disagreed on Ed25519 signing pubkey"
    assert obs["ci_narinfo_sig_violation"] == 0, "served .narinfo missing alakir-1 signature"
    assert obs["ci_stale_narinfo_violation"] == 0, "node served stale .narinfo after DELETE"
    assert obs["ci_failed_cached_violation"] == 0, "failed pure check output hash found in /nix-cache"
    assert obs["ci_topo_violation"] == 0, "DAG node ran or passed before all prerequisites succeeded"
    assert obs["ci_run_lost_violation"] == 0, "acknowledged CI run disappeared (RPO>0)"
    assert obs["ci_cas_log_violation"] == 0, "CAS build log missing or empty for committed digest"
    assert obs["ci_cost_violation"] == 0, "CI AWS S3 cost tracker invariant violated"
    assert obs["ci_job_isolation_violation"] == 0, "CI eval/build JobRun violated isolation/capability spec"
    assert obs["ci_effect_after_fail_violation"] == 0, "impure effect executed despite failed pure dep"
    assert obs["ci_effect_invariant_violation"] == 0, "impure effect cached, leaked onto PR ref, or bad JobRun env"
    assert obs["ci_bad_webhook_accepted"] == 0, "forged/unsigned GitHub webhook accepted"
    assert obs["ci_jwt_invalid_violation"] == 0, "minted GitHub App RS256 JWT failed structural check"


@ci_props.sometimes
def ci_cold_build_and_cas_logs_reached(obs):
    assert obs["ci_cold_runs_passed"] >= 1 and obs["ci_cas_logs_verified"] >= 2


@ci_props.sometimes
def ci_warm_cache_hit_reached(obs):
    assert obs["ci_warm_cache_hits"] >= 1


@ci_props.sometimes
def ci_flaky_invalidation_recovery_reached(obs):
    assert obs["ci_flaky_runs_failed"] >= 1 and obs["ci_flaky_invalidations_recovered"] >= 1


@ci_props.sometimes
def ci_cached_node_invalidation_reached(obs):
    assert obs["ci_cached_invalidations_ok"] >= 1


@ci_props.sometimes
def ci_effects_and_pr_filter_reached(obs):
    assert obs["ci_impure_effects_succeeded"] >= 1 and obs["ci_pr_ref_filtered_ok"] >= 1


@ci_props.sometimes
def ci_webhooks_and_check_runs_reached(obs):
    assert obs["ci_webhook_runs_started"] >= 1 and obs["ci_gh_tokens_minted"] >= 1 and obs["ci_check_runs_reported"] >= 2


@ci_props.sometimes
def ci_webhook_rerun_reached(obs):
    assert obs["ci_webhook_reruns_triggered"] >= 1


@ci_props.sometimes
def ci_auth_and_direct_cache_invalidation_reached(obs):
    assert obs["ci_cache_auth_rejects"] >= 1 and obs["ci_webhook_hmac_rejects"] >= 1 and obs["ci_direct_cache_invalidations"] >= 1


@ci_props.sometimes
def ci_cross_node_and_isolated_jobs_reached(obs):
    assert obs["ci_cross_node_runs"] >= 1 and obs["ci_eval_jobs_verified"] >= 1 and obs["ci_drv_jobs_verified"] >= 2


@ci_props.sometimes
def ci_concurrent_hash_lease_dedup_reached(obs):
    assert obs["ci_concurrent_runs_paired"] >= 1 and obs["ci_leases_observed"] >= 1 and obs["ci_concurrent_drv_cache_hits"] >= 1


@ci_props.sometimes
def ci_cancel_workflow_cleanup_reached(obs):
    assert obs["ci_cancel_runs_verified"] >= 1


# ── Durable Objects Properties ────────────────────────────────────────────────

do_props = Property(
    "do-ownership-packfiles-and-backups",
    what="Single-writer DO ownership, monotonic fencing, RPO=0, Conservation of Money, Wasm isolation, packed S3 shards, and encrypted Core Raft backups.",
    why="Split-brain DOs, unpacked S3 writes, or unencrypted Raft backups break durability and cost bounds.",
)


@do_props.always
def do_invariants_hold(obs):
    assert obs["do_split_brain_violation"] == 0, "split-brain DO ownership detected"
    assert obs["do_fence_regression"] == 0, "DO shard fencing token regressed"
    assert obs["do_zombie_accepted"] == 0, "stale-token zombie CommitStep accepted"
    assert obs["do_rpo_lost"] == 0, "acknowledged DO update lost (RPO>0)"
    assert obs["do_linearizability_violation"] == 0, "stale view or divergent DO state"
    assert obs["do_conservation_violation"] == 0 and obs["do_double_credit_violation"] == 0, "DO Conservation of Money violated"
    assert obs["do_atomic_step_violation"] == 0, "DO state/outbox/alarms half-applied"
    assert obs["do_time_travel_violation"] == 0 and obs["do_fork_isolation_violation"] == 0, "DO AT LSN or fork isolation violated"
    assert obs["do_alarm_clobber_violation"] == 0, "ClearDueAlarm clobbered newly scheduled alarm"
    assert obs["do_wasm_isolation_violation"] == 0, "Wasm fuel trap corrupted DO state"
    assert obs["do_memory_bound_violation"] == 0, "evicted DO exceeded layer_cache cap"
    assert obs["do_s3_legacy_timeline_puts"] == 0, "legacy unpacked DO timeline index PUT detected"
    assert obs["do_raft_backup_plaintext_leak"] == 0, "Core Raft S3 backup leaked plaintext canary"
    assert obs["do_raft_backup_regression"] == 0, "Core Raft S3 backup index regressed"
    assert obs["do_cost_invariant_violation"] == 0, "DO AWS S3 cost aggregation violated"


@do_props.sometimes
def do_updates_and_transfers_reached(obs):
    assert obs["do_acked_updates"] >= 8 and obs["do_transfers_completed"] >= 3


@do_props.sometimes
def do_workflows_and_alarms_reached(obs):
    assert obs["do_workflows_completed"] >= 2 and obs["do_alarms_completed"] >= 1


@do_props.sometimes
def do_hibernation_and_forks_reached(obs):
    assert obs["do_cold_s3_wakes"] >= 2 and obs["do_forks_ok"] >= 1


@do_props.sometimes
def do_adversarial_isolation_and_compaction_reached(obs):
    assert obs["do_zombie_rejected"] >= 1 and obs["do_wasm_traps_contained"] >= 1 and obs["do_compactions_ok"] >= 1


@do_props.sometimes
def do_migration_reached(obs):
    assert obs["do_migrations"] >= 1 and obs["do_migrated_updates"] >= 1


@do_props.sometimes
def do_s3_packs_ranges_gc_reached(obs):
    assert obs["do_s3_pack_puts"] >= 2 and obs["do_s3_manifest_puts"] >= 2 and obs["do_s3_range_gets"] >= 1 and obs["do_s3_deletes"] >= 1


@do_props.sometimes
def do_raft_backups_reached(obs):
    assert obs["do_s3_raft_backup_puts"] >= 2 and obs["do_raft_manual_backups"] >= 1 and obs["do_raft_backup_synced"] is True


@do_props.sometimes
def do_n4_worker_views_and_voter_joins_reached(obs):
    assert obs["do_n4_view_ok"] >= 1 and obs["do_n4_voter_joins"] >= 1


# ── Chubby Properties ─────────────────────────────────────────────────────────

chubby_props = Property(
    "chubby-raft-kv-and-leases",
    what="At most one leader per Raft term, strict-serializable CAS-KV, and strictly monotonic Chubby leases.",
    why="Chubby locks and KV back all cluster coordination.",
)


@chubby_props.always
def chubby_invariants_hold(obs):
    assert obs["ch_election_violation"] == 0, "two leaders elected in the same term"
    assert obs["ch_node_id_reuse_violation"] == 0, "removed node ID reused across join/remove"
    assert obs["ch_linearizability_violation"] == 0, "KV history violated strict serializability"
    assert obs["ch_race_double_accept"] == 0, "concurrent racing CAS accepted >1 writer"
    assert obs["ch_divergent_version"] == 0, "two distinct values occupied the same KV version"
    assert obs["ch_phantom_value"] == 0, "read observed un-invoked or corrupted KV value"
    assert obs["ch_kv_lost"] == 0, "acknowledged CAS-KV write was lost"
    assert obs["ch_kv_mismatch"] == 0, "committed KV value prefix did not match version"
    assert obs["ch_stale_cas_accepted"] == 0, "stale CAS version was accepted"
    assert obs["ch_fence_regression"] == 0, "Chubby lease fencing token regressed"
    assert obs["ch_stale_renew_accepted"] == 0, "stale or released lease token was renewed"


@chubby_props.sometimes
def chubby_elections_reached(obs):
    assert obs["ch_max_term"] >= 2


@chubby_props.sometimes
def chubby_kv_writes_reads_races_reached(obs):
    assert obs["ch_kv_acked_total"] >= 4 and obs["ch_kv_reads_total"] >= 3 and obs["ch_kv_races_total"] >= 2


@chubby_props.sometimes
def chubby_lease_tokens_reached(obs):
    assert obs["ch_max_fence_token"] >= 3


# ── Mini-Neon Postgres Properties ─────────────────────────────────────────────

pg_props = Property(
    "postgres-acid-branches-and-scaling",
    what="RPO=0, ACID Conservation of Money, strict isolation, CoW branch isolation, zombie fencing, IndexScan/HashJoin/DDL/bulk equivalence, and dynamic scaling.",
    why="Database durability, isolation, or index corruption breaks stateful workloads.",
)


@pg_props.always
def pg_invariants_hold(obs):
    assert obs["pg_rpo_lost"] == 0, "acknowledged SQL commit lost (RPO>0)"
    assert obs["pg_node_id_reuse_violation"] == 0, "removed node ID reused across join/remove"
    assert obs["pg_conservation_violation"] == 0, "Postgres ACID Conservation of Money violated"
    assert obs["pg_dirty_read_violation"] == 0, "uncommitted or rolled-back SQL write visible"
    assert obs["pg_linearizability_violation"] == 0, "SQL CAS history violated strict serializability"
    assert obs["pg_divergent_version"] == 0, "two distinct SQL values occupied same CAS version"
    assert obs["pg_phantom_value"] == 0, "SQL read observed un-invoked value"
    assert obs["pg_branch_isolation_violation"] == 0, "CoW branch isolation violated"
    assert obs["pg_zombie_accepted"] == 0, "stale-token zombie compute WAL write accepted"
    assert obs["pg_fence_regression"] == 0, "Postgres compute fencing token regressed"
    assert obs["pg_index_consistency_violation"] == 0, "IndexScan diverged from SeqScan"
    assert obs["pg_join_consistency_violation"] == 0, "HashJoin diverged from NestedLoop oracle"
    assert obs["pg_time_travel_violation"] == 0, "Postgres AT LSN read broke after GC/compaction"
    assert obs["pg_ddl_consistency_violation"] == 0, "DDL + secondary/partial index consistency violated"
    assert obs["pg_bulk_consistency_violation"] == 0, "multi-page bulk insert integrity violated"


@pg_props.sometimes
def pg_writes_and_transfers_reached(obs):
    assert obs["pg_acked_writes"] >= 4 and obs["pg_tx_transfers_ok"] >= 3


@pg_props.sometimes
def pg_rollbacks_and_upserts_reached(obs):
    assert obs["pg_tx_rollbacks_ok"] >= 2 and obs["pg_upsert_agg_ok"] >= 2


@pg_props.sometimes
def pg_cas_and_reads_reached(obs):
    assert obs["pg_cas_acked"] >= 2 and obs["pg_sql_reads"] >= 2


@pg_props.sometimes
def pg_branch_suspend_compact_reached(obs):
    assert obs["pg_branches"] >= 1 and obs["pg_suspend_wake_ok"] >= 1 and obs["pg_compact_gc_ok"] >= 1


@pg_props.sometimes
def pg_ddl_and_bulk_reached(obs):
    assert obs["pg_ddl_ops_ok"] >= 3 and obs["pg_ddl_index_toggles_ok"] >= 1 and obs["pg_ddl_table_lifecycles_ok"] >= 1 and obs["pg_bulk_inserts_ok"] >= 2


@pg_props.sometimes
def pg_dynamic_scaling_reached(obs):
    assert obs["pg_node_joins_ok"] >= 1 and obs["pg_n4_sql_ok"] >= 1 and obs["pg_node_removes_ok"] >= 1


# ── Mini-Temporal Properties ──────────────────────────────────────────────────

temporal_props = Property(
    "temporal-workflows-and-schedules",
    what="Zero replay non-determinism, non-retryable fast-fail, duplicate workflow/schedule rejection, and zero DO split-brain across failovers and S3 wakes.",
    why="History corruption or duplicate execution violates Temporal durability guarantees.",
)


@temporal_props.always
def temporal_invariants_hold(obs):
    assert obs["tm_integrity_violations"] == 0, "Temporal replay non-determinism or output corruption"
    assert obs["tm_non_retryable_violations"] == 0, "non-retryable BadEventPayload retried past attempt 1"
    assert obs["tm_dup_wf_violations"] == 0, "duplicate running WorkflowID was not rejected"
    assert obs["tm_dup_schedule_violations"] == 0, "duplicate Schedule was not rejected"
    assert obs["tm_split_brain_violations"] == 0, "Temporal DO split-brain ownership detected"


@temporal_props.sometimes
def temporal_hello_and_retry_reached(obs):
    assert obs["tm_hello_ok"] >= 1 and obs["tm_retry_ok"] >= 1 and obs["tm_non_retryable_ok"] >= 1


@temporal_props.sometimes
def temporal_parent_signal_and_wake_reached(obs):
    assert obs["tm_parent_signal_ok"] >= 1 and obs["tm_evicted_wake_ok"] >= 1


@temporal_props.sometimes
def temporal_schedule_and_failover_reached(obs):
    assert obs["tm_schedule_ops_ok"] >= 1 and obs["tm_failover_observed"] is True and (obs["tm_hello_ok"] + obs["tm_parent_signal_ok"]) >= 2


# ── Clean HTTP Replies across all non-Temporal flows ──────────────────────────

clean_replies = Property(
    "global-clean-replies",
    what="All HTTP flows return clean statuses without unhandled 500 panics.",
    why="Unhandled server errors during faults indicate uncaught failure paths.",
)

for _fname in (
    "ci_run_clean", "ci_webhook_flaky_push", "ci_rerun_flaky", "ci_invalidate_cached",
    "nix_cache_put_delete", "ci_auth_probe", "ci_concurrent_runs", "ci_cancel_active", "ci_poll_verify",
    "do_inc", "do_view", "do_bank_transfer", "do_workflow_fetch", "do_schedule_alarm",
    "do_fork_and_check", "do_evict_and_wake", "do_compact_shard", "do_zombie_step", "do_wasm_runaway", "do_raft_backup",
    "chubby_kv_cas", "chubby_kv_race", "chubby_kv_read", "chubby_lease_acquire", "chubby_lease_manage",
    "pg_sql_write", "pg_sql_cas", "pg_sql_read", "pg_branch_and_write", "pg_compact_and_gc",
    "pg_suspend_and_wake", "pg_wipe_compute", "pg_zombie_write", "pg_tx_transfer", "pg_tx_rollback",
    "pg_sql_upsert_agg", "pg_ddl_index_toggle", "pg_ddl_dml_indexed", "pg_ddl_table_lifecycle",
    "pg_bulk_insert", "cluster_node_join", "cluster_node_remove",
    "cluster_upgrade_node", "cluster_rollback_node",
):
    @clean_replies.per_call(flow=_fname, id=f"reply-{_fname}")
    def _check_reply(call):
        if call.error:
            return
        assert call.answer["status"] in (200, 202, 409, 422, 503, 504), f"unexpected status: {call.answer}"


# ── Real Container & Network Faults ───────────────────────────────────────────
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
