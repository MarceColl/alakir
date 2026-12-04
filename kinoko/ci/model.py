"""3-voter Alakir First-Class Nix DAG CI + Signed Nix Binary Cache + GitHub App Kinoko DST model.

Verifies PROPERTIES.md §10 CI & Nix Cache invariants under real container kills,
SIGSTOP pauses, network partitions, S3 cuts, and latency.
"""
import json
import time
import urllib.error
import urllib.request

from kinoko import Property, config, domain, fault, flow, quiet, resource, setup

config(
    container="client",
    ready_deadline_s=120,
    observe_ms=250,
    settle_s=25,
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
    r = _req("GET", "/observe", timeout=12.0)
    assert r["status"] == 200 and isinstance(r["json"], dict), f"bad /observe: {r}"
    return r["json"]


@obs.dimension
def phase(obs):
    return obs["phase"]


@quiet
def ci_settled():
    try:
        r = _req("GET", "/observe", timeout=12.0)
    except Exception:
        return False
    return (
        r["status"] == 200
        and isinstance(r["json"], dict)
        and r["json"].get("converged") is True
    )


# ── Flows ─────────────────────────────────────────────────────────────────────

@flow(
    when=lambda obs: obs["tracked_runs"] < 10,
    rev=domain.of("rev-clean-1", "rev-clean-2"),
    ref=domain.of("refs/heads/main", "refs/pull/7/head"),
    node=domain.of(0, 1, 2),
)
def ci_run_clean(rev, ref, node):
    return _req("POST", f"/action/run_clean?rev={rev}&ref={ref}&node={node}")


@flow(
    when=lambda obs: obs["tracked_runs"] < 10,
    rev=domain.of("rev-flaky-1", "rev-flaky-2"),
    node=domain.of(0, 1, 2),
)
def ci_webhook_flaky_push(rev, node):
    return _req("POST", f"/action/webhook_push?rev={rev}&ref=refs/heads/main&node={node}")


@flow(
    when=lambda obs: obs["flaky_runs_failed"] >= 1,
    mode=domain.of("webhook", "api"),
    node=domain.of(0, 1, 2),
)
def ci_rerun_flaky(mode, node):
    return _req("POST", f"/action/rerun_flaky?mode={mode}&node={node}")


@flow(
    when=lambda obs: obs["cold_runs_passed"] >= 1 and obs["cached_invalidations_ok"] < 3,
    node=domain.of(0, 1, 2),
)
def ci_invalidate_cached(node):
    return _req("POST", f"/action/invalidate_cached?node={node}")


@flow(
    n1=domain.of(0, 1, 2),
    offset=domain.of(1, 2),
)
def nix_cache_put_delete(n1, offset):
    n2 = (n1 + offset) % 3
    return _req("POST", f"/action/cache_put_delete?n1={n1}&n2={n2}")


@flow(node=domain.of(0, 1, 2))
def adversarial_auth_probe(node):
    return _req("POST", f"/action/auth_probe?node={node}")


@flow(
    when=lambda obs: obs["tracked_runs"] < 12 and obs["concurrent_runs_paired"] < 2,
    rev=domain.of("rev-overlap-1", "rev-overlap-2"),
    n1=domain.of(0, 1, 2),
    offset=domain.of(1, 2),
)
def ci_concurrent_runs(rev, n1, offset):
    n2 = (n1 + offset) % 3
    return _req("POST", f"/action/run_concurrent?rev={rev}&n1={n1}&n2={n2}")


@flow(
    when=lambda obs: obs["tracked_runs"] < 12 and obs["cancel_runs_verified"] < 2,
    node=domain.of(0, 1, 2),
)
def ci_cancel_active(node):
    return _req("POST", f"/action/cancel_active?node={node}")


@flow(
    when=lambda obs: obs["tracked_runs"] >= 1,
    node=domain.of(0, 1, 2),
)
def poll_verify(node):
    return _req("POST", f"/action/poll_verify?node={node}")


# ── Properties (Safety, Liveness, Reachability) ───────────────────────────────

nix_cache_security = Property(
    "nix-cache-auth-and-signing",
    what="Private /nix-cache enforces auth, shares one deterministic Ed25519 key across nodes, signs every .narinfo, and invalidates consistently.",
    why="Unauthenticated leaks expose private repo closures; stale .narinfo entries keep flaky tests stuck forever.",
)


@nix_cache_security.always
def auth_and_signing_hold(obs):
    assert obs["nix_cache_auth_violation"] == 0, "unauthenticated /nix-cache access succeeded"
    assert obs["pubkey_mismatch_violation"] == 0, "nodes disagreed on Ed25519 signing pubkey"
    assert obs["narinfo_sig_violation"] == 0, "served .narinfo missing alakir-1 Ed25519 signature"
    assert obs["stale_narinfo_violation"] == 0, "node served stale .narinfo after DELETE"


@nix_cache_security.sometimes
def adversarial_auth_probes_reached(obs):
    assert obs["cache_auth_rejects"] >= 1 and obs["webhook_hmac_rejects"] >= 1


@nix_cache_security.sometimes
def direct_cache_invalidation_reached(obs):
    assert obs["direct_cache_invalidations"] >= 1


dag_correctness = Property(
    "ci-dag-safety-and-cache",
    what="Pure Nix DAG preserves topological order, never caches failed checks, recovers flaky checks via invalidation, and hits 100% cache on repeats.",
    why="Out-of-order execution or cached failures corrupt CI verdicts and break developer trust.",
)


@dag_correctness.always
def dag_invariants_hold(obs):
    assert obs["failed_cached_violation"] == 0, "failed pure check output hash found in /nix-cache"
    assert obs["topo_violation"] == 0, "DAG node ran or passed before all prerequisites succeeded"
    assert obs["run_lost_violation"] == 0, "acknowledged CI run disappeared (RPO>0)"
    assert obs["cas_log_violation"] == 0, "CAS build log missing or empty for committed digest"
    assert obs["cost_violation"] == 0, "AWS S3 cost tracker invariant violated"
    assert obs["postgres_bucket_violation"] == 0, "DO shard S3 ops mis-bucketed under postgres"
    assert obs["run_lease_violation"] == 0, "deprecated ci/run/* lease appeared in Core Raft"
    assert obs["ci_job_isolation_violation"] == 0, "CI eval/build JobRun violated isolation/capability spec"


@dag_correctness.sometimes
def cold_build_and_cas_logs_reached(obs):
    assert obs["cold_runs_passed"] >= 1 and obs["cas_logs_verified"] >= 2


@dag_correctness.sometimes
def warm_cache_hit_reached(obs):
    assert obs["warm_cache_hits"] >= 1


@dag_correctness.sometimes
def flaky_invalidation_recovery_reached(obs):
    assert obs["flaky_runs_failed"] >= 1 and obs["flaky_invalidations_recovered"] >= 1


@dag_correctness.sometimes
def cached_node_invalidation_reached(obs):
    assert obs["cached_invalidations_ok"] >= 1


impure_cd_effects = Property(
    "ci-impure-effects-isolation",
    what="Impure post-build CD effects never cache, respect only_ref, never run after a pure failure, and inject ALAKIR_CI_OUT_* + encrypted secret_env into Alakir JobRuns.",
    why="Deploying broken builds or skipping deploys due to pure caching breaks continuous delivery.",
)


@impure_cd_effects.always
def effect_invariants_hold(obs):
    assert obs["effect_after_fail_violation"] == 0, "impure effect executed despite failed pure dep"
    assert obs["effect_invariant_violation"] == 0, "impure effect cached, leaked onto PR ref, or bad JobRun env/secret_env"


@impure_cd_effects.sometimes
def effect_execution_and_pr_filter_reached(obs):
    assert obs["impure_effects_succeeded"] >= 1 and obs["pr_ref_filtered_ok"] >= 1


github_integration = Property(
    "ci-github-app-security",
    what="GitHub webhook enforces constant-time HMAC-SHA256, mints valid RS256 App JWTs from encrypted secrets, syncs Check Runs, and routes Re-run webhooks to invalidate_and_retry.",
    why="Forged webhooks allow arbitrary cluster execution; broken Check Runs hide CI status on PRs.",
)


@github_integration.always
def github_security_holds(obs):
    assert obs["bad_webhook_accepted"] == 0, "forged/unsigned GitHub webhook accepted"
    assert obs["jwt_invalid_violation"] == 0, "minted GitHub App RS256 JWT failed structural check"


@github_integration.sometimes
def webhooks_and_check_runs_reached(obs):
    assert obs["webhook_runs_started"] >= 1 and obs["gh_tokens_minted"] >= 1 and obs["check_runs_reported"] >= 2


@github_integration.sometimes
def webhook_rerun_reached(obs):
    assert obs["webhook_reruns_triggered"] >= 1


cluster_liveness = Property(
    "ci-cluster-convergence",
    what="All 3 nodes converge after faults with system labels, unified pubkey, cross-node forwarding, S3 cost tracking, and terminal CI runs.",
    why="Crashed coordinators or workers must never strand CI runs permanently in Evaluating/Running.",
)


@cluster_liveness.eventually
def cluster_converges(obs):
    assert obs["converged"] is True, f"cluster did not converge: {obs}"
    assert obs["active_ci_leases"] == 0, f"leaked ci/drv/* Chubby leases after convergence: {obs}"


@cluster_liveness.sometimes
def cross_node_and_costs_reached(obs):
    assert obs["cross_node_ci_runs"] >= 1 and obs["costs_tracked"] is True


@cluster_liveness.sometimes
def idle_zero_s3_gets_and_leases_reached(obs):
    assert obs["idle_zero_gets_verified"] >= 1 and obs["ci_leases_observed"] >= 1


@cluster_liveness.sometimes
def isolated_ci_jobs_reached(obs):
    assert obs["ci_eval_jobs_verified"] >= 1 and obs["ci_drv_jobs_verified"] >= 2


@cluster_liveness.sometimes
def concurrent_hash_lease_dedup_reached(obs):
    assert obs["concurrent_runs_paired"] >= 1 and obs["ci_leases_observed"] >= 1 and obs["concurrent_drv_cache_hits"] >= 1


@cluster_liveness.sometimes
def cancel_workflow_cleanup_reached(obs):
    assert obs["cancel_runs_verified"] >= 1


clean_replies = Property(
    "ci-clean-replies",
    what="All CI flows return clean HTTP statuses without unhandled 500 panics.",
    why="Unhandled internal errors during failover indicate broken error handling.",
)

for _fname in (
    "ci_run_clean",
    "ci_webhook_flaky_push",
    "ci_rerun_flaky",
    "ci_invalidate_cached",
    "ci_concurrent_runs",
    "ci_cancel_active",
    "nix_cache_put_delete",
    "adversarial_auth_probe",
    "poll_verify",
):
    @clean_replies.per_call(flow=_fname, id=f"reply-{_fname}")
    def _check_reply(call):
        if call.error:
            return
        assert call.answer["status"] in (200, 202, 409, 503, 504), f"unexpected status: {call.answer}"


# ── Real Container & Network Faults ───────────────────────────────────────────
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
