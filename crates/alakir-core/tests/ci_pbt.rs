use std::collections::{BTreeMap, BTreeSet};

use alakir_core::ci::{
    CiNodeKind, CiNodeStatus, CiRunState, CiRunStatus, EvaluatedTarget, ImpureEffectSpec,
    RawDerivation, attach_impure_effects, build_ci_dag, build_effect_env,
    check_run_status_and_conclusion, format_check_external_id, parse_check_external_id,
    resolve_effect_store_path,
};
use alakir_core::types::{CasDigest, NodeId};

fn fake_hash(n: u32) -> String {
    // 32 valid nixbase32 chars (0-9a-df-np-sv-z, no e/o/t/u)
    const ALPHA: &[u8; 32] = b"0123456789abcdfghijklmnpqrsvwxyz";
    let mut s = String::with_capacity(32);
    let mut x = n as u64 ^ 0x517c_c1b7_2722_0a95;
    for _ in 0..32 {
        x = x.wrapping_mul(6364136223846793005).wrapping_add(1);
        s.push(ALPHA[((x >> 32) as usize) % 32] as char);
    }
    s
}

fn drv(id: u32, name: &str, system: &str, inputs: &[&str]) -> (String, RawDerivation, String) {
    let drv_hash = fake_hash(id * 2);
    let out_hash = fake_hash(id * 2 + 1);
    let drv_path = format!("/nix/store/{drv_hash}-{name}.drv");
    let out_path = format!("/nix/store/{out_hash}-{name}");
    let mut outputs = BTreeMap::new();
    outputs.insert("out".into(), out_path);
    (
        drv_path,
        RawDerivation {
            system: system.into(),
            input_drvs: inputs.iter().map(|s| (*s).to_string()).collect(),
            outputs,
        },
        out_hash,
    )
}

#[test]
fn maximal_shared_drv_collapses_deep_dep_tree_into_one_shared_cutpoint() {
    // Build a realistic crane-shaped graph:
    //   crate1, crate2 -> vendor -> alakir-deps -> {default, clippy, tests, canary}
    let (c1_p, c1, _) = drv(1, "cargo-src-tokio", "aarch64-linux", &[]);
    let (c2_p, c2, _) = drv(2, "cargo-src-wasmtime", "aarch64-linux", &[]);
    let (v_p, v, _) = drv(3, "vendor-cargo-deps", "aarch64-linux", &[&c1_p, &c2_p]);
    let (deps_p, deps, deps_h) = drv(4, "alakir-deps-0.1.0", "aarch64-linux", &[&v_p]);
    let (def_p, def, _) = drv(5, "alakir-0.1.0", "aarch64-linux", &[&deps_p]);
    let (clip_p, clip, _) = drv(6, "alakir-clippy", "aarch64-linux", &[&deps_p]);
    let (test_p, test, _) = drv(7, "alakir-tests", "aarch64-linux", &[&deps_p]);

    let mut drvs = BTreeMap::new();
    drvs.insert(c1_p, c1);
    drvs.insert(c2_p, c2);
    drvs.insert(v_p, v);
    drvs.insert(deps_p.clone(), deps);
    drvs.insert(def_p.clone(), def);
    drvs.insert(clip_p.clone(), clip);
    drvs.insert(test_p.clone(), test);

    let targets = vec![
        EvaluatedTarget {
            attr: "packages.aarch64-linux.default".into(),
            drv_path: def_p.clone(),
            system: "aarch64-linux".into(),
        },
        EvaluatedTarget {
            attr: "checks.aarch64-linux.clippy".into(),
            drv_path: clip_p.clone(),
            system: "aarch64-linux".into(),
        },
        EvaluatedTarget {
            attr: "checks.aarch64-linux.tests".into(),
            drv_path: test_p.clone(),
            system: "aarch64-linux".into(),
        },
    ];

    // 1. Cold cache: MUST collapse c1, c2, vendor into ONLY ONE shared cutpoint (`alakir-deps`),
    //    so total nodes = 4 (1 shared dep + 3 targets), NOT 7!
    let dag = build_ci_dag(&targets, &drvs, &BTreeSet::new(), false);
    assert_eq!(
        dag.len(),
        4,
        "expected 1 shared cutpoint + 3 targets: {dag:?}"
    );
    let shared: Vec<_> = dag
        .values()
        .filter(|n| {
            matches!(
                n.kind,
                CiNodeKind::PureNix {
                    is_shared_dep: true,
                    ..
                }
            )
        })
        .collect();
    assert_eq!(shared.len(), 1);
    assert_eq!(shared[0].label, "deps:alakir-deps-0.1.0");
    assert!(shared[0].deps.is_empty());

    // All 3 targets depend ONLY on the shared `alakir-deps` node.
    for n in dag.values() {
        if n.id != shared[0].id {
            assert_eq!(n.deps, vec![shared[0].id.clone()]);
        }
    }

    // 2. Warm cache for `alakir-deps`: shared dep is pruned, all 3 targets are immediately runnable in parallel!
    let mut warm = BTreeSet::new();
    warm.insert(deps_h);
    let dag_warm = build_ci_dag(&targets, &drvs, &warm, false);
    assert_eq!(dag_warm.len(), 3);
    for n in dag_warm.values() {
        assert!(n.deps.is_empty());
        assert_eq!(n.status, CiNodeStatus::Queued);
    }
}

#[test]
fn full_cache_hit_passes_immediately_and_invalidation_requeues_flaky_nodes() {
    let (deps_p, deps, deps_h) = drv(10, "deps", "x86_64-linux", &[]);
    let (t1_p, t1, t1_h) = drv(11, "flaky-test", "x86_64-linux", &[&deps_p]);
    let (t2_p, t2, t2_h) = drv(12, "clean-test", "x86_64-linux", &[&deps_p]);

    let mut drvs = BTreeMap::new();
    drvs.insert(deps_p.clone(), deps);
    drvs.insert(t1_p.clone(), t1);
    drvs.insert(t2_p.clone(), t2);

    let targets = vec![
        EvaluatedTarget {
            attr: "checks.x86_64-linux.flaky".into(),
            drv_path: t1_p.clone(),
            system: "x86_64-linux".into(),
        },
        EvaluatedTarget {
            attr: "checks.x86_64-linux.clean".into(),
            drv_path: t2_p.clone(),
            system: "x86_64-linux".into(),
        },
    ];

    // 1. Everything cached -> immediate Passed with 0 runnable nodes!
    let cached = BTreeSet::from([deps_h.clone(), t1_h.clone(), t2_h.clone()]);
    let dag = build_ci_dag(&targets, &drvs, &cached, false);
    let mut run = CiRunState::new(
        "run-1".into(),
        "kinoko-sh/kinoko-dst".into(),
        "github:kinoko-sh/kinoko-dst/abc".into(),
        vec![],
        Some("abc".into()),
        Some("main".into()),
        "manual".into(),
        false,
        1_000,
    );
    run.apply_eval_result(dag, None, 1_100);
    assert_eq!(run.status, CiRunStatus::Passed);
    assert!(run.runnable_nodes().is_empty());
    assert!(run.nodes.values().all(|n| n.status == CiNodeStatus::Cached));

    // 2. Explicit invalidation of flaky node forces rebuild and returns its exact store hash!
    let flaky_id = run
        .nodes
        .values()
        .find(|n| n.label == "checks.x86_64-linux.flaky")
        .unwrap()
        .id
        .clone();
    let invalidated_hashes = run.invalidate_and_retry(std::slice::from_ref(&flaky_id), false);
    assert_eq!(invalidated_hashes, vec![t1_h]);
    assert_eq!(run.status, CiRunStatus::Running);
    assert_eq!(run.runnable_nodes().len(), 1);
    assert_eq!(run.runnable_nodes()[0].id, flaky_id);
    assert!(run.nodes[&flaky_id].force_rebuild);

    // 3. Simulate flaky failure -> run becomes Failed, then default retry re-queues ONLY the failed node!
    assert!(run.claim_node(&flaky_id, NodeId(2), 2_000));
    let digest = CasDigest(format!("sha256:{}", "a".repeat(64)));
    assert!(run.complete_node(
        &flaky_id,
        false,
        Some(digest),
        Some("flaky timeout".into()),
        2_500
    ));
    assert_eq!(run.status, CiRunStatus::Failed);
    let retry_hashes = run.invalidate_and_retry(&[], false);
    assert_eq!(retry_hashes.len(), 1);
    assert_eq!(run.status, CiRunStatus::Running);
    assert!(run.claim_node(&flaky_id, NodeId(2), 3_000));
    assert!(run.complete_node(&flaky_id, true, None, None, 3_500));
    assert_eq!(run.status, CiRunStatus::Passed);
}

#[test]
fn pbt_random_dags_never_deadlock_and_preserve_dependency_order() {
    let mut rng = 0xdead_beef_cafe_babeu64;
    let mut next = || {
        rng = rng.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = rng;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    };

    for seed in 0..200u32 {
        let n_drvs = 3 + (next() % 12) as u32;
        let mut drv_paths: Vec<String> = Vec::new();
        let mut drvs = BTreeMap::new();
        let mut cached = BTreeSet::new();

        for i in 0..n_drvs {
            let mut inputs = Vec::new();
            for prev in &drv_paths {
                if (next() % 3) == 0 {
                    inputs.push(prev.as_str());
                }
            }
            let (p, d, h) = drv(seed * 100 + i, &format!("pkg-{i}"), "x86_64-linux", &inputs);
            if (next() % 4) == 0 {
                cached.insert(h);
            }
            drv_paths.push(p.clone());
            drvs.insert(p, d);
        }

        // Pick 1..=4 top targets from the upper half of the DAG.
        let n_targets = 1 + (next() % 4) as usize;
        let mut targets = Vec::new();
        for t in 0..n_targets {
            let idx = (next() as usize) % drv_paths.len();
            targets.push(EvaluatedTarget {
                attr: format!("checks.x86_64-linux.t{t}"),
                drv_path: drv_paths[idx].clone(),
                system: "x86_64-linux".into(),
            });
        }

        let no_cache = (next() % 5) == 0;
        let dag = build_ci_dag(&targets, &drvs, &cached, no_cache);
        let mut run = CiRunState::new(
            format!("run-{seed}"),
            "org/repo".into(),
            "github:org/repo/deadbeef".into(),
            vec![],
            None,
            None,
            "push".into(),
            no_cache,
            1_000,
        );
        run.apply_eval_result(dag, None, 1_010);

        let mut steps = 0;
        let mut now = 2_000;
        while !run.status.is_terminal() {
            steps += 1;
            assert!(
                steps < 500,
                "seed {seed}: CI DAG deadlocked: {:?}",
                run.nodes
            );
            let runnable: Vec<String> = run.runnable_nodes().iter().map(|n| n.id.clone()).collect();
            assert!(
                !runnable.is_empty(),
                "seed {seed}: non-terminal run has 0 runnable nodes: {:?}",
                run.nodes
            );
            for nid in runnable {
                // Every prerequisite MUST already be Cached or Passed!
                for dep in &run.nodes[&nid].deps {
                    assert!(
                        run.nodes[dep].status.is_success(),
                        "seed {seed}: node {nid} became runnable before dep {dep} succeeded"
                    );
                }
                assert!(run.claim_node(&nid, NodeId(1), now));
                let ok = (next() % 5) != 0; // 20% random node failure rate
                assert!(run.complete_node(&nid, ok, None, (!ok).then(|| "boom".into()), now + 50));
                now += 100;
            }
        }

        // If the run failed, invalidating failed nodes and retrying with ok=true MUST converge to Passed!
        if run.status == CiRunStatus::Failed {
            let _ = run.invalidate_and_retry(&[], false);
            assert_eq!(run.status, CiRunStatus::Running);
            let mut retry_steps = 0;
            while !run.status.is_terminal() {
                retry_steps += 1;
                assert!(retry_steps < 500, "seed {seed}: retry deadlocked");
                let runnable: Vec<String> =
                    run.runnable_nodes().iter().map(|n| n.id.clone()).collect();
                assert!(!runnable.is_empty());
                for nid in runnable {
                    assert!(run.claim_node(&nid, NodeId(1), now));
                    assert!(run.complete_node(&nid, true, None, None, now + 50));
                    now += 100;
                }
            }
            assert_eq!(run.status, CiRunStatus::Passed);
        }
    }
}

#[test]
fn impure_effects_respect_ref_filters_wait_for_pure_deps_inject_env_and_never_cache() {
    let (pkg_p, pkg_d, pkg_h) = drv(1, "app-bin", "x86_64-linux", &[]);
    let (chk_p, chk_d, chk_h) = drv(2, "unit-tests", "x86_64-linux", &[]);
    let mut drvs = BTreeMap::new();
    drvs.insert(pkg_p.clone(), pkg_d);
    drvs.insert(chk_p.clone(), chk_d);
    let targets = vec![
        EvaluatedTarget {
            attr: "packages.x86_64-linux.default".into(),
            drv_path: pkg_p.clone(),
            system: "x86_64-linux".into(),
        },
        EvaluatedTarget {
            attr: "checks.x86_64-linux.tests".into(),
            drv_path: chk_p.clone(),
            system: "x86_64-linux".into(),
        },
    ];
    let mut cached = BTreeSet::new();
    cached.insert(pkg_h);
    cached.insert(chk_h);

    let effect = ImpureEffectSpec {
        name: "deploy-prod".into(),
        only_ref: Some("refs/heads/main".into()),
        needs: vec![],
        store_path: "packages.x86_64-linux.default".into(),
        exec: vec!["bin/deploy".into()],
        env: BTreeMap::from([("ENV_NAME".into(), "prod".into())]),
        secret_env: BTreeMap::from([("AWS_KEY".into(), "deploy/aws".into())]),
        placement: BTreeMap::new(),
        system: "x86_64-linux".into(),
    };

    // 1. PR ref -> effect filtered out; run passes immediately on 100% cache hit.
    let mut pr_dag = build_ci_dag(&targets, &drvs, &cached, false);
    attach_impure_effects(
        &mut pr_dag,
        std::slice::from_ref(&effect),
        Some("refs/pull/42/head"),
    );
    assert!(!pr_dag.contains_key("effect:deploy-prod"));

    // 2. Main ref -> effect attaches as `Queued` (NEVER cached!) and is immediately runnable
    //    because all pure prerequisites are `Cached`.
    let mut main_dag = build_ci_dag(&targets, &drvs, &cached, false);
    attach_impure_effects(&mut main_dag, &[effect], Some("refs/heads/main"));
    assert_eq!(main_dag["effect:deploy-prod"].status, CiNodeStatus::Queued);
    assert!(main_dag["effect:deploy-prod"].kind.is_impure());
    assert_eq!(main_dag["effect:deploy-prod"].deps.len(), 2);

    let mut run = CiRunState::new(
        "run-1".into(),
        "kinoko-sh/kinoko-dst".into(),
        "github:kinoko-sh/kinoko-dst/deadbeef".into(),
        vec![],
        Some("deadbeef".into()),
        Some("refs/heads/main".into()),
        "github:push".into(),
        false,
        1_000,
    );
    run.apply_eval_result(main_dag, None, 1_010);
    assert_eq!(run.status, CiRunStatus::Running);
    let runnable = run.runnable_nodes();
    assert_eq!(runnable.len(), 1);
    assert_eq!(runnable[0].id, "effect:deploy-prod");

    // 3. Verify store_path resolution & ALAKIR_CI_OUT_* env injection.
    let resolved = resolve_effect_store_path(&run, "packages.x86_64-linux.default").unwrap();
    assert!(resolved.starts_with("/nix/store/") && resolved.ends_with("-app-bin"));
    let env = build_effect_env(&run, &run.nodes["effect:deploy-prod"]);
    assert_eq!(env["ALAKIR_CI_REPO"], "kinoko-sh/kinoko-dst");
    assert_eq!(env["ALAKIR_CI_REV"], "deadbeef");
    assert_eq!(env["ALAKIR_CI_OUT_DEFAULT"], resolved);
    assert_eq!(env["ALAKIR_CI_OUT_PACKAGES_X86_64_LINUX_DEFAULT"], resolved);
    assert_eq!(env["ENV_NAME"], "prod");

    // 4. Verify external_id & Check Run status mapping round-trip.
    let ext = format_check_external_id(&run.run_id, "effect:deploy-prod");
    assert_eq!(
        parse_check_external_id(&ext),
        Some(("run-1", "effect:deploy-prod"))
    );
    assert_eq!(
        check_run_status_and_conclusion(CiNodeStatus::Cached),
        ("completed", Some("success"))
    );
    assert_eq!(
        check_run_status_and_conclusion(CiNodeStatus::Failed),
        ("completed", Some("failure"))
    );

    // 5. Invalidating a pure dep transitively resets the downstream effect without emitting
    //    any cache hash for the effect itself.
    let tests_id = run
        .nodes
        .values()
        .find(|n| n.label == "checks.x86_64-linux.tests")
        .unwrap()
        .id
        .clone();
    assert!(run.claim_node("effect:deploy-prod", NodeId(1), 2_000));
    assert!(run.complete_node("effect:deploy-prod", true, None, None, 2_500));
    assert_eq!(run.status, CiRunStatus::Passed);

    let hashes = run.invalidate_and_retry(std::slice::from_ref(&tests_id), false);
    assert_eq!(hashes.len(), 1, "only pure target emits a cache hash");
    assert_eq!(run.nodes[&tests_id].status, CiNodeStatus::Queued);
    assert_eq!(run.nodes["effect:deploy-prod"].status, CiNodeStatus::Queued);
}
