//! End-to-end tests of the Elm-Wasm Durable Object runtime (`WasmActorEngine` + `DoRuntime`
//! + `DoShardManager`) running the real compiled `alakir_do_actors.wasm` bundle!

use std::collections::BTreeMap;
use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use alakir::cas::CasStore;
use alakir::do_runtime::{
    DoClusterBridge, DoExecError, DoRouteError, DoRuntime, WasmActorEngine, WasmExecError,
};
use alakir::do_shard::{DoShardManager, DoShardProposalResult};
use alakir::peer::PeerTransport;
use alakir::pg_archive::ArchiveTarget;
use alakir::runtime::BoxFuture;
use alakir::tls::{ClusterCa, build_mtls_client_config, build_mtls_server_config};
use alakir_core::do_shard::{
    ObjectKey, ShardCmd, ShardOutcome, initial_shard_ranges, shard_for_key,
};
use alakir_core::safekeeper::Lsn;
use alakir_core::types::{
    BlobRef, CasDigest, DoClassSpec, DoShardSpec, NodeId, ShardId, WorkerName, WorkerSpec,
};
use alakir_sdk::{EffectOutput, HttpRequest};
use tokio::sync::{Mutex, mpsc, watch};

fn load_actors_wasm() -> Vec<u8> {
    if let Ok(explicit) = std::env::var("ALAKIR_DO_ACTORS_WASM") {
        return std::fs::read(&explicit).expect("read ALAKIR_DO_ACTORS_WASM");
    }
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let workspace_root = manifest_dir.parent().unwrap().parent().unwrap();
    let wasm_path =
        workspace_root.join("target/wasm32-unknown-unknown/release/alakir_do_actors.wasm");
    if !wasm_path.is_file() {
        let status = std::process::Command::new("cargo")
            .args([
                "build",
                "-p",
                "alakir-do-actors",
                "--target",
                "wasm32-unknown-unknown",
                "--release",
            ])
            .current_dir(workspace_root)
            .status()
            .expect("spawn cargo build wasm32");
        assert!(status.success(), "building alakir-do-actors wasm failed");
    }
    std::fs::read(&wasm_path).expect("read compiled alakir_do_actors.wasm")
}

struct LocalTestBridge {
    node_id: NodeId,
    worker: WorkerSpec,
    shards_spec: BTreeMap<ShardId, DoShardSpec>,
    mgr: Arc<Mutex<DoShardManager>>,
    cas: Arc<CasStore>,
    transport: Arc<PeerTransport>,
    slow_fetch_calls: Arc<AtomicUsize>,
    detached_fetch_calls: Arc<AtomicUsize>,
}

impl DoClusterBridge for LocalTestBridge {
    fn node_id(&self) -> NodeId {
        self.node_id
    }

    fn get_worker(&self, name: &WorkerName) -> Option<(u64, WorkerSpec)> {
        if *name == self.worker.name {
            Some((1, self.worker.clone()))
        } else {
            None
        }
    }

    fn shard_for(&self, key: &ObjectKey) -> Option<ShardId> {
        shard_for_key(&self.shards_spec, key)
    }

    fn propose<'a>(
        &'a self,
        shard: ShardId,
        cmd: ShardCmd,
    ) -> BoxFuture<'a, Result<ShardOutcome, DoRouteError>> {
        Box::pin(async move {
            let rx = {
                let mut guard = self.mgr.lock().await;
                guard.propose(shard, cmd, &self.transport)
            };
            match rx {
                Ok(rx) => match rx.await {
                    Ok(DoShardProposalResult::Applied(out)) => Ok(out),
                    Ok(DoShardProposalResult::NotLeader { leader_id }) => {
                        Err(DoRouteError::NotLeader {
                            shard,
                            leader_hint: leader_id,
                        })
                    }
                    Ok(DoShardProposalResult::Error(e)) => Err(DoRouteError::Unavailable(e)),
                    Err(_) => Err(DoRouteError::Unavailable("proposal canceled".into())),
                },
                Err(DoShardProposalResult::NotLeader { leader_id }) => {
                    Err(DoRouteError::NotLeader {
                        shard,
                        leader_hint: leader_id,
                    })
                }
                Err(DoShardProposalResult::Error(e)) => Err(DoRouteError::Unavailable(e)),
                Err(DoShardProposalResult::Applied(out)) => Ok(out),
            }
        })
    }

    fn read_state<'a>(
        &'a self,
        shard: ShardId,
        key: &'a ObjectKey,
        lsn: Option<Lsn>,
    ) -> BoxFuture<'a, io::Result<(Lsn, Vec<u8>)>> {
        Box::pin(async move { DoShardManager::read_state(&self.mgr, shard, key, lsn).await })
    }

    fn fetch_s3_lsn<'a>(
        &'a self,
        shard: ShardId,
        key: &'a ObjectKey,
    ) -> BoxFuture<'a, io::Result<Option<Lsn>>> {
        Box::pin(async move { DoShardManager::fetch_s3_lsn(&self.mgr, shard, key).await })
    }

    fn flush_object<'a>(
        &'a self,
        shard: ShardId,
        key: &'a ObjectKey,
    ) -> BoxFuture<'a, io::Result<Lsn>> {
        Box::pin(async move { DoShardManager::flush_object_to_s3(&self.mgr, shard, key).await })
    }

    fn evict_local_timeline<'a>(
        &'a self,
        shard: ShardId,
        key: &'a ObjectKey,
    ) -> BoxFuture<'a, bool> {
        Box::pin(async move { self.mgr.lock().await.evict_local_timeline(shard, key) })
    }

    fn delete_object_timeline<'a>(
        &'a self,
        shard: ShardId,
        key: &'a ObjectKey,
    ) -> BoxFuture<'a, io::Result<()>> {
        Box::pin(async move { DoShardManager::delete_object_timeline(&self.mgr, shard, key).await })
    }

    fn enqueue_remote<'a>(
        &'a self,
        _target_shard: ShardId,
        _target_key: ObjectKey,
        _dedup: (ObjectKey, u64),
        _payload: BlobRef,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async { Err("all shards local in single-node test".into()) })
    }

    fn cas_get<'a>(&'a self, digest: &'a CasDigest) -> BoxFuture<'a, io::Result<Vec<u8>>> {
        Box::pin(async move { self.cas.get(digest).await })
    }

    fn cas_put<'a>(&'a self, bytes: Vec<u8>) -> BoxFuture<'a, io::Result<CasDigest>> {
        Box::pin(async move { self.cas.put(&bytes).await })
    }

    fn exec_http_fetch<'a>(
        &'a self,
        _worker: WorkerName,
        _method: String,
        url: String,
        _headers: BTreeMap<String, String>,
        _body: Vec<u8>,
        _timeout_ms: Option<u64>,
    ) -> BoxFuture<'a, EffectOutput> {
        let slow_calls = self.slow_fetch_calls.clone();
        let detached_calls = self.detached_fetch_calls.clone();
        Box::pin(async move {
            if url.contains("/slow") {
                slow_calls.fetch_add(1, Ordering::SeqCst);
                // Sleep > 750ms retry cooldown to prove `EffectFlight::Running` never duplicate-fires!
                tokio::time::sleep(Duration::from_millis(1_100)).await;
            } else if url.contains("/detached") {
                detached_calls.fetch_add(1, Ordering::SeqCst);
            }
            EffectOutput::Http {
                status: 200,
                headers: BTreeMap::new(),
                body: format!("fetched:{url}").into_bytes(),
            }
        })
    }

    fn exec_query_db<'a>(
        &'a self,
        db: String,
        _branch: Option<String>,
        sql: String,
        params: Vec<alakir_sdk::SqlParam>,
    ) -> BoxFuture<'a, EffectOutput> {
        Box::pin(async move {
            let bound = alakir::neon_compute::substitute_typed_sql_params(&sql, &params);
            EffectOutput::DbRows {
                columns: vec!["word".into(), "gloss".into()],
                rows: vec![vec![Some(db), Some(bound)]],
            }
        })
    }
}

#[tokio::test]
async fn test_elm_wasm_actors_updates_views_effects_alarms_cross_shard_and_fuel_isolation() {
    let wasm_bytes = load_actors_wasm();
    let tmp = std::env::temp_dir().join(format!("alakir-do-rt-test-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp);
    std::fs::create_dir_all(&tmp).unwrap();

    let node_id = NodeId(1);
    let mut shards_spec = BTreeMap::new();
    for (sid, start_hash, end_hash) in initial_shard_ranges(4) {
        shards_spec.insert(
            sid,
            DoShardSpec {
                id: sid,
                start_hash,
                end_hash,
                members: vec![node_id],
            },
        );
    }

    let ca = ClusterCa::generate().unwrap();
    let cert = ca.issue_node_cert(node_id).unwrap();
    let (in_tx, _in_rx) = mpsc::channel(16);
    let (sd_tx, sd_rx) = watch::channel(false);
    let (transport, _) = PeerTransport::bind(
        "127.0.0.1:0",
        build_mtls_server_config(&ca.cert_pem, &cert).unwrap(),
        build_mtls_client_config(&ca.cert_pem, &cert).unwrap(),
        in_tx,
        sd_rx,
    )
    .await
    .unwrap();
    let transport = Arc::new(transport);

    let mut mgr = DoShardManager::new(node_id, tmp.join("n1"));
    let s3_root = tmp.join("s3");
    mgr.reconcile_shards(&shards_spec, |sid| {
        ArchiveTarget::file(s3_root.join(format!("shard-{}", sid.0)))
    });
    // Single-node shards elect themselves leader on tick!
    for _ in 0..40 {
        mgr.tick_all(&transport);
    }
    for sid in shards_spec.keys() {
        assert!(mgr.is_shard_leader(*sid));
    }
    let mgr = Arc::new(Mutex::new(mgr));

    let cas = Arc::new(CasStore::new(
        ArchiveTarget::file(tmp.join("cas-s3")),
        tmp.join("cas-cache"),
        64 * 1024 * 1024,
    ));
    let wasm_len = wasm_bytes.len() as u64;
    let wasm_digest = cas.put(&wasm_bytes).await.unwrap();

    // Seed a static asset `/index.html` + manifest JSON into CAS for `Cmd::ReadAsset`.
    let html_digest = cas.put(b"<h1>Alakir Edge</h1>").await.unwrap();
    let manifest_json = serde_json::json!({
        "/index.html": {
            "digest": html_digest.0,
            "content_type": "text/html; charset=utf-8"
        }
    });
    let assets_digest = cas
        .put(&serde_json::to_vec(&manifest_json).unwrap())
        .await
        .unwrap();

    let mut env = BTreeMap::new();
    env.insert("APP_SECRET".into(), "s3cr3t-v1".into());
    let worker = WorkerSpec {
        name: WorkerName("demo".into()),
        wasm_digest: wasm_digest.clone(),
        wasm_len,
        assets_digest: Some(assets_digest),
        routes: Vec::new(),
        do_classes: vec![
            DoClassSpec {
                name: "Workflow".into(),
                idle_hibernate_ms: 5_000,
                max_fuel: 2_000_000, // bounded fuel so /runaway traps quickly!
                max_memory_mb: 16,
                workflow: true,
            },
            DoClassSpec::new("BankAccount"),
        ],
        env,
        secret_env: BTreeMap::new(),
        required_secrets: Vec::new(),
        databases: Vec::new(),
        max_fuel: None,
        max_memory_mb: None,
        reply_timeout_ms: None,
        capabilities: None,
    };

    let slow_fetch_calls = Arc::new(AtomicUsize::new(0));
    let detached_fetch_calls = Arc::new(AtomicUsize::new(0));
    let cas_verify = cas.clone();
    let bridge = Arc::new(LocalTestBridge {
        node_id,
        worker,
        shards_spec: shards_spec.clone(),
        mgr: mgr.clone(),
        cas,
        transport: transport.clone(),
        slow_fetch_calls: slow_fetch_calls.clone(),
        detached_fetch_calls: detached_fetch_calls.clone(),
    });
    let wasm_engine = Arc::new(WasmActorEngine::new().unwrap());
    let compiled = wasm_engine
        .get_or_compile(&wasm_digest, &wasm_bytes)
        .unwrap();
    assert_eq!(
        compiled.abi_version, 1,
        "alakir_do_actors must negotiate ABI v1 (CBOR)"
    );
    let rt = Arc::new(DoRuntime::new(wasm_engine, bridge));

    // 1. Stateless EdgeWorker (zero Raft writes).
    let edge_resp = rt
        .handle_stateless_worker(&WorkerName("demo".into()), HttpRequest::get(1, "/hello"))
        .await
        .unwrap();
    assert_eq!(edge_resp.status, 200);
    let edge_json: serde_json::Value = serde_json::from_slice(&edge_resp.body).unwrap();
    assert_eq!(edge_json["path"], "/hello");

    // 2. Workflow 1-RTT HTTP updates + lock-free `view` + `AT LSN` time-travel!
    let wf_key = ObjectKey::new("demo", "Workflow", "wf-1");
    let (lsn1, r1) = rt
        .handle_http_update(
            &wf_key,
            HttpRequest::post(0, "/inc", br#"{"seq":101}"#),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
    assert_eq!(lsn1, 1);
    assert_eq!(r1.status, 200);

    let (lsn2, _) = rt
        .handle_http_update(
            &wf_key,
            HttpRequest::post(0, "/inc", br#"{"seq":202}"#),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
    assert_eq!(lsn2, 2);

    let (view_lsn, view_resp) = rt
        .handle_view(&wf_key, HttpRequest::get(0, "/"), Some(1))
        .await
        .unwrap();
    assert_eq!(view_lsn, 1);
    let v1: serde_json::Value = serde_json::from_slice(&view_resp.unwrap().body).unwrap();
    assert_eq!(v1["count"], 1);
    assert_eq!(v1["seqs"], serde_json::json!([101]));

    // 3. Adversarial Wasm fuel-exhaustion containment (/runaway MUST fail with OutOfFuel,
    //    leave state intact at LSN 2, and keep DO fully responsive!).
    let trap = rt
        .handle_http_update(
            &wf_key,
            HttpRequest::post(0, "/runaway", b""),
            Duration::from_secs(2),
        )
        .await;
    assert!(
        matches!(trap, Err(DoExecError::Wasm(WasmExecError::OutOfFuel))),
        "expected OutOfFuel, got {trap:?}"
    );
    let (post_trap_lsn, post_trap_view) = rt
        .handle_view(&wf_key, HttpRequest::get(0, "/"), None)
        .await
        .unwrap();
    assert_eq!(post_trap_lsn, 2);
    let v2: serde_json::Value = serde_json::from_slice(&post_trap_view.unwrap().body).unwrap();
    assert_eq!(v2["count"], 2);

    // 4. Durable `Cmd::HttpFetch` workflow completing via `Msg::EffectResult` with deferred HTTP reply!
    let rt_pump = rt.clone();
    let mgr_pump = mgr.clone();
    let shards_list: Vec<ShardId> = shards_spec.keys().copied().collect();
    let wf_fut = rt.handle_http_update(
        &wf_key,
        HttpRequest::post(
            0,
            "/fetch",
            br#"{"url":"https://example.local/hook","defer_reply":true}"#,
        ),
        Duration::from_secs(3),
    );
    let pumper = tokio::spawn(async move {
        for _ in 0..30 {
            tokio::time::sleep(Duration::from_millis(25)).await;
            for &sid in &shards_list {
                let snap = mgr_pump.lock().await.shard_state(sid).cloned();
                if let Some(st) = snap {
                    rt_pump.pump_shard(sid, &st, DoRuntime::now_ms()).await;
                }
            }
        }
    });
    let (_, fetch_resp) = wf_fut.await.unwrap();
    assert_eq!(fetch_resp.status, 200);
    let wf_done: serde_json::Value = serde_json::from_slice(&fetch_resp.body).unwrap();
    assert_eq!(wf_done["status"], "done");
    assert_eq!(
        wf_done["fetch_result"],
        "200:fetched:https://example.local/hook"
    );
    pumper.abort();

    // 5. Durable Alarm firing AND rescheduling a follow-up alarm without clobbering!
    let now = DoRuntime::now_ms();
    let alarm_body = serde_json::to_vec(&serde_json::json!({
        "fire_at_ms": now + 10,
        "tag": "first",
        "reschedule_next_ms": now + 30
    }))
    .unwrap();
    let _ = rt
        .handle_http_update(
            &wf_key,
            HttpRequest::post(0, "/alarm", alarm_body),
            Duration::from_secs(2),
        )
        .await
        .unwrap();

    for step in 0..10 {
        let pump_now = now + 15 + step * 10;
        let sid = shard_for_key(&shards_spec, &wf_key).unwrap();
        let snap = mgr.lock().await.shard_state(sid).cloned().unwrap();
        rt.pump_shard(sid, &snap, pump_now).await;
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    let (_, alarm_view) = rt
        .handle_view(&wf_key, HttpRequest::get(0, "/"), None)
        .await
        .unwrap();
    let alarm_json: serde_json::Value = serde_json::from_slice(&alarm_view.unwrap().body).unwrap();
    assert_eq!(
        alarm_json["alarms_fired"],
        serde_json::json!(["first", "first-next"])
    );

    // 6. Cross-shard `Cmd::SendDo` BankAccount transfer (`acct-1` -> `acct-2`) + Conservation of Money!
    let a1 = ObjectKey::new("demo", "BankAccount", "acct-1");
    let a2 = ObjectKey::new("demo", "BankAccount", "acct-2");
    let tr_body = serde_json::to_vec(&serde_json::json!({
        "worker": "demo",
        "to_id": "acct-2",
        "amount": 250,
        "tx_id": "tx-001"
    }))
    .unwrap();
    let (_, tr_resp) = rt
        .handle_http_update(
            &a1,
            HttpRequest::post(0, "/transfer", tr_body),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
    assert_eq!(tr_resp.status, 200);

    // Pump all shards so `SendDo` delivers across shards and `acct-2` processes `Msg::Actor`!
    for _ in 0..12 {
        for &sid in shards_spec.keys() {
            let snap = mgr.lock().await.shard_state(sid).cloned().unwrap();
            rt.pump_shard(sid, &snap, DoRuntime::now_ms()).await;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let (_, v_a1) = rt
        .handle_view(&a1, HttpRequest::get(0, "/"), None)
        .await
        .unwrap();
    let (_, v_a2) = rt
        .handle_view(&a2, HttpRequest::get(0, "/"), None)
        .await
        .unwrap();
    let b1 = serde_json::from_slice::<serde_json::Value>(&v_a1.unwrap().body).unwrap()["balance"]
        .as_i64()
        .unwrap();
    let b2 = serde_json::from_slice::<serde_json::Value>(&v_a2.unwrap().body).unwrap()["balance"]
        .as_i64()
        .unwrap();
    assert_eq!(b1, 750);
    assert_eq!(b2, 1250);
    assert_eq!(b1 + b2, 2000, "Conservation of Money violated!");

    // 7. Hibernate & evict `wf_key` -> 0 active objects in its shard -> cold S3 wake preserves state!
    let wf_shard = shard_for_key(&shards_spec, &wf_key).unwrap();
    assert!(rt.hibernate_and_evict(&wf_key).await.unwrap());
    assert!(
        !mgr.lock()
            .await
            .shard_state(wf_shard)
            .unwrap()
            .objects
            .contains_key(&wf_key)
    );
    let (wake_lsn, wake_resp) = rt
        .handle_http_update(
            &wf_key,
            HttpRequest::post(0, "/inc", br#"{"seq":303}"#),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
    assert!(wake_lsn > lsn2);
    let wake_json: serde_json::Value = serde_json::from_slice(&wake_resp.body).unwrap();
    assert_eq!(wake_json["count"], 3);
    assert_eq!(wake_json["seqs"], serde_json::json!([101, 202, 303]));

    // 8. Slice 11B: `Ctx` (`now_ms`, `uuid_v4`, `env`, structured `logs`).
    let (_, ctx_resp) = rt
        .handle_http_update(
            &wf_key,
            HttpRequest::post(0, "/ctx", b""),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
    let ctx_json: serde_json::Value = serde_json::from_slice(&ctx_resp.body).unwrap();
    assert!(ctx_json["last_now_ms"].as_u64().unwrap() > 1_000_000_000_000);
    assert_eq!(ctx_json["last_uuid"].as_str().unwrap().len(), 36);
    assert_eq!(ctx_json["last_secret"], "s3cr3t-v1");
    let logs = rt.read_worker_logs(
        &WorkerName("demo".into()),
        50,
        Some("Workflow"),
        Some("wf-1"),
    );
    assert!(
        logs.iter().any(|l| l.message.contains("ctx check at")),
        "expected structured Ctx log in worker ring buffer: {logs:?}"
    );

    // 9. Slice 11B (P-DO-11): Single-flight `inflight_effects` — a 1.1s HttpFetch pumped every
    //    100ms (~15 ticks > 750ms cooldown!) MUST execute strictly ONCE!
    let slow_wf = ObjectKey::new("demo", "Workflow", "wf-slow");
    let slow_shard = shard_for_key(&shards_spec, &slow_wf).unwrap();
    let rt_pump = rt.clone();
    let mgr_pump = mgr.clone();
    let pump_task = tokio::spawn(async move {
        for _ in 0..22 {
            let snap = mgr_pump
                .lock()
                .await
                .shard_state(slow_shard)
                .cloned()
                .unwrap();
            rt_pump
                .pump_shard(slow_shard, &snap, DoRuntime::now_ms())
                .await;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    });
    let (_, slow_resp) = rt
        .handle_http_update(
            &slow_wf,
            HttpRequest::post(
                0,
                "/fetch",
                br#"{"url":"https://llm.local/slow","defer_reply":true,"timeout_ms":5000}"#,
            ),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    let _ = pump_task.await;
    assert_eq!(slow_resp.status, 200);
    assert_eq!(
        slow_fetch_calls.load(Ordering::SeqCst),
        1,
        "slow HttpFetch MUST execute strictly once (no 750ms duplicate fire!)"
    );

    // 10. Slice 11B: Detached `HttpFetch` (`waitUntil`) executes & acks outbox without waking actor.
    let det_wf = ObjectKey::new("demo", "Workflow", "wf-detached");
    let det_shard = shard_for_key(&shards_spec, &det_wf).unwrap();
    let (_, det_resp) = rt
        .handle_http_update(
            &det_wf,
            HttpRequest::post(
                0,
                "/fetch",
                br#"{"url":"https://hook.local/detached","detached":true}"#,
            ),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
    assert_eq!(det_resp.status, 202);
    for _ in 0..8 {
        let snap = mgr.lock().await.shard_state(det_shard).cloned().unwrap();
        rt.pump_shard(det_shard, &snap, DoRuntime::now_ms()).await;
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    assert_eq!(detached_fetch_calls.load(Ordering::SeqCst), 1);
    let (_, det_view) = rt
        .handle_view(&det_wf, HttpRequest::get(0, "/"), None)
        .await
        .unwrap();
    let det_json: serde_json::Value = serde_json::from_slice(&det_view.unwrap().body).unwrap();
    assert_eq!(det_json["status"], "detached");
    assert!(det_json["fetch_result"].is_null());

    // 11. Slice 11B: Elixir `Cmd::CallDo` -> `Msg::Call` -> `Cmd::ReplyCall` & `Cmd::CastDo` -> `Msg::Cast`.
    let caller_wf = ObjectKey::new("demo", "Workflow", "wf-caller");
    let callee_wf = ObjectKey::new("demo", "Workflow", "wf-callee");
    let rt_pump2 = rt.clone();
    let mgr_pump2 = mgr.clone();
    let all_shards: Vec<ShardId> = shards_spec.keys().copied().collect();
    let pump_task2 = tokio::spawn(async move {
        for _ in 0..20 {
            for &sid in &all_shards {
                let snap = mgr_pump2.lock().await.shard_state(sid).cloned().unwrap();
                rt_pump2.pump_shard(sid, &snap, DoRuntime::now_ms()).await;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    });
    let call_body = serde_json::json!({
        "target": { "worker": "demo", "class": "BankAccount", "id": "acct-2" },
        "payload": r#"{"op":"balance"}"#,
        "timeout_ms": 3000
    });
    let (_, call_resp) = rt
        .handle_http_update(
            &caller_wf,
            HttpRequest::post(0, "/call", serde_json::to_vec(&call_body).unwrap()),
            Duration::from_secs(3),
        )
        .await
        .unwrap();
    assert_eq!(call_resp.status, 200);
    let call_json: serde_json::Value = serde_json::from_slice(&call_resp.body).unwrap();
    assert_eq!(call_json["fetch_result"], r#"reply:{"balance":1250}"#);

    let cast_body = serde_json::json!({
        "target": { "worker": "demo", "class": "Workflow", "id": "wf-callee" },
        "payload": "hello-cast"
    });
    let (_, cast_resp) = rt
        .handle_http_update(
            &caller_wf,
            HttpRequest::post(0, "/cast", serde_json::to_vec(&cast_body).unwrap()),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
    assert_eq!(cast_resp.status, 200);
    let _ = pump_task2.await;
    let (_, callee_view) = rt
        .handle_view(&callee_wf, HttpRequest::get(0, "/"), None)
        .await
        .unwrap();
    let callee_json: serde_json::Value =
        serde_json::from_slice(&callee_view.unwrap().body).unwrap();
    assert_eq!(
        callee_json["casts_received"],
        serde_json::json!(["hello-cast"])
    );

    // 12. Slice 11B (P-DO-12): `Cmd::DestroySelf` replies 200, drains final CastDo, then purges DO!
    let eph_wf = ObjectKey::new("demo", "Workflow", "wf-ephemeral");
    let eph_shard = shard_for_key(&shards_spec, &eph_wf).unwrap();
    let destroy_body = serde_json::json!({
        "notify_target": { "worker": "demo", "class": "Workflow", "id": "wf-callee" },
        "notify_payload": "goodbye-ephemeral"
    });
    let (_, dest_resp) = rt
        .handle_http_update(
            &eph_wf,
            HttpRequest::post(0, "/destroy", serde_json::to_vec(&destroy_body).unwrap()),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
    assert_eq!(dest_resp.status, 200);
    for _ in 0..15 {
        for &sid in shards_spec.keys() {
            let snap = mgr.lock().await.shard_state(sid).cloned().unwrap();
            rt.pump_shard(sid, &snap, DoRuntime::now_ms()).await;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    assert!(
        !mgr.lock()
            .await
            .shard_state(eph_shard)
            .unwrap()
            .objects
            .contains_key(&eph_wf),
        "destroyed DO must be purged from ShardState.objects once outbox drains"
    );
    let (_, callee_view2) = rt
        .handle_view(&callee_wf, HttpRequest::get(0, "/"), None)
        .await
        .unwrap();
    let callee_json2: serde_json::Value =
        serde_json::from_slice(&callee_view2.unwrap().body).unwrap();
    assert_eq!(
        callee_json2["casts_received"],
        serde_json::json!(["hello-cast", "goodbye-ephemeral"])
    );

    // 13. Slice 11C: Multi-turn Request Worker (0 Raft writes on worker!) concurrently executing
    //     `CallDo` + parameterized `QueryDb` + `ReadAsset` + `CasPut` in a single HTTP request!
    let mut orch_req = HttpRequest::get(0, "/orchestrate");
    orch_req.query.insert("q".into(), "neko".into());
    let orch_resp = rt
        .handle_stateless_worker(&WorkerName("demo".into()), orch_req)
        .await
        .unwrap();
    assert_eq!(orch_resp.status, 200);
    let orch_json: serde_json::Value = serde_json::from_slice(&orch_resp.body).unwrap();
    assert_eq!(orch_json["balance"], r#"{"balance":1250}"#);
    assert_eq!(
        orch_json["db_rows"],
        serde_json::json!([[
            "dict",
            "SELECT word, gloss FROM entries WHERE reading = 'neko'"
        ]])
    );
    assert_eq!(orch_json["asset"], "<h1>Alakir Edge</h1>");
    assert_eq!(orch_json["asset_ct"], "text/html; charset=utf-8");
    let put_digest = CasDigest(orch_json["cas_digest"].as_str().unwrap().to_string());
    assert!(put_digest.is_valid());
    assert_eq!(
        cas_verify.get(&put_digest).await.unwrap(),
        b"edge-cas-payload"
    );

    let _ = sd_tx.send(true);
    let _ = std::fs::remove_dir_all(&tmp);
}
