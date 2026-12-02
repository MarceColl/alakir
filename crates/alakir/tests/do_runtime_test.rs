//! End-to-end tests of the Elm-Wasm Durable Object runtime (`WasmActorEngine` + `DoRuntime`
//! + `DoShardManager`) running the real compiled `alakir_do_actors.wasm` bundle!

use std::collections::BTreeMap;
use std::io;
use std::path::PathBuf;
use std::sync::Arc;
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
        Box::pin(async move { self.mgr.lock().await.read_state(shard, key, lsn).await })
    }

    fn fetch_s3_lsn<'a>(
        &'a self,
        shard: ShardId,
        key: &'a ObjectKey,
    ) -> BoxFuture<'a, io::Result<Option<Lsn>>> {
        Box::pin(async move { self.mgr.lock().await.fetch_s3_lsn(shard, key).await })
    }

    fn flush_object<'a>(
        &'a self,
        shard: ShardId,
        key: &'a ObjectKey,
    ) -> BoxFuture<'a, io::Result<Lsn>> {
        Box::pin(async move { self.mgr.lock().await.flush_object_to_s3(shard, key).await })
    }

    fn evict_local_timeline<'a>(
        &'a self,
        shard: ShardId,
        key: &'a ObjectKey,
    ) -> BoxFuture<'a, bool> {
        Box::pin(async move { self.mgr.lock().await.evict_local_timeline(shard, key) })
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
        _method: String,
        url: String,
        _headers: BTreeMap<String, String>,
        _body: Vec<u8>,
    ) -> BoxFuture<'a, EffectOutput> {
        Box::pin(async move {
            EffectOutput::Http {
                status: 200,
                headers: BTreeMap::new(),
                body: format!("fetched:{url}").into_bytes(),
            }
        })
    }

    fn exec_query_db<'a>(&'a self, _db: String, _sql: String) -> BoxFuture<'a, EffectOutput> {
        Box::pin(async {
            EffectOutput::DbRows {
                columns: vec!["ok".into()],
                rows: vec![vec![Some("1".into())]],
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

    let worker = WorkerSpec {
        name: WorkerName("demo".into()),
        wasm_digest,
        wasm_len,
        assets_digest: None,
        routes: Vec::new(),
        do_classes: vec![
            DoClassSpec {
                name: "Workflow".into(),
                idle_hibernate_ms: 5_000,
                max_fuel: 2_000_000, // bounded fuel so /runaway traps quickly!
                max_memory_mb: 16,
            },
            DoClassSpec::new("BankAccount"),
        ],
        env: BTreeMap::new(),
        secret_env: BTreeMap::new(),
        required_secrets: Vec::new(),
        databases: Vec::new(),
    };

    let bridge = Arc::new(LocalTestBridge {
        node_id,
        worker,
        shards_spec: shards_spec.clone(),
        mgr: mgr.clone(),
        cas,
        transport: transport.clone(),
    });
    let wasm_engine = Arc::new(WasmActorEngine::new().unwrap());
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

    let _ = sd_tx.send(true);
    let _ = std::fs::remove_dir_all(&tmp);
}
