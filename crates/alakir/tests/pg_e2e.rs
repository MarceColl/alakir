mod common;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use alakir::api::{ApiClient, DatabaseUrlResponse, DatabaseView};
use alakir::cli::{JoinOpts, join_cluster};
use alakir::config::NodeConfig;
use alakir::daemon::spawn_daemon_with_pg;
use alakir::discovery::DiscoveryConfig;
use alakir::ingress::IngressConfig;
use alakir::pg::MockPgRuntime;
use alakir::pg_archive::{
    ArchiveTarget, archive_wal_segment, read_file_manifest, restore_wal_segment,
};
use alakir::runtime::mock::MockRuntime;
use alakir::wg::mock::MockWgRuntime;
use alakir_core::pg::{pg_lease_name, pg_service_name};
use alakir_core::types::{
    DbName, JobSpec, NodeRole, PgRole, PgSpec, Resources, ServiceName, StorePath,
    db_url_secret_name,
};

use common::{TempDir, engine_cfg, free_local_addr, make_spec, wait_until};

#[tokio::test]
async fn test_3node_managed_postgres_ha_failover_rewind_and_database_url_e2e() {
    let d1 = TempDir::new("alakir-pg-n1");
    let d2 = TempDir::new("alakir-pg-n2");
    let d3 = TempDir::new("alakir-pg-n3");

    let cfg1 = NodeConfig::init_cluster(
        &d1.0,
        "127.0.0.1:0".into(),
        free_local_addr(),
        None,
        BTreeMap::new(),
    )
    .unwrap();
    let api_token = cfg1.api_token.clone().unwrap();
    let join_token = cfg1.join_token.clone().unwrap();

    let rt1 = Arc::new(MockRuntime::new());
    let rt2 = Arc::new(MockRuntime::new());
    let rt3 = Arc::new(MockRuntime::new());
    let pg1 = Arc::new(MockPgRuntime::new());
    let pg2 = Arc::new(MockPgRuntime::new());
    let pg3 = Arc::new(MockPgRuntime::new());

    let h1 = spawn_daemon_with_pg(
        &d1.0,
        rt1.clone(),
        Arc::new(MockWgRuntime::new()),
        pg1.clone(),
        engine_cfg(),
        IngressConfig::default(),
        DiscoveryConfig::default(),
    )
    .await
    .unwrap();
    let addr1 = h1.api_addr.to_string();

    wait_until(&addr1, &api_token, Duration::from_secs(5), |st| {
        st.is_leader && st.state.nodes.len() == 1
    })
    .await;

    // Join n2 and n3 as voters (wait for each membership change to commit before joining next).
    let mut handles = vec![h1];
    for (idx, (dir, rt, pg)) in [
        (&d2.0, rt2.clone(), pg2.clone()),
        (&d3.0, rt3.clone(), pg3.clone()),
    ]
    .into_iter()
    .enumerate()
    {
        let expected_nodes = idx + 2;
        let peer_addr = free_local_addr();
        loop {
            match join_cluster(JoinOpts {
                leader_api: addr1.clone(),
                token: join_token.clone(),
                role: NodeRole::Voter,
                data_dir: dir.clone(),
                api_addr: "127.0.0.1:0".into(),
                peer_addr: peer_addr.clone(),
                labels: BTreeMap::new(),
                binary_cache: None,
            })
            .await
            {
                Ok(_) => break,
                Err(e) if e.to_string().contains("503") => {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Err(e) => panic!("join_cluster failed: {e}"),
            }
        }
        let h = spawn_daemon_with_pg(
            dir,
            rt,
            Arc::new(MockWgRuntime::new()),
            pg,
            engine_cfg(),
            IngressConfig::default(),
            DiscoveryConfig::default(),
        )
        .await
        .unwrap();
        let joined_api = h.api_addr.to_string();
        handles.push(h);
        wait_until(&joined_api, &api_token, Duration::from_secs(8), |st| {
            st.state.nodes.len() == expected_nodes
        })
        .await;
    }

    let cli = ApiClient::new(&addr1).with_token(Some(api_token.clone()));

    // 1. Provision 3-replica Managed Postgres database `app`!
    let mut pg_spec = PgSpec::new("app", 3);
    pg_spec.lease_ttl_ms = 4_000;
    pg_spec.fence_margin_ms = 1_000;
    cli.post_json("/v1/databases", &pg_spec).await.unwrap();

    let db_name = DbName("app".into());
    let st = wait_until(&addr1, &api_token, Duration::from_secs(10), |st| {
        let Some(db) = st.state.databases.get(&db_name) else {
            return false;
        };
        let ep_ok = st
            .service_endpoints
            .get(&pg_service_name(&db_name))
            .is_some_and(|ep| ep.backends.len() == 1);
        let primaries = db
            .member_states
            .values()
            .filter(|m| m.role == PgRole::Primary && m.healthy)
            .count();
        let standbys = db
            .member_states
            .values()
            .filter(|m| m.role == PgRole::Standby && m.healthy)
            .count();
        db.members.len() == 3 && ep_ok && primaries == 1 && standbys == 2
    })
    .await;

    // Verify single-primary VIP + DatabaseView + decrypted DATABASE_URL!
    let views: Vec<DatabaseView> = cli.get("/v1/databases").await.unwrap();
    assert_eq!(views.len(), 1);
    assert_eq!(views[0].fence_token, 1);
    let initial_primary = views[0].active_primary.expect("active primary");
    let url_res: DatabaseUrlResponse = cli.get("/v1/databases/app/url").await.unwrap();
    assert!(url_res.url.starts_with("postgres://app:"));
    assert!(url_res.url.contains("@pg-app.alakir:5432/app"));
    assert_eq!(
        st.service_endpoints[&pg_service_name(&db_name)].backends[0].node_id,
        initial_primary
    );

    // 2. Deploy service `api` with `databases: ["app"]` + `pre_deploy` migration with `databases: ["app"]`,
    //    plus unrelated service `static` WITHOUT `databases`.
    let mut api_spec = make_spec("api", "v1-api", 1, "api.test");
    api_spec.databases = vec![db_name.clone()];
    api_spec.pre_deploy = Some(JobSpec {
        name: "migrate-app".into(),
        store_path: StorePath("/nix/store/migrate".into()),
        exec: vec!["bin/migrate".into()],
        resources: Resources::new(64, 100),
        env: BTreeMap::new(),
        secrets: Vec::new(),
        secret_env: BTreeMap::new(),
        databases: vec![db_name.clone()],
        placement: BTreeMap::new(),
        max_retries: 2,
    });
    cli.post_json("/v1/deploy", &api_spec).await.unwrap();

    let static_spec = make_spec("static", "v1-static", 1, "static.test");
    cli.post_json("/v1/deploy", &static_spec).await.unwrap();

    wait_until(&addr1, &api_token, Duration::from_secs(10), |st| {
        let api_ok = st.state.allocs.values().any(|a| {
            a.service == ServiceName("api".into())
                && a.observed == alakir_core::types::AllocObserved::Healthy
        });
        let static_ok = st.state.allocs.values().any(|a| {
            a.service == ServiceName("static".into())
                && a.observed == alakir_core::types::AllocObserved::Healthy
        });
        api_ok && static_ok
    })
    .await;

    // Verify `api` got decrypted `db/app/url` matching DATABASE_URL, while `static` did NOT!
    let url_sec = db_url_secret_name(&db_name);
    let mut saw_api_url = false;
    let mut saw_static = false;
    for rt in [&rt1, &rt2, &rt3] {
        for u in rt.snapshot().values() {
            if u.alloc.service == ServiceName("api".into()) {
                let got = String::from_utf8(u.secrets[&url_sec].clone()).unwrap();
                assert_eq!(got, url_res.url);
                saw_api_url = true;
            }
            if u.alloc.service == ServiceName("static".into()) {
                assert!(!u.secrets.contains_key(&url_sec));
                saw_static = true;
            }
        }
    }
    assert!(saw_api_url && saw_static);

    // 3. Trigger planned failover -> standby promotes with fence_token >= 2, VIP flips,
    //    and former primary automatically rewinds & rejoins as hot standby!
    cli.post_empty("/v1/databases/app/failover").await.unwrap();

    wait_until(&addr1, &api_token, Duration::from_secs(12), |st| {
        let Some(db) = st.state.databases.get(&db_name) else {
            return false;
        };
        let Some(lease) = st.state.leases.get(&pg_lease_name(&db_name)) else {
            return false;
        };
        let ep = st.service_endpoints.get(&pg_service_name(&db_name));
        let primaries = db
            .member_states
            .values()
            .filter(|m| m.role == PgRole::Primary && m.healthy)
            .count();
        let standbys = db
            .member_states
            .values()
            .filter(|m| m.role == PgRole::Standby && m.healthy)
            .count();
        lease.fence_token >= 2
            && primaries == 1
            && standbys == 2
            && ep.is_some_and(|e| e.backends.len() == 1)
    })
    .await;

    // Verify former primary executed rewind if another node took over!
    let views_after: Vec<DatabaseView> = cli.get("/v1/databases").await.unwrap();
    assert!(views_after[0].fence_token >= 2);
    if views_after[0].active_primary != Some(initial_primary) {
        let old_pg = match initial_primary.0 {
            1 => &pg1,
            2 => &pg2,
            _ => &pg3,
        };
        assert!(
            old_pg.snapshot()[&db_name].rewinds >= 1,
            "former primary should have rewound on rejoin"
        );
    }

    // 4. Delete database cleans up DB & secrets.
    cli.delete("/v1/databases/app").await.unwrap();
    wait_until(&addr1, &api_token, Duration::from_secs(5), |st| {
        !st.state.databases.contains_key(&db_name)
    })
    .await;

    for h in handles {
        h.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn test_fenced_wal_archive_rejects_zombie_and_restores_pitr() {
    let archive_dir = TempDir::new("alakir-pg-archive");
    let work_dir = TempDir::new("alakir-pg-work");
    let target = ArchiveTarget::file(&archive_dir.0);

    let seg1_src = work_dir.0.join("000000010000000000000001");
    let seg2_src = work_dir.0.join("000000020000000000000002");
    std::fs::write(&seg1_src, b"wal-bytes-from-token-1").unwrap();
    std::fs::write(&seg2_src, b"wal-bytes-from-token-2").unwrap();

    // Primary with fence_token=1 archives seg1.
    archive_wal_segment(&target, 1, 1, &seg1_src, "000000010000000000000001")
        .await
        .unwrap();

    // Failover promotes new primary with fence_token=2 -> archives seg2!
    archive_wal_segment(&target, 2, 2, &seg2_src, "000000020000000000000002")
        .await
        .unwrap();

    // Zombie old primary (fence_token=1) attempts to overwrite seg2 -> REJECTED with PermissionDenied!
    let zombie_err = archive_wal_segment(&target, 1, 0, &seg1_src, "000000020000000000000002")
        .await
        .unwrap_err();
    assert_eq!(zombie_err.kind(), std::io::ErrorKind::PermissionDenied);

    let manifest = read_file_manifest(&archive_dir.0).unwrap();
    assert_eq!(manifest.max_fence_token, 2);
    assert_eq!(manifest.segments["000000020000000000000002"], 2);

    // PITR restore recovers exact uncorrupted bytes for both segments!
    let restored1 = work_dir.0.join("restored-1");
    let restored2 = work_dir.0.join("restored-2");
    restore_wal_segment(&target, "000000010000000000000001", &restored1)
        .await
        .unwrap();
    restore_wal_segment(&target, "000000020000000000000002", &restored2)
        .await
        .unwrap();
    assert_eq!(
        std::fs::read(&restored1).unwrap(),
        b"wal-bytes-from-token-1"
    );
    assert_eq!(
        std::fs::read(&restored2).unwrap(),
        b"wal-bytes-from-token-2"
    );
}
