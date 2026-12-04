use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use alakir::api::ApiClient;
use alakir::config::NodeConfig;
use alakir::crypto::{DEFAULT_NIX_SIGNING_KEY_NAME, SecretKey};
use alakir::daemon::spawn_daemon;
use alakir::http::{HttpResponse, http_request_with_auth};
use alakir::nix_cache::{
    NixBinaryCache, NixCacheInvalidateRequest, NixCacheInvalidateResponse, NixCacheMissingRequest,
    NixCacheMissingResponse, NixCachePubkeyResponse,
};
use alakir::pg_archive::{ArchiveTarget, s3_cost_snapshot};
use alakir::runtime::mock::MockRuntime;
use alakir::wg::mock::MockWgRuntime;
use alakir_core::engine::EngineConfig;
use alakir_core::nix_cache::NarInfo;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "alakir-nix-cache-{tag}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[tokio::test]
async fn nix_binary_cache_signing_auth_chunked_invalidation_and_lru() {
    let dir = temp_dir("e2e");
    let data_dir = dir.join("node-1");
    std::fs::create_dir_all(&data_dir).unwrap();

    // Bootstrap a real single-node cluster (generates SecretKey + api_token + TLS CA).
    let cfg = NodeConfig::init_cluster(
        &data_dir,
        "127.0.0.1:0".into(),
        "127.0.0.1:0".into(),
        None,
        BTreeMap::new(),
    )
    .unwrap();
    let api_token = cfg.api_token.clone().unwrap();
    let secret_key = SecretKey::load_from_dir(&data_dir).unwrap();

    let daemon = spawn_daemon(
        &data_dir,
        Arc::new(MockRuntime::new()),
        Arc::new(MockWgRuntime::new()),
        EngineConfig::default(),
    )
    .await
    .unwrap();

    let api_addr = daemon.api_addr.to_string();
    let client = ApiClient::new(&api_addr).with_token(Some(api_token.clone()));

    // 1. Unauthenticated requests MUST fail closed with 401 Unauthorized.
    let unauth = http_request_with_auth(&api_addr, "GET", "/nix-cache/nix-cache-info", None, None)
        .await
        .unwrap();
    assert_eq!(unauth.status, 401);

    // 2. Authenticated nix-cache-info (GET & HEAD) + pubkey.
    let info_resp = http_request_with_auth(
        &api_addr,
        "GET",
        "/nix-cache/nix-cache-info",
        None,
        Some(&api_token),
    )
    .await
    .unwrap();
    assert_eq!(info_resp.status, 200);
    let info_txt = String::from_utf8(info_resp.body).unwrap();
    assert!(info_txt.contains("StoreDir: /nix/store"));
    assert!(info_txt.contains("WantMassQuery: 1"));

    let head_info = http_request_with_auth(
        &api_addr,
        "HEAD",
        "/nix-cache/nix-cache-info",
        None,
        Some(&api_token),
    )
    .await
    .unwrap();
    assert_eq!(head_info.status, 200);
    assert_eq!(head_info.head_content_length, Some(info_txt.len() as u64));

    let pubkey_resp: NixCachePubkeyResponse = client.get("/nix-cache/pubkey").await.unwrap();
    let expected_key = secret_key
        .derive_nix_signing_key(DEFAULT_NIX_SIGNING_KEY_NAME)
        .unwrap();
    assert_eq!(pubkey_resp.public_key, expected_key.public_key_string());

    // 3. Upload a NAR using real Nix/libcurl wire features: Basic auth (netrc),
    //    Expect: 100-continue, and Transfer-Encoding: chunked!
    let nar_name = "0mdqa9w1p6cmli6976v4wi0sw9r4p5prkj7lzfd1877wk11c9c73.nar.zst";
    let nar_payload = b"simulated-zstd-nar-payload-for-alakir-ci-test-0123456789";
    let basic_auth = STANDARD.encode(format!("alakir:{api_token}"));
    {
        let mut s = TcpStream::connect(&api_addr).await.unwrap();
        let req_hdr = format!(
            "PUT /nix-cache/nar/{nar_name} HTTP/1.1\r\n\
             Host: {api_addr}\r\n\
             Authorization: Basic {basic_auth}\r\n\
             Expect: 100-continue\r\n\
             Transfer-Encoding: chunked\r\n\
             Connection: close\r\n\r\n"
        );
        s.write_all(req_hdr.as_bytes()).await.unwrap();
        s.flush().await.unwrap();

        let mut reader = BufReader::new(&mut s);
        let mut cont_line = String::new();
        reader.read_line(&mut cont_line).await.unwrap();
        assert!(
            cont_line.starts_with("HTTP/1.1 100"),
            "expected 100 Continue, got: {cont_line}"
        );
        let mut empty = String::new();
        reader.read_line(&mut empty).await.unwrap();

        // Send two chunks + terminating 0 chunk.
        let (p1, p2) = nar_payload.split_at(20);
        let chunked = format!(
            "{:x}\r\n{}\r\n{:x}\r\n{}\r\n0\r\n\r\n",
            p1.len(),
            std::str::from_utf8(p1).unwrap(),
            p2.len(),
            std::str::from_utf8(p2).unwrap()
        );
        reader
            .get_mut()
            .write_all(chunked.as_bytes())
            .await
            .unwrap();
        reader.get_mut().flush().await.unwrap();

        let mut status_line = String::new();
        reader.read_line(&mut status_line).await.unwrap();
        assert!(
            status_line.starts_with("HTTP/1.1 200"),
            "expected 200 OK after chunked upload, got: {status_line}"
        );
        let mut rest = Vec::new();
        let _ = reader.read_to_end(&mut rest).await;
    }

    // Verify HEAD and GET return the exact uploaded NAR bytes.
    let head_nar = http_request_with_auth(
        &api_addr,
        "HEAD",
        &format!("/nix-cache/nar/{nar_name}"),
        None,
        Some(&api_token),
    )
    .await
    .unwrap();
    assert_eq!(head_nar.status, 200);
    assert_eq!(head_nar.head_content_length, Some(nar_payload.len() as u64));

    let get_nar = http_request_with_auth(
        &api_addr,
        "GET",
        &format!("/nix-cache/nar/{nar_name}"),
        None,
        Some(&api_token),
    )
    .await
    .unwrap();
    assert_eq!(get_nar.status, 200);
    assert_eq!(get_nar.body.as_slice(), nar_payload);

    // 4. Upload unsigned .narinfo -> must auto-sign with cluster Ed25519 key!
    let hash_a = "8zqqjxfrvzcx9fsjw7wppmgzkh4073rd";
    let hash_b = "0mdqa9w1p6cmli6976v4wi0sw9r4p5pr";
    let raw_narinfo = format!(
        "StorePath: /nix/store/{hash_a}-alakir-0.1.0\n\
         URL: nar/{nar_name}\n\
         Compression: zstd\n\
         FileHash: sha256:0mdqa9w1p6cmli6976v4wi0sw9r4p5prkj7lzfd1877wk11c9c73\n\
         FileSize: {}\n\
         NarHash: sha256:0mdqa9w1p6cmli6976v4wi0sw9r4p5prkj7lzfd1877wk11c9c73\n\
         NarSize: 4096\n\
         References: {hash_a}-alakir-0.1.0\n",
        nar_payload.len()
    );

    // Mismatched hash in URL vs StorePath must fail closed with 400!
    let bad_put: HttpResponse = http_request_with_auth(
        &api_addr,
        "PUT",
        &format!("/nix-cache/{hash_b}.narinfo"),
        Some(raw_narinfo.as_bytes()),
        Some(&api_token),
    )
    .await
    .unwrap();
    assert_eq!(bad_put.status, 400);

    let ok_put = http_request_with_auth(
        &api_addr,
        "PUT",
        &format!("/nix-cache/{hash_a}.narinfo"),
        Some(raw_narinfo.as_bytes()),
        Some(&api_token),
    )
    .await
    .unwrap();
    assert_eq!(ok_put.status, 200);

    let fetched = http_request_with_auth(
        &api_addr,
        "GET",
        &format!("/nix-cache/{hash_a}.narinfo"),
        None,
        Some(&api_token),
    )
    .await
    .unwrap();
    assert_eq!(fetched.status, 200);
    let parsed = NarInfo::parse(std::str::from_utf8(&fetched.body).unwrap()).unwrap();
    assert_eq!(parsed.sigs.len(), 1);
    let fp = parsed.fingerprint().unwrap();
    assert!(
        expected_key.verify_fingerprint(&fp, &parsed.sigs[0]),
        "auto-signed narinfo Ed25519 signature must verify against canonical Nix fingerprint"
    );

    // 5. Batch missing check: hash_a cached, hash_b missing.
    let miss: NixCacheMissingResponse = client
        .post(
            "/nix-cache/missing",
            &NixCacheMissingRequest {
                hashes: vec![hash_a.to_string(), hash_b.to_string()],
            },
        )
        .await
        .unwrap();
    assert_eq!(miss.missing, vec![hash_b.to_string()]);

    // 6. Explicit invalidation (e.g. re-running a flaky pure CI test):
    //    DELETE / POST invalidate removes .narinfo so future lookups miss,
    //    while immutable NAR remains intact for concurrent readers!
    let inv: NixCacheInvalidateResponse = client
        .post(
            "/nix-cache/invalidate",
            &NixCacheInvalidateRequest {
                hashes: vec![hash_a.to_string(), hash_b.to_string()],
            },
        )
        .await
        .unwrap();
    assert_eq!(inv.invalidated, 1);

    let after_inv = http_request_with_auth(
        &api_addr,
        "HEAD",
        &format!("/nix-cache/{hash_a}.narinfo"),
        None,
        Some(&api_token),
    )
    .await
    .unwrap();
    assert_eq!(after_inv.status, 404);

    let still_has_nar = http_request_with_auth(
        &api_addr,
        "HEAD",
        &format!("/nix-cache/nar/{nar_name}"),
        None,
        Some(&api_token),
    )
    .await
    .unwrap();
    assert_eq!(still_has_nar.status, 200);

    // 7. S3 cost tracker must account for nix_cache subsystem operations.
    let snap = s3_cost_snapshot(0);
    let nc_ops = snap.by_subsystem.get("nix_cache").unwrap();
    assert!(nc_ops.puts >= 2, "expected >=2 nix_cache PUTs: {nc_ops:?}");
    assert!(
        nc_ops.deletes >= 1,
        "expected >=1 nix_cache DELETE: {nc_ops:?}"
    );

    // 8. Local NAR LRU eviction cap holds while cold-fetching evicted blobs cleanly from backing store.
    let lru_dir = dir.join("lru-unit");
    let backing = ArchiveTarget::file(lru_dir.join("s3"));
    let small_cache =
        NixBinaryCache::new(backing, lru_dir.join("local"), 100, &secret_key).unwrap();
    let n1 = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa1.nar.zst";
    let n2 = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa2.nar.zst";
    let n3 = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa3.nar.zst";
    small_cache.put_nar(n1, &[1u8; 60]).await.unwrap();
    small_cache.put_nar(n2, &[2u8; 60]).await.unwrap();
    small_cache.put_nar(n3, &[3u8; 60]).await.unwrap();
    assert!(small_cache.usage().used <= 100);
    assert_eq!(
        small_cache.get_nar(n1).await.unwrap().unwrap(),
        vec![1u8; 60]
    );

    let _ = daemon.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}
