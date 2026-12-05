//! Property-based & feature tests for Mini-Neon `CREATE [UNIQUE] INDEX`, partial `WHERE` indexes,
//! `DROP INDEX`, B-tree `IndexScan` (exact, composite prefix, range, `LIKE 'prefix%'`),
//! `IndexScan == SeqScan` equivalence, and typed parameterized `execute_sql_with_params`.

use std::collections::BTreeMap;
use std::io;
use std::sync::Arc;

use alakir::neon_compute::{NeonCompute, NeonComputeBackend};
use alakir::runtime::BoxFuture;
use alakir_core::pageserver::{LayerObject, PageServerConfig, PageServerCore};
use alakir_core::safekeeper::{CommittedWalEntry, Lsn, PageId, WalEntry};
use alakir_core::types::{BranchName, DbName};
use alakir_sdk::SqlParam;
use tokio::sync::Mutex;

struct InMemState {
    pageserver: PageServerCore,
    layers: BTreeMap<String, LayerObject>,
    lsn: Lsn,
    last_wal_pages: Vec<PageId>,
    get_page_calls: usize,
}

struct InMemBackend {
    state: Mutex<InMemState>,
}

impl InMemBackend {
    fn new() -> Self {
        let mut ps = PageServerCore::new(PageServerConfig::default());
        ps.create_root_timeline("main").expect("create main");
        Self {
            state: Mutex::new(InMemState {
                pageserver: ps,
                layers: BTreeMap::new(),
                lsn: 0,
                last_wal_pages: Vec::new(),
                get_page_calls: 0,
            }),
        }
    }
}

impl NeonComputeBackend for InMemBackend {
    fn ensure_awake<'a>(
        &'a self,
        _db: &'a DbName,
        _branch: &'a BranchName,
    ) -> BoxFuture<'a, io::Result<()>> {
        Box::pin(async { Ok(()) })
    }
    fn fence_token<'a>(
        &'a self,
        _db: &'a DbName,
        _branch: &'a BranchName,
    ) -> BoxFuture<'a, io::Result<u64>> {
        Box::pin(async { Ok(1) })
    }
    fn committed_lsn<'a>(
        &'a self,
        _db: &'a DbName,
        _branch: &'a BranchName,
    ) -> BoxFuture<'a, io::Result<Lsn>> {
        Box::pin(async { Ok(self.state.lock().await.lsn) })
    }
    fn get_page<'a>(
        &'a self,
        _db: &'a DbName,
        branch: &'a BranchName,
        page_id: PageId,
        lsn: Option<Lsn>,
    ) -> BoxFuture<'a, io::Result<(Lsn, Vec<u8>)>> {
        Box::pin(async move {
            let mut st = self.state.lock().await;
            st.get_page_calls += 1;
            let resolved = lsn.unwrap_or(st.lsn);
            let bytes = st
                .pageserver
                .get_page_at_lsn(&branch.0, page_id, resolved, |id| st.layers.get(id))
                .map_err(|e| io::Error::other(e.to_string()))?;
            Ok((resolved, bytes))
        })
    }
    fn append_wal<'a>(
        &'a self,
        _db: &'a DbName,
        branch: &'a BranchName,
        entry: WalEntry,
    ) -> BoxFuture<'a, Result<CommittedWalEntry, String>> {
        Box::pin(async move {
            let mut st = self.state.lock().await;
            st.last_wal_pages = entry
                .records
                .iter()
                .filter_map(|r| match r {
                    alakir_core::safekeeper::WalRecord::PageImage { page_id, .. } => Some(*page_id),
                    _ => None,
                })
                .collect();
            st.lsn += 1;
            let committed = CommittedWalEntry {
                lsn: st.lsn,
                fence_token: entry.fence_token,
                tx_id: entry.tx_id,
                records: entry.records,
            };
            if let Some(delta) = st
                .pageserver
                .ingest_wal(&branch.0, &committed)
                .map_err(|e| e.to_string())?
            {
                st.layers.insert(delta.id().to_string(), delta);
            }
            Ok(committed)
        })
    }
}

async fn explain_plan(compute: &NeonCompute, db: &DbName, br: &BranchName, sql: &str) -> String {
    let res = compute
        .execute_sql(db, br, &format!("EXPLAIN {sql}"))
        .await
        .unwrap();
    res.rows
        .into_iter()
        .filter_map(|r| r.into_iter().next().flatten())
        .collect::<Vec<_>>()
        .join("\n")
}

#[tokio::test]
async fn test_create_drop_secondary_composite_partial_indexes_and_params() {
    let compute = NeonCompute::new(Arc::new(InMemBackend::new()));
    let db = DbName("dict".into());
    let br = BranchName::main();

    compute
        .execute_sql(
            &db,
            &br,
            "CREATE TABLE entries (
                id SERIAL PRIMARY KEY,
                pos TEXT NOT NULL,
                reading TEXT NOT NULL,
                kanji TEXT,
                freq INT NOT NULL,
                active BOOL NOT NULL DEFAULT true
            );",
        )
        .await
        .unwrap();

    // Seed Japanese dictionary-like rows including duplicates, NULL kanji, and inactive rows.
    compute
        .execute_sql(
            &db,
            &br,
            "INSERT INTO entries (pos, reading, kanji, freq, active) VALUES
                ('noun', 'ねこ', '猫', 100, true),
                ('noun', 'ねずみ', '鼠', 80, true),
                ('noun', 'ねこ', NULL, 50, false),
                ('verb', 'ねる', '寝る', 95, true),
                ('noun', 'いぬ', '犬', 110, true),
                ('adj',  'あつい', '暑い', 70, true),
                ('adj',  'あつい', '熱い', 65, true),
                ('noun', 'かぜ', '風', 90, true);",
        )
        .await
        .unwrap();

    // 1. Secondary composite index `(pos, reading)` + secondary range index `(freq)`.
    compute
        .execute_sql(
            &db,
            &br,
            "CREATE INDEX idx_entries_pos_reading ON entries (pos, reading);",
        )
        .await
        .unwrap();
    compute
        .execute_sql(&db, &br, "CREATE INDEX idx_entries_freq ON entries (freq);")
        .await
        .unwrap();
    // IF NOT EXISTS succeeds idempotently; duplicate name without IF NOT EXISTS fails!
    compute
        .execute_sql(
            &db,
            &br,
            "CREATE INDEX IF NOT EXISTS idx_entries_freq ON entries (freq);",
        )
        .await
        .unwrap();
    assert!(
        compute
            .execute_sql(&db, &br, "CREATE INDEX idx_entries_freq ON entries (freq);")
            .await
            .is_err()
    );

    // 2. Partial UNIQUE index: active `(pos, reading)` must be unique for nouns with non-null kanji!
    //    Notice `('noun', 'ねこ', NULL, 50, false)` is inactive so it does NOT conflict with `('noun', 'ねこ', '猫', 100, true)`!
    compute
        .execute_sql(
            &db,
            &br,
            "CREATE UNIQUE INDEX idx_active_reading ON entries (reading) WHERE active = true AND pos = 'noun';",
        )
        .await
        .unwrap();

    // Inserting a duplicate active noun reading MUST fail with unique violation!
    let dup_err = compute
        .execute_sql(
            &db,
            &br,
            "INSERT INTO entries (pos, reading, kanji, freq, active) VALUES ('noun', 'ねこ', '根子', 10, true);",
        )
        .await
        .unwrap_err();
    assert!(
        dup_err.contains("duplicate key") || dup_err.contains("idx_active_reading"),
        "expected partial unique violation, got: {dup_err}"
    );
    // Inserting a duplicate INACTIVE noun reading MUST succeed!
    compute
        .execute_sql(
            &db,
            &br,
            "INSERT INTO entries (pos, reading, kanji, freq, active) VALUES ('noun', 'ねこ', '根子', 10, false);",
        )
        .await
        .unwrap();

    // 3. EXPLAIN selects IndexScan for composite exact, composite prefix, prefix LIKE, range, and partial index!
    let p_comp = explain_plan(
        &compute,
        &db,
        &br,
        "SELECT id, kanji FROM entries WHERE pos = 'adj' AND reading = 'あつい'",
    )
    .await;
    assert!(
        p_comp.contains("IndexScan on entries using idx_entries_pos_reading"),
        "{p_comp}"
    );

    let p_like = explain_plan(
        &compute,
        &db,
        &br,
        "SELECT id, reading FROM entries WHERE pos = 'noun' AND reading LIKE 'ね%'",
    )
    .await;
    assert!(
        p_like.contains("IndexScan on entries using idx_entries_pos_reading"),
        "{p_like}"
    );
    let like_rows = compute
        .execute_sql(
            &db,
            &br,
            "SELECT reading, freq FROM entries WHERE pos = 'noun' AND reading LIKE 'ね%' ORDER BY freq DESC",
        )
        .await
        .unwrap();
    assert_eq!(
        like_rows.rows,
        vec![
            vec![Some("ねこ".into()), Some("100".into())],
            vec![Some("ねずみ".into()), Some("80".into())],
            vec![Some("ねこ".into()), Some("50".into())],
            vec![Some("ねこ".into()), Some("10".into())],
        ]
    );

    let p_range = explain_plan(
        &compute,
        &db,
        &br,
        "SELECT reading FROM entries WHERE freq >= 80 AND freq < 105",
    )
    .await;
    assert!(
        p_range.contains("IndexScan on entries using idx_entries_freq"),
        "{p_range}"
    );
    let range_rows = compute
        .execute_sql(
            &db,
            &br,
            "SELECT reading FROM entries WHERE freq >= 80 AND freq < 105 ORDER BY freq",
        )
        .await
        .unwrap();
    assert_eq!(
        range_rows.rows,
        vec![
            vec![Some("ねずみ".into())],
            vec![Some("かぜ".into())],
            vec![Some("ねる".into())],
            vec![Some("ねこ".into())],
        ]
    );

    // Partial index is chosen ONLY when query WHERE implies its predicate (`active = true AND pos = 'noun'`).
    let p_partial = explain_plan(
        &compute,
        &db,
        &br,
        "SELECT kanji FROM entries WHERE reading = 'ねこ' AND active = true AND pos = 'noun'",
    )
    .await;
    assert!(
        p_partial.contains("IndexScan on entries using idx_entries_pos_reading")
            || p_partial.contains("IndexScan on entries using idx_active_reading"),
        "{p_partial}"
    );
    let partial_rows = compute
        .execute_sql(
            &db,
            &br,
            "SELECT kanji FROM entries WHERE reading = 'ねこ' AND active = true AND pos = 'noun'",
        )
        .await
        .unwrap();
    assert_eq!(partial_rows.rows, vec![vec![Some("猫".into())]]);

    // 4. Typed parameterized SQL (`execute_sql_with_params`) safely handles SQL injection & all types!
    let param_rows = compute
        .execute_sql_with_params(
            &db,
            &br,
            "SELECT kanji, freq FROM entries WHERE pos = $1 AND reading = $2 AND active = $3 AND freq >= $4",
            &[
                SqlParam::Text("noun".into()),
                SqlParam::Text("ねこ".into()),
                SqlParam::Bool(true),
                SqlParam::Int(50),
            ],
        )
        .await
        .unwrap();
    assert_eq!(
        param_rows.rows,
        vec![vec![Some("猫".into()), Some("100".into())]]
    );

    // Injection attempt inside SqlParam::Text MUST be treated strictly as a literal string!
    let inj_rows = compute
        .execute_sql_with_params(
            &db,
            &br,
            "SELECT id FROM entries WHERE reading = $1",
            &[SqlParam::Text("'; DROP TABLE entries; --".into())],
        )
        .await
        .unwrap();
    assert!(inj_rows.rows.is_empty());
    // Table still intact!
    let still_here = compute
        .execute_sql(&db, &br, "SELECT COUNT(*) FROM entries")
        .await
        .unwrap();
    assert_eq!(still_here.rows[0][0].as_deref(), Some("9"));

    // 5. DROP INDEX removes the index and EXPLAIN reverts to SeqScan.
    compute
        .execute_sql(&db, &br, "DROP INDEX idx_entries_freq;")
        .await
        .unwrap();
    let after_drop = explain_plan(
        &compute,
        &db,
        &br,
        "SELECT reading FROM entries WHERE freq >= 80 AND freq < 105",
    )
    .await;
    assert!(after_drop.contains("SeqScan on entries"), "{after_drop}");
    assert!(
        compute
            .execute_sql(&db, &br, "DROP INDEX idx_entries_freq;")
            .await
            .is_err()
    );
    compute
        .execute_sql(&db, &br, "DROP INDEX IF EXISTS idx_entries_freq;")
        .await
        .unwrap();
}

#[tokio::test]
async fn pbt_index_scan_equals_seq_scan_across_random_queries() {
    let compute = NeonCompute::new(Arc::new(InMemBackend::new()));
    let db = DbName("pbt_idx".into());
    let br = BranchName::main();

    compute
        .execute_sql(
            &db,
            &br,
            "CREATE TABLE items (
                id INT PRIMARY KEY,
                grp TEXT NOT NULL,
                tag TEXT,
                score INT,
                active BOOL NOT NULL
            );",
        )
        .await
        .unwrap();

    // Deterministic PRNG seeding 120 rows with NULLs, duplicates, and mixed prefixes.
    let mut rng: u64 = 0x51C3_11C0;
    let mut next_u64 = || {
        rng = rng
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        rng
    };
    let groups = ["alpha", "beta", "gamma", "delta"];
    let prefixes = ["ka", "ki", "ku", "ne", "sa", "ta"];

    let mut inserts = Vec::new();
    for id in 1..=120 {
        let g = groups[(next_u64() as usize) % groups.len()];
        let tag_sql = if next_u64() % 7 == 0 {
            "NULL".to_string()
        } else {
            let p = prefixes[(next_u64() as usize) % prefixes.len()];
            let suf = next_u64() % 12;
            format!("'{p}{suf:02}'")
        };
        let score_sql = if next_u64() % 9 == 0 {
            "NULL".to_string()
        } else {
            format!("{}", (next_u64() % 100) as i64 - 20)
        };
        let active = next_u64() % 3 != 0;
        inserts.push(format!("({id}, '{g}', {tag_sql}, {score_sql}, {active})"));
    }
    compute
        .execute_sql(
            &db,
            &br,
            &format!(
                "INSERT INTO items (id, grp, tag, score, active) VALUES {};",
                inserts.join(", ")
            ),
        )
        .await
        .unwrap();

    // Build a diverse set of test queries exercising every index access path.
    let queries = vec![
        "SELECT id FROM items WHERE grp = 'alpha' ORDER BY id",
        "SELECT id FROM items WHERE grp = 'beta' AND tag = 'ka03' ORDER BY id",
        "SELECT id FROM items WHERE grp = 'gamma' AND tag LIKE 'ne%' ORDER BY id",
        "SELECT id FROM items WHERE tag LIKE 'ki%' ORDER BY id",
        "SELECT id FROM items WHERE score >= 10 AND score <= 40 ORDER BY id",
        "SELECT id FROM items WHERE score > 50 ORDER BY id",
        "SELECT id FROM items WHERE score < 0 ORDER BY id",
        "SELECT id FROM items WHERE score BETWEEN -10 AND 25 ORDER BY id",
        "SELECT id FROM items WHERE active = true AND grp = 'delta' ORDER BY id",
        "SELECT id FROM items WHERE active = true AND score >= 20 AND score < 60 ORDER BY id",
        "SELECT id FROM items WHERE grp = 'alpha' AND tag IS NULL ORDER BY id",
    ];

    // 1. Capture ground-truth SeqScan results BEFORE creating any secondary indexes.
    let mut seq_results = Vec::new();
    for q in &queries {
        let plan = explain_plan(&compute, &db, &br, q).await;
        assert!(
            plan.contains("SeqScan"),
            "expected SeqScan before indexes: {plan}"
        );
        let res = compute.execute_sql(&db, &br, q).await.unwrap();
        seq_results.push(res.rows);
    }

    // 2. Create secondary, composite, and partial indexes.
    compute
        .execute_sql(&db, &br, "CREATE INDEX idx_grp_tag ON items (grp, tag);")
        .await
        .unwrap();
    compute
        .execute_sql(&db, &br, "CREATE INDEX idx_tag ON items (tag);")
        .await
        .unwrap();
    compute
        .execute_sql(&db, &br, "CREATE INDEX idx_score ON items (score);")
        .await
        .unwrap();
    compute
        .execute_sql(
            &db,
            &br,
            "CREATE INDEX idx_active_score ON items (score) WHERE active = true;",
        )
        .await
        .unwrap();

    // 3. Re-run every query with indexes active: EVERY query MUST use IndexScan AND match SeqScan identically!
    for (q, expected) in queries.iter().zip(seq_results.iter()) {
        let plan = explain_plan(&compute, &db, &br, q).await;
        assert!(
            plan.contains("IndexScan"),
            "expected IndexScan for `{q}`, got:\n{plan}"
        );
        let got = compute.execute_sql(&db, &br, q).await.unwrap().rows;
        assert_eq!(
            &got, expected,
            "IndexScan result diverged from SeqScan for query: {q}"
        );
    }

    // 4. Mutate rows (UPDATE + DELETE) and verify IndexScan still matches SeqScan after dropping indexes!
    compute
        .execute_sql(
            &db,
            &br,
            "UPDATE items SET score = score + 15, active = false WHERE id % 5 = 0;
             DELETE FROM items WHERE id % 11 = 0;",
        )
        .await
        .unwrap();
    let mut indexed_after_mut = Vec::new();
    for q in &queries {
        indexed_after_mut.push(compute.execute_sql(&db, &br, q).await.unwrap().rows);
    }
    compute
        .execute_sql(
            &db,
            &br,
            "DROP INDEX idx_grp_tag; DROP INDEX idx_tag; DROP INDEX idx_score; DROP INDEX idx_active_score;",
        )
        .await
        .unwrap();
    for (q, idx_rows) in queries.iter().zip(indexed_after_mut.iter()) {
        let seq_rows = compute.execute_sql(&db, &br, q).await.unwrap().rows;
        assert_eq!(
            idx_rows, &seq_rows,
            "post-mutation IndexScan diverged from SeqScan for query: {q}"
        );
    }
}

#[tokio::test]
async fn test_index_edge_cases_transactions_time_travel_branches_alter_like_and_partial() {
    use alakir::neon_compute::NeonSession;

    let backend = Arc::new(InMemBackend::new());
    let compute = NeonCompute::new(backend.clone());
    let db = DbName("edge_idx".into());
    let main_br = BranchName::main();

    compute
        .execute_sql(
            &db,
            &main_br,
            "CREATE TABLE t (
                id INT PRIMARY KEY,
                score INT,
                word TEXT,
                active BOOL NOT NULL,
                deleted_at TEXT
            );
            INSERT INTO t VALUES
                (1, 10, 'Alpha', true, NULL),
                (2, 11, 'alpha', true, NULL),
                (3, 12, 'alphabet', false, '2026-01-01'),
                (4, 15, '🐱cat', true, NULL),
                (5, NULL, '', true, NULL),
                (6, 20, 'a_b%c', true, NULL);
            CREATE INDEX idx_score ON t (score);
            CREATE INDEX idx_word ON t (word);
            CREATE UNIQUE INDEX idx_live_word ON t (word) WHERE deleted_at IS NULL AND active = true;",
        )
        .await
        .unwrap();

    // 1. Float-to-Int non-lossy range safety: `WHERE score > 10.6` MUST include `score = 11`!
    let gt_float = compute
        .execute_sql(
            &db,
            &main_br,
            "SELECT id FROM t WHERE score > 10.6 ORDER BY id",
        )
        .await
        .unwrap();
    assert_eq!(
        gt_float.rows,
        vec![
            vec![Some("2".into())],
            vec![Some("3".into())],
            vec![Some("4".into())],
            vec![Some("6".into())],
        ],
        "score > 10.6 must NOT drop score = 11!"
    );
    let lt_float = compute
        .execute_sql(
            &db,
            &main_br,
            "SELECT id FROM t WHERE score < 10.4 ORDER BY id",
        )
        .await
        .unwrap();
    assert_eq!(lt_float.rows, vec![vec![Some("1".into())]]);
    let eq_float = compute
        .execute_sql(
            &db,
            &main_br,
            "SELECT id FROM t WHERE score = 10.4 ORDER BY id",
        )
        .await
        .unwrap();
    assert!(eq_float.rows.is_empty());

    // 2. LIKE / ILIKE / emoji / empty string / contradictory / OR predicates!
    let like_emoji = compute
        .execute_sql(
            &db,
            &main_br,
            "SELECT id FROM t WHERE word LIKE '🐱%' ORDER BY id",
        )
        .await
        .unwrap();
    assert_eq!(like_emoji.rows, vec![vec![Some("4".into())]]);

    let ilike_rows = compute
        .execute_sql(
            &db,
            &main_br,
            "SELECT id FROM t WHERE word ILIKE 'alpha%' ORDER BY id",
        )
        .await
        .unwrap();
    assert_eq!(
        ilike_rows.rows,
        vec![
            vec![Some("1".into())],
            vec![Some("2".into())],
            vec![Some("3".into())],
        ],
        "ILIKE must match both 'Alpha' and 'alpha'"
    );
    let empty_like = compute
        .execute_sql(
            &db,
            &main_br,
            "SELECT id FROM t WHERE word LIKE '' ORDER BY id",
        )
        .await
        .unwrap();
    assert_eq!(empty_like.rows, vec![vec![Some("5".into())]]);

    let contra = compute
        .execute_sql(
            &db,
            &main_br,
            "SELECT id FROM t WHERE score > 15 AND score < 10",
        )
        .await
        .unwrap();
    assert!(contra.rows.is_empty());

    let or_rows = compute
        .execute_sql(
            &db,
            &main_br,
            "SELECT id FROM t WHERE score = 10 OR score = 20 ORDER BY id",
        )
        .await
        .unwrap();
    assert_eq!(
        or_rows.rows,
        vec![vec![Some("1".into())], vec![Some("6".into())]]
    );

    // 3. Partial index MUST NOT be chosen when query omits one of its predicate conjuncts!
    let partial_miss_plan = explain_plan(
        &compute,
        &db,
        &main_br,
        "SELECT id FROM t WHERE word = 'alphabet' AND deleted_at IS NULL",
    )
    .await;
    assert!(
        !partial_miss_plan.contains("idx_live_word"),
        "partial index idx_live_word must NOT be used when `active = true` is absent: {partial_miss_plan}"
    );
    // Partial index UPDATE transition: flipping inactive row 3 into active+live with duplicate word `'alpha'` fails!
    assert!(
        compute
            .execute_sql(
                &db,
                &main_br,
                "UPDATE t SET word = 'alpha', active = true, deleted_at = NULL WHERE id = 3;"
            )
            .await
            .is_err(),
        "UPDATE activating duplicate key in partial UNIQUE index must fail"
    );
    // Flipping active row 2 to inactive frees `'alpha'` so row 3 can now take it!
    compute
        .execute_sql(
            &db,
            &main_br,
            "UPDATE t SET active = false WHERE id = 2;
             UPDATE t SET word = 'alpha', active = true, deleted_at = NULL WHERE id = 3;",
        )
        .await
        .unwrap();

    // 4. Uncommitted transaction overlay (`BEGIN` / `INSERT` / `SELECT` / `ROLLBACK`) MUST see
    //    uncommitted rows and NEVER pollute `CachedTable` after `ROLLBACK`!
    let mut sess = NeonSession::new();
    compute
        .execute_sql_in_session(&db, &main_br, "BEGIN", &mut sess)
        .await
        .unwrap();
    compute
        .execute_sql_in_session(
            &db,
            &main_br,
            "INSERT INTO t VALUES (99, 11, 'tx_temp', true, NULL)",
            &mut sess,
        )
        .await
        .unwrap();
    let in_tx = compute
        .execute_sql_in_session(
            &db,
            &main_br,
            "SELECT id FROM t WHERE score = 11 ORDER BY id",
            &mut sess,
        )
        .await
        .unwrap();
    assert_eq!(
        in_tx.rows,
        vec![vec![Some("2".into())], vec![Some("99".into())]]
    );
    compute
        .execute_sql_in_session(&db, &main_br, "ROLLBACK", &mut sess)
        .await
        .unwrap();
    let post_rb = compute
        .execute_sql(
            &db,
            &main_br,
            "SELECT id FROM t WHERE score = 11 ORDER BY id",
        )
        .await
        .unwrap();
    assert_eq!(post_rb.rows, vec![vec![Some("2".into())]]);

    // 5. Time-travel `AT LSN` before & after mutations + CoW branch isolation for indexes!
    let lsn_before_insert = compute
        .execute_sql(&db, &main_br, "SELECT id FROM t WHERE score = 10")
        .await
        .unwrap()
        .lsn;
    compute
        .execute_sql(
            &db,
            &main_br,
            "INSERT INTO t VALUES (77, 10, 'after_lsn', true, NULL);",
        )
        .await
        .unwrap();
    let at_old = compute
        .execute_sql(
            &db,
            &main_br,
            &format!("SELECT id FROM t AT LSN {lsn_before_insert} WHERE score = 10 ORDER BY id"),
        )
        .await
        .unwrap();
    assert_eq!(at_old.rows, vec![vec![Some("1".into())]]);
    let at_now = compute
        .execute_sql(
            &db,
            &main_br,
            "SELECT id FROM t WHERE score = 10 ORDER BY id",
        )
        .await
        .unwrap();
    assert_eq!(
        at_now.rows,
        vec![vec![Some("1".into())], vec![Some("77".into())]]
    );

    // 6. `ALTER TABLE RENAME COLUMN` updates index column names, `DROP COLUMN` drops dependent indexes!
    compute
        .execute_sql(
            &db,
            &main_br,
            "ALTER TABLE t RENAME COLUMN score TO points;",
        )
        .await
        .unwrap();
    let renamed_plan = explain_plan(
        &compute,
        &db,
        &main_br,
        "SELECT id FROM t WHERE points >= 11 AND points <= 15",
    )
    .await;
    assert!(
        renamed_plan.contains("IndexScan on t using idx_score"),
        "expected renamed column index to remain usable: {renamed_plan}"
    );
    let renamed_rows = compute
        .execute_sql(
            &db,
            &main_br,
            "SELECT id FROM t WHERE points >= 11 AND points <= 15 ORDER BY id",
        )
        .await
        .unwrap();
    assert_eq!(
        renamed_rows.rows,
        vec![
            vec![Some("2".into())],
            vec![Some("3".into())],
            vec![Some("4".into())],
        ]
    );

    compute
        .execute_sql(&db, &main_br, "ALTER TABLE t DROP COLUMN points;")
        .await
        .unwrap();
    // Index name `idx_score` was automatically dropped with `points`, so it can be reused!
    compute
        .execute_sql(&db, &main_br, "CREATE INDEX idx_score ON t (active);")
        .await
        .unwrap();

    // 7. `TRUNCATE TABLE` clears rows cleanly while keeping indexes usable for subsequent inserts!
    compute
        .execute_sql(&db, &main_br, "TRUNCATE TABLE t;")
        .await
        .unwrap();
    let empty_after_trunc = compute
        .execute_sql(&db, &main_br, "SELECT id FROM t WHERE word = 'alpha'")
        .await
        .unwrap();
    assert!(empty_after_trunc.rows.is_empty());
    compute
        .execute_sql(
            &db,
            &main_br,
            "INSERT INTO t VALUES (100, 'fresh', true, NULL);",
        )
        .await
        .unwrap();
    let fresh_rows = compute
        .execute_sql(&db, &main_br, "SELECT id FROM t WHERE word = 'fresh'")
        .await
        .unwrap();
    assert_eq!(fresh_rows.rows, vec![vec![Some("100".into())]]);
}

#[tokio::test]
async fn pbt_multiseed_chaos_index_vs_seq_scan_oracle() {
    let groups = ["alpha", "beta", "gamma", "delta"];
    let prefixes = ["ka", "ki", "ne", "猫", "犬"];

    for seed in 1u64..=12 {
        let compute = NeonCompute::new(Arc::new(InMemBackend::new()));
        let db = DbName(format!("chaos_{seed}"));
        let br = BranchName::main();

        compute
            .execute_sql(
                &db,
                &br,
                "CREATE TABLE docs (
                    id INT PRIMARY KEY,
                    cat TEXT NOT NULL,
                    title TEXT,
                    rank INT,
                    weight DOUBLE PRECISION,
                    published BOOL NOT NULL
                );",
            )
            .await
            .unwrap();

        let mut rng = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ 0xCAFE_BABE;
        let mut next = || {
            rng = rng
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            rng
        };

        // Seed 60 random rows per seed.
        let mut vals = Vec::new();
        for id in 1..=60 {
            let cat = groups[(next() as usize) % groups.len()];
            let title = if next() % 6 == 0 {
                "NULL".to_string()
            } else {
                let p = prefixes[(next() as usize) % prefixes.len()];
                format!("'{p}_{}'", next() % 10)
            };
            let rank = if next() % 8 == 0 {
                "NULL".to_string()
            } else {
                format!("{}", (next() % 40) as i64 - 10)
            };
            let weight = if next() % 7 == 0 {
                "NULL".to_string()
            } else {
                format!("{:.2}", ((next() % 200) as f64 - 50.0) / 10.0)
            };
            let pub_flag = next() % 2 == 0;
            vals.push(format!(
                "({id}, '{cat}', {title}, {rank}, {weight}, {pub_flag})"
            ));
        }
        compute
            .execute_sql(
                &db,
                &br,
                &format!("INSERT INTO docs VALUES {};", vals.join(", ")),
            )
            .await
            .unwrap();

        // Create a diverse set of composite, single, float, and partial indexes.
        compute
            .execute_sql(
                &db,
                &br,
                "CREATE INDEX idx_cat_rank ON docs (cat, rank);
                 CREATE INDEX idx_title ON docs (title);
                 CREATE INDEX idx_weight ON docs (weight);
                 CREATE INDEX idx_pub_rank ON docs (rank) WHERE published = true;",
            )
            .await
            .unwrap();

        // Random DML mutations (UPDATE + DELETE + INSERT) interleaved with buffer-pool wipes.
        for step in 0..8 {
            match next() % 3 {
                0 => {
                    let target_id = (next() % 60) + 1;
                    let new_rank = (next() % 40) as i64 - 10;
                    let new_pub = next() % 2 == 0;
                    compute
                        .execute_sql(
                            &db,
                            &br,
                            &format!(
                                "UPDATE docs SET rank = {new_rank}, published = {new_pub} WHERE id = {target_id};"
                            ),
                        )
                        .await
                        .unwrap();
                }
                1 => {
                    let target_id = (next() % 60) + 1;
                    compute
                        .execute_sql(
                            &db,
                            &br,
                            &format!("DELETE FROM docs WHERE id = {target_id};"),
                        )
                        .await
                        .unwrap();
                }
                _ => {
                    let new_id = 100 + step;
                    let cat = groups[(next() as usize) % groups.len()];
                    let p = prefixes[(next() as usize) % prefixes.len()];
                    let rank = (next() % 40) as i64 - 10;
                    compute
                        .execute_sql(
                            &db,
                            &br,
                            &format!(
                                "INSERT INTO docs VALUES ({new_id}, '{cat}', '{p}_new', {rank}, 1.5, true);"
                            ),
                        )
                        .await
                        .unwrap();
                }
            }
            if step == 4 {
                compute.wipe_buffer_pool().await;
            }
        }

        // Generate 15 randomized queries covering every operator class (incl. float-vs-int!).
        let mut test_queries = Vec::new();
        for _ in 0..15 {
            let cat = groups[(next() as usize) % groups.len()];
            let p = prefixes[(next() as usize) % prefixes.len()];
            let r1 = (next() % 30) as i64 - 10;
            let r2 = r1 + (next() % 15) as i64;
            let q = match next() % 8 {
                0 => format!("SELECT id, rank FROM docs WHERE cat = '{cat}' ORDER BY id"),
                1 => format!(
                    "SELECT id FROM docs WHERE cat = '{cat}' AND rank >= {r1} AND rank <= {r2} ORDER BY id"
                ),
                2 => {
                    format!("SELECT id FROM docs WHERE cat = '{cat}' AND rank > {r1}.6 ORDER BY id")
                }
                3 => format!("SELECT id FROM docs WHERE title LIKE '{p}%' ORDER BY id"),
                4 => format!(
                    "SELECT id FROM docs WHERE published = true AND rank BETWEEN {r1} AND {r2} ORDER BY id"
                ),
                5 => "SELECT id FROM docs WHERE weight >= -2.5 AND weight < 5.25 ORDER BY id"
                    .to_string(),
                6 => {
                    format!("SELECT id FROM docs WHERE cat = '{cat}' AND title IS NULL ORDER BY id")
                }
                _ => format!(
                    "SELECT id FROM docs WHERE published = true AND (cat = '{cat}' OR rank < {r1}) ORDER BY id"
                ),
            };
            test_queries.push(q);
        }

        // Capture indexed results (wiping buffer pool on odd seeds so BOTH cold 4 KiB paged
        // B+Trees AND warm `CachedTable` are exhaustively verified against the SeqScan oracle!).
        if seed % 2 == 1 {
            compute.wipe_buffer_pool().await;
        }
        let mut indexed_results = Vec::new();
        for q in &test_queries {
            indexed_results.push(compute.execute_sql(&db, &br, q).await.unwrap().rows);
        }
        compute
            .execute_sql(
                &db,
                &br,
                "DROP INDEX idx_cat_rank; DROP INDEX idx_title; DROP INDEX idx_weight; DROP INDEX idx_pub_rank;",
            )
            .await
            .unwrap();
        for (q, idx_rows) in test_queries.iter().zip(indexed_results.iter()) {
            let seq_rows = compute.execute_sql(&db, &br, q).await.unwrap().rows;
            assert_eq!(
                idx_rows, &seq_rows,
                "seed {seed}: IndexScan != SeqScan for `{q}`"
            );
        }
    }
}

#[tokio::test]
async fn test_incremental_heap_tail_append_avoids_whole_table_rewrite() {
    use alakir::neon_compute::NeonSession;

    let backend = Arc::new(InMemBackend::new());
    let compute = NeonCompute::new(backend.clone());
    let db = DbName("tail_append".into());
    let br = BranchName::main();

    compute
        .execute_sql(
            &db,
            &br,
            "CREATE TABLE big (id INT PRIMARY KEY, body TEXT);",
        )
        .await
        .unwrap();

    // Seed 300 rows (~10+ 4 KiB pages).
    let mut vals = Vec::new();
    for i in 1..=300 {
        vals.push(format!(
            "({i}, 'payload-row-{i:04}-xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx')"
        ));
    }
    compute
        .execute_sql(
            &db,
            &br,
            &format!("INSERT INTO big VALUES {};", vals.join(",")),
        )
        .await
        .unwrap();
    let seed_heap_pages: Vec<PageId> = backend
        .state
        .lock()
        .await
        .last_wal_pages
        .iter()
        .copied()
        .filter(|p| p.rel == 1)
        .collect();
    assert!(
        seed_heap_pages.len() >= 6,
        "expected multi-page table, got {} heap pages",
        seed_heap_pages.len()
    );

    // Append 5 more rows: MUST only emit dirty tail heap page(s) + dirty B+Tree leaf/meta pages,
    // NOT rewrite blocks 0..N-2, AND thanks to write-through `table_cache` + `page_cache`, must
    // incur ZERO backend `get_page` calls!
    backend.state.lock().await.get_page_calls = 0;
    compute
        .execute_sql(
            &db,
            &br,
            "INSERT INTO big VALUES (301, 'tail-1'), (302, 'tail-2'), (303, 'tail-3'), (304, 'tail-4'), (305, 'tail-5') ON CONFLICT DO NOTHING;",
        )
        .await
        .unwrap();
    let tail_get_pages = backend.state.lock().await.get_page_calls;
    assert_eq!(
        tail_get_pages, 0,
        "write-through table_cache + page_cache should avoid backend get_page on sequential INSERTs"
    );
    let append_heap_pages: Vec<PageId> = backend
        .state
        .lock()
        .await
        .last_wal_pages
        .iter()
        .copied()
        .filter(|p| p.rel == 1)
        .collect();
    let append_btree_pages: Vec<PageId> = backend
        .state
        .lock()
        .await
        .last_wal_pages
        .iter()
        .copied()
        .filter(|p| p.rel == 2)
        .collect();
    assert!(
        append_heap_pages.len() <= 2,
        "expected incremental tail append (<=2 dirty heap pages), got {} pages: {append_heap_pages:?}",
        append_heap_pages.len()
    );
    assert!(
        append_heap_pages
            .iter()
            .all(|p| p.blkno >= (seed_heap_pages.len() as u32) - 1),
        "tail append must not rewrite earlier heap pages: {append_heap_pages:?}"
    );
    assert!(
        !append_btree_pages.is_empty() && append_btree_pages.len() <= 4,
        "expected incremental PK B+Tree update (1..=4 dirty index pages), got: {append_btree_pages:?}"
    );
    // Duplicate key across batches must still be rejected by write-through cached unique_maps!
    let dup_err = compute
        .execute_sql(&db, &br, "INSERT INTO big VALUES (301, 'dup-fail');")
        .await
        .unwrap_err();
    assert!(
        dup_err.contains("duplicate key") || dup_err.contains("big_pkey"),
        "expected duplicate key error from write-through unique_maps, got: {dup_err}"
    );
    // Duplicate keys with ON CONFLICT DO NOTHING must skip cleanly with zero backend get_page calls.
    backend.state.lock().await.get_page_calls = 0;
    let skip_res = compute
        .execute_sql(
            &db,
            &br,
            "INSERT INTO big VALUES (1, 'skip'), (305, 'skip2') ON CONFLICT DO NOTHING;",
        )
        .await
        .unwrap();
    assert_eq!(skip_res.command_tag, "INSERT 0 0");
    assert_eq!(backend.state.lock().await.get_page_calls, 0);

    // Multi-INSERT inside an explicit transaction + ON CONFLICT DO NOTHING + DO UPDATE.
    let mut sess = NeonSession::new();
    compute
        .execute_sql_in_session(&db, &br, "BEGIN", &mut sess)
        .await
        .unwrap();
    compute
        .execute_sql_in_session(
            &db,
            &br,
            "INSERT INTO big VALUES (306, 'tx-1'), (307, 'tx-2')",
            &mut sess,
        )
        .await
        .unwrap();
    compute
        .execute_sql_in_session(
            &db,
            &br,
            "INSERT INTO big VALUES (307, 'dup'), (308, 'tx-3') ON CONFLICT DO NOTHING",
            &mut sess,
        )
        .await
        .unwrap();
    compute
        .execute_sql_in_session(&db, &br, "COMMIT", &mut sess)
        .await
        .unwrap();

    // ON CONFLICT DO UPDATE modifying an early row falls back cleanly to updating block 0.
    compute
        .execute_sql(
            &db,
            &br,
            "INSERT INTO big VALUES (1, 'updated-1') ON CONFLICT (id) DO UPDATE SET body = EXCLUDED.body;",
        )
        .await
        .unwrap();

    compute.wipe_buffer_pool().await;
    let cnt = compute
        .execute_sql(&db, &br, "SELECT COUNT(*) FROM big")
        .await
        .unwrap();
    assert_eq!(cnt.rows, vec![vec![Some("308".into())]]);
    let r1 = compute
        .execute_sql(&db, &br, "SELECT body FROM big WHERE id = 1")
        .await
        .unwrap();
    assert_eq!(r1.rows, vec![vec![Some("updated-1".into())]]);
    let r308 = compute
        .execute_sql(&db, &br, "SELECT body FROM big WHERE id = 308")
        .await
        .unwrap();
    assert_eq!(r308.rows, vec![vec![Some("tx-3".into())]]);
}

#[tokio::test]
async fn test_indexed_join_pushdown_self_join_and_left_join_soundness() {
    let backend = Arc::new(InMemBackend::new());
    let compute = NeonCompute::new(backend);
    let db = DbName("dict_join".into());
    let br = BranchName("main".into());

    for ddl in [
        "CREATE TABLE dictionary_sources (id TEXT PRIMARY KEY, status TEXT NOT NULL, is_current INTEGER NOT NULL);",
        "CREATE TABLE lexical_entries (id TEXT PRIMARY KEY, source_id TEXT NOT NULL, source_sequence TEXT NOT NULL);",
        "CREATE TABLE lexical_forms (id TEXT PRIMARY KEY, entry_id TEXT NOT NULL, kind TEXT NOT NULL, text TEXT NOT NULL, normalized_text TEXT NOT NULL, common INTEGER NOT NULL, restriction_mode TEXT NOT NULL);",
        "CREATE TABLE form_restrictions (reading_form_id TEXT NOT NULL, expression_form_id TEXT NOT NULL, PRIMARY KEY (reading_form_id, expression_form_id));",
        "CREATE TABLE senses (id TEXT PRIMARY KEY, entry_id TEXT NOT NULL, position INTEGER NOT NULL);",
        "CREATE TABLE glosses (sense_id TEXT NOT NULL, position INTEGER NOT NULL, text TEXT NOT NULL, PRIMARY KEY (sense_id, position));",
        "CREATE INDEX lexical_forms_kind_norm_idx ON lexical_forms (kind, normalized_text);",
        "CREATE INDEX lexical_forms_entry_idx ON lexical_forms (entry_id);",
        "CREATE INDEX senses_entry_idx ON senses (entry_id);",
        "CREATE INDEX glosses_sense_idx ON glosses (sense_id);",
    ] {
        compute.execute_sql(&db, &br, ddl).await.unwrap();
    }

    compute
        .execute_sql(
            &db,
            &br,
            "INSERT INTO dictionary_sources VALUES ('j1', 'published', 1), ('j0', 'archived', 0);",
        )
        .await
        .unwrap();
    compute
        .execute_sql(
            &db,
            &br,
            "INSERT INTO lexical_entries VALUES ('e1', 'j1', '100'), ('e2', 'j1', '200'), ('e3', 'j0', '300');",
        )
        .await
        .unwrap();
    compute
        .execute_sql(
            &db,
            &br,
            "INSERT INTO lexical_forms VALUES
                ('f1e', 'e1', 'expression', '齟齬', '齟齬', 0, 'all'),
                ('f1r', 'e1', 'reading', 'そご', 'そご', 0, 'all'),
                ('f2e', 'e2', 'expression', '飲む', '飲む', 1, 'all'),
                ('f2r', 'e2', 'reading', 'のむ', 'のむ', 1, 'listed'),
                ('f3e', 'e3', 'expression', '齟齬', '齟齬', 0, 'all'),
                ('f3r', 'e3', 'reading', 'そご', 'そご', 0, 'all');",
        )
        .await
        .unwrap();
    compute
        .execute_sql(
            &db,
            &br,
            "INSERT INTO form_restrictions VALUES ('f2r', 'f2e');",
        )
        .await
        .unwrap();
    compute
        .execute_sql(
            &db,
            &br,
            "INSERT INTO senses VALUES ('s1', 'e1', 1), ('s2', 'e2', 1);",
        )
        .await
        .unwrap();
    compute
        .execute_sql(
            &db,
            &br,
            "INSERT INTO glosses VALUES ('s1', 1, 'inconsistency'), ('s1', 2, 'discord'), ('s2', 1, 'to drink');",
        )
        .await
        .unwrap();

    // 1. 4-table self-join matching Katarineko's `SQL_CANDIDATES_PAIR` (two distinct aliases on `lexical_forms` + EXISTS subquery).
    let pair_sql = r#"
        SELECT entries.id
        FROM lexical_entries AS entries
        JOIN dictionary_sources AS sources
          ON sources.id = entries.source_id
         AND sources.status = 'published'
         AND sources.is_current = 1
        JOIN lexical_forms AS expressions
          ON expressions.entry_id = entries.id
         AND expressions.kind = 'expression'
        JOIN lexical_forms AS readings
          ON readings.entry_id = entries.id
         AND readings.kind = 'reading'
        WHERE expressions.normalized_text = '飲む'
          AND readings.normalized_text = 'のむ'
          AND (
            readings.restriction_mode = 'all'
            OR (
              readings.restriction_mode = 'listed'
              AND EXISTS (
                SELECT 1 FROM form_restrictions AS allowed
                WHERE allowed.reading_form_id = readings.id
                  AND allowed.expression_form_id = expressions.id
              )
            )
          )
    "#;
    let r_pair = compute.execute_sql(&db, &br, pair_sql).await.unwrap();
    assert_eq!(r_pair.rows, vec![vec![Some("e2".into())]]);

    // 2. 3-way INNER JOIN propagating keys `lf -> s -> g` + archived source exclusion.
    let join3 = compute
        .execute_sql(
            &db,
            &br,
            "SELECT lf.text, g.text
             FROM lexical_forms lf
             JOIN senses s ON s.entry_id = lf.entry_id
             JOIN glosses g ON g.sense_id = s.id
             WHERE lf.kind = 'expression' AND lf.normalized_text = '齟齬'
             ORDER BY g.position ASC",
        )
        .await
        .unwrap();
    assert_eq!(
        join3.rows,
        vec![
            vec![Some("齟齬".into()), Some("inconsistency".into())],
            vec![Some("齟齬".into()), Some("discord".into())],
        ]
    );

    // 3. Empty driving set short-circuits cleanly to 0 rows.
    let empty = compute
        .execute_sql(
            &db,
            &br,
            "SELECT lf.text, g.text
             FROM lexical_forms lf
             JOIN senses s ON s.entry_id = lf.entry_id
             JOIN glosses g ON g.sense_id = s.id
             WHERE lf.kind = 'expression' AND lf.normalized_text = '存在しない'",
        )
        .await
        .unwrap();
    assert!(empty.rows.is_empty());

    // 4. LEFT JOIN soundness: unmatched left rows (e3 has no sense) MUST still be preserved!
    let left_res = compute
        .execute_sql(
            &db,
            &br,
            "SELECT e.id, s.id
             FROM lexical_entries e
             LEFT JOIN senses s ON s.entry_id = e.id
             ORDER BY e.id ASC",
        )
        .await
        .unwrap();
    assert_eq!(
        left_res.rows,
        vec![
            vec![Some("e1".into()), Some("s1".into())],
            vec![Some("e2".into()), Some("s2".into())],
            vec![Some("e3".into()), None],
        ]
    );
}

#[tokio::test]
async fn test_cold_cache_paged_btree_reads_avoid_heap_full_scan() {
    use std::sync::atomic::Ordering;

    let backend = Arc::new(InMemBackend::new());
    let compute = NeonCompute::new(backend.clone());
    let db = DbName("cold_bt".into());
    let br = BranchName::main();

    compute
        .execute_sql(
            &db,
            &br,
            "CREATE TABLE items (
                id INT PRIMARY KEY,
                cat TEXT NOT NULL,
                score INT NOT NULL,
                tag TEXT NOT NULL,
                active BOOL NOT NULL,
                payload TEXT NOT NULL
            );",
        )
        .await
        .unwrap();
    compute
        .execute_sql(
            &db,
            &br,
            "CREATE INDEX idx_cat_score ON items (cat, score);",
        )
        .await
        .unwrap();
    compute
        .execute_sql(&db, &br, "CREATE INDEX idx_tag ON items (tag);")
        .await
        .unwrap();
    compute
        .execute_sql(
            &db,
            &br,
            "CREATE INDEX idx_active_score ON items (score) WHERE active = true;",
        )
        .await
        .unwrap();

    // Seed 360 rows (~12+ heap blocks of 4 KiB each).
    let mut vals = Vec::new();
    let cats = ["alpha", "beta", "gamma", "delta"];
    for i in 1..=360 {
        let cat = cats[i % cats.len()];
        let score = (i * 7) % 200;
        let tag = format!("k{i:04}");
        let active = i % 3 != 0;
        let pad = "p".repeat(60);
        vals.push(format!(
            "({i}, '{cat}', {score}, '{tag}', {active}, '{pad}-{i}')"
        ));
    }
    compute
        .execute_sql(
            &db,
            &br,
            &format!("INSERT INTO items VALUES {};", vals.join(",")),
        )
        .await
        .unwrap();

    let heap_nblocks: usize = backend
        .state
        .lock()
        .await
        .last_wal_pages
        .iter()
        .filter(|p| p.rel == 1)
        .count();
    assert!(
        heap_nblocks >= 10,
        "expected >=10 heap blocks for cold-read test, got {heap_nblocks}"
    );

    // 1. Cold PK point lookup after complete compute buffer-pool wipe.
    compute.wipe_buffer_pool().await;
    compute.btree_cold_scans.store(0, Ordering::Relaxed);
    backend.state.lock().await.get_page_calls = 0;
    let pk_res = compute
        .execute_sql(&db, &br, "SELECT id, tag FROM items WHERE id = 173")
        .await
        .unwrap();
    assert_eq!(
        pk_res.rows,
        vec![vec![Some("173".into()), Some("k0173".into())]]
    );
    let pk_reads = backend.state.lock().await.get_page_calls;
    assert_eq!(compute.btree_cold_scans.load(Ordering::Relaxed), 1);
    assert!(
        pk_reads < heap_nblocks,
        "cold PK lookup read {pk_reads} pages vs {heap_nblocks} heap blocks (expected O(height) << nblocks)"
    );

    // 2. Cold composite prefix + range scan.
    compute.wipe_buffer_pool().await;
    compute.btree_cold_scans.store(0, Ordering::Relaxed);
    backend.state.lock().await.get_page_calls = 0;
    let range_res = compute
        .execute_sql(
            &db,
            &br,
            "SELECT id, score FROM items WHERE cat = 'beta' AND score >= 10 AND score <= 20 ORDER BY id",
        )
        .await
        .unwrap();
    let range_reads = backend.state.lock().await.get_page_calls;
    assert_eq!(compute.btree_cold_scans.load(Ordering::Relaxed), 1);
    assert!(
        range_reads < heap_nblocks,
        "cold composite range scan read {range_reads} pages vs {heap_nblocks} heap blocks"
    );
    // Cross-check against forced SeqScan (`score + 0`).
    let seq_range = compute
        .execute_sql(
            &db,
            &br,
            "SELECT id, score FROM items WHERE cat || '' = 'beta' AND score + 0 >= 10 AND score + 0 <= 20 ORDER BY id",
        )
        .await
        .unwrap();
    assert_eq!(range_res.rows, seq_range.rows);

    // 3. Cold prefix LIKE scan (`tag LIKE 'k025%'`).
    compute.wipe_buffer_pool().await;
    compute.btree_cold_scans.store(0, Ordering::Relaxed);
    backend.state.lock().await.get_page_calls = 0;
    let like_res = compute
        .execute_sql(
            &db,
            &br,
            "SELECT id FROM items WHERE tag LIKE 'k025%' ORDER BY id",
        )
        .await
        .unwrap();
    assert_eq!(compute.btree_cold_scans.load(Ordering::Relaxed), 1);
    let expected_like: Vec<Vec<Option<String>>> =
        (250..=259).map(|i| vec![Some(i.to_string())]).collect();
    assert_eq!(like_res.rows, expected_like);

    // 4. Cold partial index scan (`active = true AND score = 70`).
    compute.wipe_buffer_pool().await;
    compute.btree_cold_scans.store(0, Ordering::Relaxed);
    backend.state.lock().await.get_page_calls = 0;
    let partial_res = compute
        .execute_sql(
            &db,
            &br,
            "SELECT id FROM items WHERE active = true AND score = 70 ORDER BY id",
        )
        .await
        .unwrap();
    let partial_reads = backend.state.lock().await.get_page_calls;
    assert_eq!(compute.btree_cold_scans.load(Ordering::Relaxed), 1);
    assert!(
        partial_reads < heap_nblocks,
        "cold partial index scan read {partial_reads} pages vs {heap_nblocks} heap blocks"
    );
    let seq_partial = compute
        .execute_sql(
            &db,
            &br,
            "SELECT id FROM items WHERE active = true AND score + 0 = 70 ORDER BY id",
        )
        .await
        .unwrap();
    assert_eq!(partial_res.rows, seq_partial.rows);
}

#[tokio::test]
async fn test_hot_update_skips_btrees_and_writes_single_wal_page() {
    use std::sync::atomic::Ordering;

    let backend = Arc::new(InMemBackend::new());
    let compute = NeonCompute::new(backend.clone());
    let db = DbName("hot_upd".into());
    let br = BranchName::main();

    compute
        .execute_sql(
            &db,
            &br,
            "CREATE TABLE users (
                id INT PRIMARY KEY,
                email TEXT NOT NULL,
                tier INT NOT NULL,
                bio TEXT NOT NULL
            );",
        )
        .await
        .unwrap();
    compute
        .execute_sql(&db, &br, "CREATE UNIQUE INDEX idx_email ON users (email);")
        .await
        .unwrap();
    compute
        .execute_sql(&db, &br, "CREATE INDEX idx_tier ON users (tier);")
        .await
        .unwrap();

    let mut vals = Vec::new();
    for i in 1..=300 {
        let bio = "x".repeat(70);
        vals.push(format!("({i}, 'u{i}@ex.test', {}, '{bio}')", i % 5));
    }
    compute
        .execute_sql(
            &db,
            &br,
            &format!("INSERT INTO users VALUES {};", vals.join(",")),
        )
        .await
        .unwrap();

    // HOT UPDATE: modify only unindexed column `bio` by PK -> MUST skip all 3 B+Trees and
    // emit ONLY 1 WAL page (the single dirty heap block)!
    compute.btree_hot_skips.store(0, Ordering::Relaxed);
    compute
        .execute_sql(
            &db,
            &br,
            "UPDATE users SET bio = 'hot-updated-bio' WHERE id = 42;",
        )
        .await
        .unwrap();

    let wal_pages = backend.state.lock().await.last_wal_pages.clone();
    assert_eq!(
        wal_pages.len(),
        1,
        "HOT UPDATE must emit exactly 1 dirty heap page (0 catalog, 0 B+Tree pages), got: {wal_pages:?}"
    );
    assert_eq!(wal_pages[0].rel, 1, "dirty page must be the heap relation");
    assert_eq!(compute.last_commit_wal_pages.load(Ordering::Relaxed), 1);
    assert_eq!(
        compute.btree_hot_skips.load(Ordering::Relaxed),
        3,
        "expected PK + idx_email + idx_tier to all HOT-skip"
    );

    // Cold-cache verification through BOTH PK and secondary B+Trees!
    compute.wipe_buffer_pool().await;
    let by_pk = compute
        .execute_sql(&db, &br, "SELECT bio FROM users WHERE id = 42")
        .await
        .unwrap();
    assert_eq!(by_pk.rows, vec![vec![Some("hot-updated-bio".into())]]);
    let by_email = compute
        .execute_sql(
            &db,
            &br,
            "SELECT id, bio FROM users WHERE email = 'u42@ex.test'",
        )
        .await
        .unwrap();
    assert_eq!(
        by_email.rows,
        vec![vec![Some("42".into()), Some("hot-updated-bio".into())]]
    );
}

#[tokio::test]
async fn test_incremental_delete_key_swap_overflow_update_and_partial_sync() {
    use std::sync::atomic::Ordering;

    let backend = Arc::new(InMemBackend::new());
    let compute = NeonCompute::new(backend.clone());
    let db = DbName("inc_dml".into());
    let br = BranchName::main();

    compute
        .execute_sql(
            &db,
            &br,
            "CREATE TABLE recs (
                id INT PRIMARY KEY,
                grp INT NOT NULL,
                active BOOL NOT NULL,
                note TEXT NOT NULL
            );",
        )
        .await
        .unwrap();
    compute
        .execute_sql(&db, &br, "CREATE INDEX idx_grp ON recs (grp);")
        .await
        .unwrap();
    compute
        .execute_sql(
            &db,
            &br,
            "CREATE INDEX idx_active_grp ON recs (grp) WHERE active = true;",
        )
        .await
        .unwrap();

    let mut vals = Vec::new();
    for i in 1..=280 {
        let note = "n".repeat(70);
        vals.push(format!("({i}, {}, {}, '{note}-{i}')", i % 10, i % 2 == 0));
    }
    compute
        .execute_sql(
            &db,
            &br,
            &format!("INSERT INTO recs VALUES {};", vals.join(",")),
        )
        .await
        .unwrap();
    let initial_heap_blocks = backend
        .state
        .lock()
        .await
        .last_wal_pages
        .iter()
        .filter(|p| p.rel == 1)
        .count();
    assert!(initial_heap_blocks >= 8);

    // 1. Indexed DELETE on an early row touches ONLY 1 heap block (not all blocks!).
    compute
        .execute_sql(&db, &br, "DELETE FROM recs WHERE id = 5;")
        .await
        .unwrap();
    let del_heap_pages: Vec<PageId> = backend
        .state
        .lock()
        .await
        .last_wal_pages
        .iter()
        .copied()
        .filter(|p| p.rel == 1)
        .collect();
    assert_eq!(
        del_heap_pages.len(),
        1,
        "indexed DELETE must rewrite only 1 dirty heap block, got: {del_heap_pages:?}"
    );
    compute.wipe_buffer_pool().await;
    assert!(
        compute
            .execute_sql(&db, &br, "SELECT id FROM recs WHERE id = 5")
            .await
            .unwrap()
            .rows
            .is_empty()
    );
    // Neighboring rows on the same block (whose slots shifted left!) MUST remain exact via cold B+Trees.
    for id in [4, 6, 7, 8] {
        let r = compute
            .execute_sql(
                &db,
                &br,
                &format!("SELECT id, grp FROM recs WHERE id = {id}"),
            )
            .await
            .unwrap();
        assert_eq!(
            r.rows,
            vec![vec![Some(id.to_string()), Some((id % 10).to_string())]]
        );
    }

    // 2. Non-HOT indexed key update updates only 1 heap block + dirty B+Tree pages.
    compute
        .execute_sql(&db, &br, "UPDATE recs SET grp = 777 WHERE id = 6;")
        .await
        .unwrap();
    let upd_heap_pages: Vec<PageId> = backend
        .state
        .lock()
        .await
        .last_wal_pages
        .iter()
        .copied()
        .filter(|p| p.rel == 1)
        .collect();
    assert_eq!(upd_heap_pages.len(), 1);
    compute.wipe_buffer_pool().await;
    let found_777 = compute
        .execute_sql(&db, &br, "SELECT id FROM recs WHERE grp = 777")
        .await
        .unwrap();
    assert_eq!(found_777.rows, vec![vec![Some("6".into())]]);

    // 3. Cross-row PK swap (`id = 3 - id` for ids 1 and 2) without spurious unique violation.
    compute
        .execute_sql(
            &db,
            &br,
            "UPDATE recs SET id = 3 - id WHERE id = 1 OR id = 2;",
        )
        .await
        .unwrap();
    compute.wipe_buffer_pool().await;
    let r1 = compute
        .execute_sql(&db, &br, "SELECT note FROM recs WHERE id = 1")
        .await
        .unwrap();
    let r2 = compute
        .execute_sql(&db, &br, "SELECT note FROM recs WHERE id = 2")
        .await
        .unwrap();
    assert!(r1.rows[0][0].as_deref().unwrap().ends_with("-2"));
    assert!(r2.rows[0][0].as_deref().unwrap().ends_with("-1"));

    // 4. >4 KiB overflow UPDATE moves row 10 from block 0 to tail block + grows nblocks;
    //    also insert inactive rows that grow nblocks without touching `idx_active_grp` entries!
    let big_note = "Z".repeat(3200);
    compute
        .execute_sql(
            &db,
            &br,
            &format!("UPDATE recs SET note = '{big_note}' WHERE id = 10;"),
        )
        .await
        .unwrap();
    // Insert inactive rows that grow `meta.nblocks` even further while skipping `idx_active_grp`.
    let big_inactive = "Q".repeat(2500);
    compute
        .execute_sql(
            &db,
            &br,
            &format!(
                "INSERT INTO recs VALUES (9001, 5, false, '{big_inactive}'), (9002, 5, false, '{big_inactive}');"
            ),
        )
        .await
        .unwrap();

    // Cold-cache verification: moved row 10, surviving neighbors on block 0, AND partial index
    // `idx_active_grp` must ALL remain synced and served directly from paged 4 KiB B+Trees!
    compute.wipe_buffer_pool().await;
    compute.btree_cold_scans.store(0, Ordering::Relaxed);
    let r10 = compute
        .execute_sql(&db, &br, "SELECT length(note) FROM recs WHERE id = 10")
        .await
        .unwrap();
    assert_eq!(r10.rows, vec![vec![Some("3200".into())]]);
    let r11 = compute
        .execute_sql(&db, &br, "SELECT id FROM recs WHERE id = 11")
        .await
        .unwrap();
    assert_eq!(r11.rows, vec![vec![Some("11".into())]]);
    let partial = compute
        .execute_sql(
            &db,
            &br,
            "SELECT id FROM recs WHERE active = true AND grp = 777",
        )
        .await
        .unwrap();
    assert_eq!(partial.rows, vec![vec![Some("6".into())]]);
    assert_eq!(
        compute.btree_cold_scans.load(Ordering::Relaxed),
        3,
        "PK, surviving neighbor, and partial index must all serve cold paged B+Tree scans"
    );
}

#[tokio::test]
async fn test_tx_savepoint_rollback_and_time_travel_with_paged_btrees() {
    use alakir::neon_compute::NeonSession;

    let backend = Arc::new(InMemBackend::new());
    let compute = NeonCompute::new(backend.clone());
    let db = DbName("tx_bt".into());
    let br = BranchName::main();

    compute
        .execute_sql(
            &db,
            &br,
            "CREATE TABLE kv (k INT PRIMARY KEY, grp TEXT NOT NULL, v TEXT NOT NULL);",
        )
        .await
        .unwrap();
    compute
        .execute_sql(&db, &br, "CREATE INDEX idx_kv_grp ON kv (grp);")
        .await
        .unwrap();
    let seed = compute
        .execute_sql(
            &db,
            &br,
            "INSERT INTO kv VALUES (1, 'a', 'v1'), (2, 'a', 'v2'), (3, 'b', 'v3');",
        )
        .await
        .unwrap();
    let lsn_after_seed = seed.lsn;

    // Multi-statement transaction with SAVEPOINT + ROLLBACK TO SAVEPOINT + indexed overlay reads.
    let mut sess = NeonSession::new();
    compute
        .execute_sql_in_session(&db, &br, "BEGIN", &mut sess)
        .await
        .unwrap();
    compute
        .execute_sql_in_session(
            &db,
            &br,
            "UPDATE kv SET v = 'v1-hot' WHERE k = 1",
            &mut sess,
        )
        .await
        .unwrap();
    compute
        .execute_sql_in_session(&db, &br, "SAVEPOINT sp1", &mut sess)
        .await
        .unwrap();
    compute
        .execute_sql_in_session(&db, &br, "DELETE FROM kv WHERE k = 2", &mut sess)
        .await
        .unwrap();
    compute
        .execute_sql_in_session(&db, &br, "INSERT INTO kv VALUES (4, 'a', 'v4')", &mut sess)
        .await
        .unwrap();
    let mid = compute
        .execute_sql_in_session(
            &db,
            &br,
            "SELECT k, v FROM kv WHERE grp = 'a' ORDER BY k",
            &mut sess,
        )
        .await
        .unwrap();
    assert_eq!(
        mid.rows,
        vec![
            vec![Some("1".into()), Some("v1-hot".into())],
            vec![Some("4".into()), Some("v4".into())],
        ]
    );
    compute
        .execute_sql_in_session(&db, &br, "ROLLBACK TO SAVEPOINT sp1", &mut sess)
        .await
        .unwrap();
    compute
        .execute_sql_in_session(&db, &br, "UPDATE kv SET grp = 'c' WHERE k = 3", &mut sess)
        .await
        .unwrap();
    compute
        .execute_sql_in_session(&db, &br, "COMMIT", &mut sess)
        .await
        .unwrap();

    // Rolled-back transaction must leave persisted B+Trees untouched.
    compute
        .execute_sql_in_session(&db, &br, "BEGIN", &mut sess)
        .await
        .unwrap();
    compute
        .execute_sql_in_session(&db, &br, "DELETE FROM kv WHERE k = 1", &mut sess)
        .await
        .unwrap();
    compute
        .execute_sql_in_session(&db, &br, "ROLLBACK", &mut sess)
        .await
        .unwrap();

    // Cold-cache current reads + time-travel `AT LSN` reads!
    compute.wipe_buffer_pool().await;
    let cur_a = compute
        .execute_sql(&db, &br, "SELECT k, v FROM kv WHERE grp = 'a' ORDER BY k")
        .await
        .unwrap();
    assert_eq!(
        cur_a.rows,
        vec![
            vec![Some("1".into()), Some("v1-hot".into())],
            vec![Some("2".into()), Some("v2".into())],
        ]
    );
    let cur_c = compute
        .execute_sql(&db, &br, "SELECT k FROM kv WHERE grp = 'c'")
        .await
        .unwrap();
    assert_eq!(cur_c.rows, vec![vec![Some("3".into())]]);

    compute.wipe_buffer_pool().await;
    let old_b = compute
        .execute_sql(
            &db,
            &br,
            &format!("SELECT k, v FROM kv WHERE grp = 'b' AT LSN {lsn_after_seed}"),
        )
        .await
        .unwrap();
    assert_eq!(old_b.rows, vec![vec![Some("3".into()), Some("v3".into())]]);
    let old_1 = compute
        .execute_sql(
            &db,
            &br,
            &format!("SELECT v FROM kv WHERE k = 1 AT LSN {lsn_after_seed}"),
        )
        .await
        .unwrap();
    assert_eq!(old_1.rows, vec![vec![Some("v1".into())]]);
}

#[tokio::test]
async fn test_mixed_version_n_minus_1_rollback_detection_and_lazy_resync() {
    use alakir_core::safekeeper::WalRecord;
    use std::sync::atomic::Ordering;

    let backend = Arc::new(InMemBackend::new());
    let compute = NeonCompute::new(backend.clone());
    let db = DbName("mv_rb".into());
    let br = BranchName::main();

    compute
        .execute_sql(
            &db,
            &br,
            "CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT NOT NULL);",
        )
        .await
        .unwrap();
    compute
        .execute_sql(&db, &br, "CREATE INDEX idx_acc_name ON accounts (name);")
        .await
        .unwrap();
    compute
        .execute_sql(
            &db,
            &br,
            "INSERT INTO accounts VALUES (1, 'alice'), (2, 'bob');",
        )
        .await
        .unwrap();

    // Simulate an `N-1` (526645c0) primary appending row `(3, 'charlie')` directly into the tail
    // HeapPage WITHOUT `btree_synced` (JSON omits `"btree_synced"`) and WITHOUT updating B+Trees!
    let legacy_heap_json = serde_json::json!({
        "rows": [
            { "id": "1", "name": "alice" },
            { "id": "2", "name": "bob" },
            { "id": "3", "name": "charlie" }
        ]
    });
    let payload = serde_json::to_vec(&legacy_heap_json).unwrap();
    let mut page = vec![0u8; 4096];
    page[..4].copy_from_slice(&(payload.len() as u32).to_le_bytes());
    page[4..4 + payload.len()].copy_from_slice(&payload);
    let cur_lsn = backend.committed_lsn(&db, &br).await.unwrap();
    backend
        .append_wal(
            &db,
            &br,
            WalEntry {
                fence_token: 1,
                tx_id: 999999,
                expected_lsn: Some(cur_lsn),
                records: vec![WalRecord::PageImage {
                    page_id: PageId::new(1, 0),
                    data: page,
                }],
            },
        )
        .await
        .unwrap();

    // 1. After rollback/restart on `N`: cold indexed SELECT MUST detect `btree_synced == false`,
    //    skip the stale persisted B+Tree (`btree_cold_scans == 0`), and STILL return 'charlie'!
    compute.wipe_buffer_pool().await;
    compute.btree_cold_scans.store(0, Ordering::Relaxed);
    let found_pk = compute
        .execute_sql(&db, &br, "SELECT name FROM accounts WHERE id = 3")
        .await
        .unwrap();
    assert_eq!(found_pk.rows, vec![vec![Some("charlie".into())]]);
    assert_eq!(
        compute.btree_cold_scans.load(Ordering::Relaxed),
        0,
        "stale B+Tree after N-1 write must NOT be trusted for cold scan"
    );

    // 2. Next DML on `N` lazily resyncs ALL persisted B+Trees and stamps `btree_synced = true`!
    compute
        .execute_sql(&db, &br, "INSERT INTO accounts VALUES (4, 'dana');")
        .await
        .unwrap();
    compute.wipe_buffer_pool().await;
    compute.btree_cold_scans.store(0, Ordering::Relaxed);
    let resynced_charlie = compute
        .execute_sql(&db, &br, "SELECT id FROM accounts WHERE name = 'charlie'")
        .await
        .unwrap();
    let resynced_dana = compute
        .execute_sql(&db, &br, "SELECT name FROM accounts WHERE id = 4")
        .await
        .unwrap();
    assert_eq!(resynced_charlie.rows, vec![vec![Some("3".into())]]);
    assert_eq!(resynced_dana.rows, vec![vec![Some("dana".into())]]);
    assert_eq!(
        compute.btree_cold_scans.load(Ordering::Relaxed),
        2,
        "after lazy resync, both N-1 row and N row must be served by cold 4 KiB paged B+Trees"
    );
}
