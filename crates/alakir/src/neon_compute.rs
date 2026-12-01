//! Stateless page-cached Compute Engine + PostgreSQL v3 Wire Protocol (`pgwire`) server
//! for Managed Postgres Level 2 (Mini-Neon).
//!
//! - **100% stateless on disk:** holds zero local files; every read fetches 4 KiB pages via
//!   `GetPage@LSN` from the S3-backed LSM PageServer, and every write commits an atomic
//!   fenced `WalEntry` to the Multi-Raft Safekeeper quorum.
//! - **Real `psql` / `psycopg2` compatibility:** speaks PostgreSQL Frontend/Backend Protocol v3.0
//!   (SSLRequest, StartupMessage, Simple Query, Extended Query Parse/Bind/Execute/Sync) and
//!   supports `SELECT ... AT LSN <n>` time-travel queries and `<db>/<branch>` branch routing.

use std::collections::BTreeMap;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use alakir_core::safekeeper::{CommittedWalEntry, Lsn, PAGE_SIZE, PageId, WalEntry, WalRecord};
use alakir_core::types::{BranchName, DbName};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, watch};

use crate::runtime::BoxFuture;

const CATALOG_PAGE: PageId = PageId::new(0, 0);
const MAX_PAGE_PAYLOAD: usize = PAGE_SIZE - 4;

/// Backend interface connecting a stateless `NeonCompute` to Safekeeper + PageServer.
pub trait NeonComputeBackend: Send + Sync {
    /// Wake the branch if suspended and ensure this node (or target primary) can serve it.
    fn ensure_awake<'a>(&'a self, db: &'a DbName, branch: &'a BranchName) -> BoxFuture<'a, io::Result<()>>;

    /// Current active Chubby lease `fence_token` for `(db, branch)`.
    fn fence_token<'a>(&'a self, db: &'a DbName, branch: &'a BranchName) -> BoxFuture<'a, io::Result<u64>>;

    /// Current committed LSN visible for `(db, branch)`.
    fn committed_lsn<'a>(&'a self, db: &'a DbName, branch: &'a BranchName) -> BoxFuture<'a, io::Result<Lsn>>;

    /// Fetch 4 KiB page via `GetPage@LSN` from the LSM PageServer (returns `(resolved_lsn, page)`).
    fn get_page<'a>(
        &'a self,
        db: &'a DbName,
        branch: &'a BranchName,
        page_id: PageId,
        lsn: Option<Lsn>,
    ) -> BoxFuture<'a, io::Result<(Lsn, Vec<u8>)>>;

    /// Commit an atomic fenced `WalEntry` through the Multi-Raft Safekeeper quorum.
    fn append_wal<'a>(
        &'a self,
        db: &'a DbName,
        branch: &'a BranchName,
        entry: WalEntry,
    ) -> BoxFuture<'a, Result<CommittedWalEntry, String>>;
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct TableMeta {
    rel_id: u32,
    columns: Vec<String>,
    serial_col: Option<String>,
    primary_key: Option<String>,
    next_rowid: i64,
    nblocks: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Catalog {
    next_rel_id: u32,
    tables: BTreeMap<String, TableMeta>,
}

impl Default for Catalog {
    fn default() -> Self {
        Self {
            next_rel_id: 1,
            tables: BTreeMap::new(),
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct HeapPage {
    rows: Vec<BTreeMap<String, Option<String>>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueryResult {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Option<String>>>,
    pub command_tag: String,
    pub lsn: Lsn,
}

type PageCacheKey = (String, String, Lsn, PageId);

/// Stateless page-cached SQL compute engine backed strictly by `GetPage@LSN` + `AppendWal`.
pub struct NeonCompute {
    backend: Arc<dyn NeonComputeBackend>,
    next_tx_id: AtomicU64,
    /// Per-branch write serialization lock so concurrent SQL statements on the same branch
    /// apply cleanly in strict serializable order without conflicting page RMW races.
    write_lock: Mutex<()>,
    /// Ephemeral in-memory page cache keyed by `(db, branch, lsn, page_id)` (zero disk state!).
    page_cache: Mutex<BTreeMap<PageCacheKey, Vec<u8>>>,
}

impl NeonCompute {
    pub fn new(backend: Arc<dyn NeonComputeBackend>) -> Self {
        let mut seed_bytes = [0u8; 8];
        let _ = getrandom::getrandom(&mut seed_bytes);
        let initial_tx_id = (u64::from_le_bytes(seed_bytes) & 0xFFFF_FFFF_FFFF_0000) | 1;
        Self {
            backend,
            next_tx_id: AtomicU64::new(initial_tx_id),
            write_lock: Mutex::new(()),
            page_cache: Mutex::new(BTreeMap::new()),
        }
    }

    /// Drop the entire ephemeral in-memory buffer pool (simulates a compute crash/wipe!).
    pub async fn wipe_buffer_pool(&self) {
        self.page_cache.lock().await.clear();
    }

    async fn read_page_cached(
        &self,
        db: &DbName,
        branch: &BranchName,
        page_id: PageId,
        lsn: Lsn,
    ) -> io::Result<Vec<u8>> {
        if lsn == 0 {
            return Ok(vec![0u8; PAGE_SIZE]);
        }
        let cache_key = (db.0.clone(), branch.0.clone(), lsn, page_id);
        if let Some(hit) = self.page_cache.lock().await.get(&cache_key).cloned() {
            return Ok(hit);
        }
        let (_, bytes) = self.backend.get_page(db, branch, page_id, Some(lsn)).await?;
        let mut guard = self.page_cache.lock().await;
        if guard.len() > 2048 {
            guard.clear();
        }
        guard.insert(cache_key, bytes.clone());
        Ok(bytes)
    }

    async fn load_catalog(
        &self,
        db: &DbName,
        branch: &BranchName,
        lsn: Lsn,
    ) -> io::Result<Catalog> {
        let raw = self.read_page_cached(db, branch, CATALOG_PAGE, lsn).await?;
        decode_page(&raw)
    }

    async fn load_heap_page(
        &self,
        db: &DbName,
        branch: &BranchName,
        rel_id: u32,
        blkno: u32,
        lsn: Lsn,
    ) -> io::Result<HeapPage> {
        let raw = self
            .read_page_cached(db, branch, PageId::new(rel_id, blkno), lsn)
            .await?;
        decode_page(&raw)
    }

    async fn commit_records(
        &self,
        db: &DbName,
        branch: &BranchName,
        expected_lsn: Lsn,
        records: Vec<WalRecord>,
    ) -> Result<CommittedWalEntry, String> {
        let fence_token = self
            .backend
            .fence_token(db, branch)
            .await
            .map_err(|e| e.to_string())?;
        let tx_id = self.next_tx_id.fetch_add(1, Ordering::Relaxed);
        let entry = WalEntry {
            fence_token,
            tx_id,
            expected_lsn: Some(expected_lsn),
            records,
        };
        self.backend.append_wal(db, branch, entry).await
    }

    /// Execute one SQL statement against `(db, branch)`.
    pub async fn execute_sql(
        &self,
        db: &DbName,
        branch: &BranchName,
        raw_sql: &str,
    ) -> Result<QueryResult, String> {
        self.backend
            .ensure_awake(db, branch)
            .await
            .map_err(|e| format!("compute wake failed: {e}"))?;

        let sql = raw_sql.trim().trim_end_matches(';').trim();
        if sql.is_empty() {
            return Ok(QueryResult {
                columns: Vec::new(),
                rows: Vec::new(),
                command_tag: "EMPTY".into(),
                lsn: self.backend.committed_lsn(db, branch).await.unwrap_or(0),
            });
        }
        let upper = sql.to_ascii_uppercase();

        // Transaction / session control no-ops so psql & psycopg2 work smoothly.
        if upper == "BEGIN" || upper.starts_with("BEGIN ") || upper.starts_with("START TRANSACTION") {
            return Ok(ok_tag("BEGIN", self.backend.committed_lsn(db, branch).await.unwrap_or(0)));
        }
        if upper == "COMMIT" || upper == "END" {
            return Ok(ok_tag("COMMIT", self.backend.committed_lsn(db, branch).await.unwrap_or(0)));
        }
        if upper == "ROLLBACK" || upper == "ABORT" {
            return Ok(ok_tag("ROLLBACK", self.backend.committed_lsn(db, branch).await.unwrap_or(0)));
        }
        if upper.starts_with("SET ") || upper == "DISCARD ALL" || upper == "CHECKPOINT" {
            return Ok(ok_tag("SET", self.backend.committed_lsn(db, branch).await.unwrap_or(0)));
        }

        // Built-in introspection queries.
        if upper == "SELECT 1" {
            let lsn = self.backend.committed_lsn(db, branch).await.unwrap_or(0);
            return Ok(QueryResult {
                columns: vec!["?column?".into()],
                rows: vec![vec![Some("1".into())]],
                command_tag: "SELECT 1".into(),
                lsn,
            });
        }
        if upper == "SELECT PG_IS_IN_RECOVERY()" {
            let lsn = self.backend.committed_lsn(db, branch).await.unwrap_or(0);
            return Ok(QueryResult {
                columns: vec!["pg_is_in_recovery".into()],
                rows: vec![vec![Some("f".into())]],
                command_tag: "SELECT 1".into(),
                lsn,
            });
        }
        if upper == "SELECT VERSION()" {
            let lsn = self.backend.committed_lsn(db, branch).await.unwrap_or(0);
            return Ok(QueryResult {
                columns: vec!["version".into()],
                rows: vec![vec![Some("PostgreSQL 15.0 (Alakir Mini-Neon Level 2)".into())]],
                command_tag: "SELECT 1".into(),
                lsn,
            });
        }
        if upper == "SELECT CURRENT_LSN()" {
            let lsn = self
                .backend
                .committed_lsn(db, branch)
                .await
                .map_err(|e| e.to_string())?;
            return Ok(QueryResult {
                columns: vec!["current_lsn".into()],
                rows: vec![vec![Some(lsn.to_string())]],
                command_tag: "SELECT 1".into(),
                lsn,
            });
        }
        if upper == "SELECT CURRENT_BRANCH()" {
            let lsn = self.backend.committed_lsn(db, branch).await.unwrap_or(0);
            return Ok(QueryResult {
                columns: vec!["current_branch".into()],
                rows: vec![vec![Some(branch.0.clone())]],
                command_tag: "SELECT 1".into(),
                lsn,
            });
        }

        if upper.starts_with("CREATE TABLE ")
            || upper.starts_with("INSERT INTO ")
            || upper.starts_with("UPDATE ")
            || upper.starts_with("DELETE FROM ")
        {
            for attempt in 0..16 {
                let res = if upper.starts_with("CREATE TABLE ") {
                    self.exec_create_table(db, branch, sql).await
                } else if upper.starts_with("INSERT INTO ") {
                    self.exec_insert(db, branch, sql).await
                } else if upper.starts_with("UPDATE ") {
                    self.exec_update(db, branch, sql).await
                } else {
                    self.exec_delete(db, branch, sql).await
                };
                match res {
                    Err(e) if e.contains("lsn_conflict:") && attempt < 15 => {
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                        continue;
                    }
                    other => return other,
                }
            }
        }
        if upper.starts_with("SELECT ") {
            return self.exec_select(db, branch, sql).await;
        }

        Err(format!("unsupported SQL statement: {sql}"))
    }

    async fn exec_create_table(
        &self,
        db: &DbName,
        branch: &BranchName,
        sql: &str,
    ) -> Result<QueryResult, String> {
        let _guard = self.write_lock.lock().await;
        let lsn = self
            .backend
            .committed_lsn(db, branch)
            .await
            .map_err(|e| e.to_string())?;
        let mut catalog = self
            .load_catalog(db, branch, lsn)
            .await
            .map_err(|e| e.to_string())?;

        let rest = strip_prefix_ci(sql, "CREATE TABLE").unwrap().trim();
        let (if_not_exists, rest) = if let Some(r) = strip_prefix_ci(rest, "IF NOT EXISTS") {
            (true, r.trim())
        } else {
            (false, rest)
        };
        let open = rest
            .find('(')
            .ok_or_else(|| "CREATE TABLE missing '('".to_string())?;
        let close = rest
            .rfind(')')
            .ok_or_else(|| "CREATE TABLE missing ')'".to_string())?;
        let tbl_name = clean_ident(&rest[..open]);
        if catalog.tables.contains_key(&tbl_name) {
            if if_not_exists {
                return Ok(ok_tag("CREATE TABLE", lsn));
            }
            return Err(format!("relation \"{tbl_name}\" already exists"));
        }

        let cols_spec = &rest[open + 1..close];
        let mut columns = Vec::new();
        let mut serial_col = None;
        let mut primary_key = None;
        for col_def in split_csv(cols_spec) {
            let parts: Vec<&str> = col_def.split_whitespace().collect();
            if parts.is_empty() {
                continue;
            }
            let cname = clean_ident(parts[0]);
            let def_upper = col_def.to_ascii_uppercase();
            if def_upper.contains("SERIAL") {
                serial_col = Some(cname.clone());
            }
            if def_upper.contains("PRIMARY KEY") {
                primary_key = Some(cname.clone());
            }
            columns.push(cname);
        }

        let rel_id = catalog.next_rel_id;
        catalog.next_rel_id += 1;
        catalog.tables.insert(
            tbl_name,
            TableMeta {
                rel_id,
                columns,
                serial_col,
                primary_key,
                next_rowid: 1,
                nblocks: 1,
            },
        );

        let cat_bytes = encode_page(&catalog).map_err(|e| e.to_string())?;
        let empty_heap = encode_page(&HeapPage::default()).map_err(|e| e.to_string())?;
        let committed = self
            .commit_records(
                db,
                branch,
                lsn,
                vec![
                    WalRecord::PageImage {
                        page_id: CATALOG_PAGE,
                        data: cat_bytes,
                    },
                    WalRecord::PageImage {
                        page_id: PageId::new(rel_id, 0),
                        data: empty_heap,
                    },
                ],
            )
            .await?;

        Ok(ok_tag("CREATE TABLE", committed.lsn))
    }

    async fn exec_insert(
        &self,
        db: &DbName,
        branch: &BranchName,
        sql: &str,
    ) -> Result<QueryResult, String> {
        let _guard = self.write_lock.lock().await;
        let lsn = self
            .backend
            .committed_lsn(db, branch)
            .await
            .map_err(|e| e.to_string())?;
        let mut catalog = self
            .load_catalog(db, branch, lsn)
            .await
            .map_err(|e| e.to_string())?;

        let rest = strip_prefix_ci(sql, "INSERT INTO").unwrap().trim();
        let (main_part, returning_cols) = split_returning(rest);
        let (insert_part, on_conflict_nothing) = if let Some(idx) = find_kw_ci(main_part, "ON CONFLICT") {
            let tail = main_part[idx..].to_ascii_uppercase();
            (main_part[..idx].trim(), tail.contains("DO NOTHING"))
        } else {
            (main_part, false)
        };

        let values_idx = find_kw_ci(insert_part, "VALUES")
            .ok_or_else(|| "INSERT missing VALUES".to_string())?;
        let target_part = insert_part[..values_idx].trim();
        let vals_part = insert_part[values_idx + 6..].trim();

        let (tbl_name, explicit_cols) = if let Some(open) = target_part.find('(') {
            let close = target_part
                .rfind(')')
                .ok_or_else(|| "INSERT column list missing ')'".to_string())?;
            let cols: Vec<String> = split_csv(&target_part[open + 1..close])
                .into_iter()
                .map(|c| clean_ident(&c))
                .collect();
            (clean_ident(&target_part[..open]), Some(cols))
        } else {
            (clean_ident(target_part), None)
        };

        let meta = catalog
            .tables
            .get_mut(&tbl_name)
            .ok_or_else(|| format!("relation \"{tbl_name}\" does not exist"))?;

        let v_open = vals_part
            .find('(')
            .ok_or_else(|| "VALUES missing '('".to_string())?;
        let v_close = vals_part
            .rfind(')')
            .ok_or_else(|| "VALUES missing ')'".to_string())?;
        let raw_vals = split_csv(&vals_part[v_open + 1..v_close]);
        let cols = explicit_cols.unwrap_or_else(|| meta.columns.clone());
        if cols.len() != raw_vals.len() {
            return Err(format!(
                "INSERT column count ({}) != values count ({})",
                cols.len(),
                raw_vals.len()
            ));
        }

        let mut row: BTreeMap<String, Option<String>> = BTreeMap::new();
        for c in &meta.columns {
            row.insert(c.clone(), None);
        }
        for (c, v) in cols.iter().zip(raw_vals.iter()) {
            row.insert(c.clone(), parse_sql_literal(v));
        }
        let mut catalog_changed = false;
        if let Some(scol) = &meta.serial_col
            && row.get(scol).and_then(|v| v.as_ref()).is_none()
        {
            let id = meta.next_rowid;
            meta.next_rowid += 1;
            row.insert(scol.clone(), Some(id.to_string()));
            catalog_changed = true;
        }

        // Check PRIMARY KEY uniqueness across existing heap blocks.
        if let Some(pk_col) = &meta.primary_key
            && let Some(pk_val) = row.get(pk_col).cloned().flatten()
        {
            for blkno in 0..meta.nblocks {
                let hp = self
                    .load_heap_page(db, branch, meta.rel_id, blkno, lsn)
                    .await
                    .map_err(|e| e.to_string())?;
                if hp
                    .rows
                    .iter()
                    .any(|r| r.get(pk_col).and_then(|v| v.as_deref()) == Some(pk_val.as_str()))
                {
                    if on_conflict_nothing {
                        return Ok(QueryResult {
                            columns: returning_cols.unwrap_or_default(),
                            rows: Vec::new(),
                            command_tag: "INSERT 0 0".into(),
                            lsn,
                        });
                    }
                    return Err(format!(
                        "duplicate key value violates unique constraint \"{tbl_name}_pkey\""
                    ));
                }
            }
        }

        let target_blk = meta.nblocks.saturating_sub(1);
        let mut hp = self
            .load_heap_page(db, branch, meta.rel_id, target_blk, lsn)
            .await
            .map_err(|e| e.to_string())?;
        hp.rows.push(row.clone());

        let mut records = Vec::new();
        match encode_page(&hp) {
            Ok(bytes) => {
                records.push(WalRecord::PageImage {
                    page_id: PageId::new(meta.rel_id, target_blk),
                    data: bytes,
                });
            }
            Err(_) => {
                // Page full -> allocate next 4 KiB heap block!
                let new_blk = meta.nblocks;
                meta.nblocks += 1;
                catalog_changed = true;
                let fresh = HeapPage {
                    rows: vec![row.clone()],
                };
                let bytes = encode_page(&fresh).map_err(|e| e.to_string())?;
                records.push(WalRecord::PageImage {
                    page_id: PageId::new(meta.rel_id, new_blk),
                    data: bytes,
                });
            }
        }
        if catalog_changed {
            let cat_bytes = encode_page(&catalog).map_err(|e| e.to_string())?;
            records.push(WalRecord::PageImage {
                page_id: CATALOG_PAGE,
                data: cat_bytes,
            });
        }

        let committed = self.commit_records(db, branch, lsn, records).await?;
        let (out_cols, out_rows) = project_returning(&returning_cols, &[row]);
        Ok(QueryResult {
            columns: out_cols,
            rows: out_rows,
            command_tag: "INSERT 0 1".into(),
            lsn: committed.lsn,
        })
    }

    async fn exec_update(
        &self,
        db: &DbName,
        branch: &BranchName,
        sql: &str,
    ) -> Result<QueryResult, String> {
        let _guard = self.write_lock.lock().await;
        let lsn = self
            .backend
            .committed_lsn(db, branch)
            .await
            .map_err(|e| e.to_string())?;
        let catalog = self
            .load_catalog(db, branch, lsn)
            .await
            .map_err(|e| e.to_string())?;

        let rest = strip_prefix_ci(sql, "UPDATE").unwrap().trim();
        let (main_part, returning_cols) = split_returning(rest);
        let set_idx = find_kw_ci(main_part, "SET")
            .ok_or_else(|| "UPDATE missing SET".to_string())?;
        let tbl_name = clean_ident(&main_part[..set_idx]);
        let after_set = main_part[set_idx + 3..].trim();
        let (set_part, preds) = if let Some(w_idx) = find_kw_ci(after_set, "WHERE") {
            (
                after_set[..w_idx].trim(),
                parse_where(&after_set[w_idx + 5..])?,
            )
        } else {
            (after_set, Vec::new())
        };

        let mut assignments = Vec::new();
        for item in split_csv(set_part) {
            let (lhs, rhs) = item
                .split_once('=')
                .ok_or_else(|| format!("invalid SET assignment: {item}"))?;
            assignments.push((clean_ident(lhs), parse_sql_literal(rhs)));
        }

        let meta = catalog
            .tables
            .get(&tbl_name)
            .ok_or_else(|| format!("relation \"{tbl_name}\" does not exist"))?;

        let mut records = Vec::new();
        let mut updated_rows = Vec::new();
        for blkno in 0..meta.nblocks {
            let mut hp = self
                .load_heap_page(db, branch, meta.rel_id, blkno, lsn)
                .await
                .map_err(|e| e.to_string())?;
            let mut dirty = false;
            for r in &mut hp.rows {
                if matches_where(r, &preds) {
                    for (col, val) in &assignments {
                        r.insert(col.clone(), val.clone());
                    }
                    updated_rows.push(r.clone());
                    dirty = true;
                }
            }
            if dirty {
                let bytes = encode_page(&hp).map_err(|e| e.to_string())?;
                records.push(WalRecord::PageImage {
                    page_id: PageId::new(meta.rel_id, blkno),
                    data: bytes,
                });
            }
        }

        let final_lsn = if !records.is_empty() {
            self.commit_records(db, branch, lsn, records).await?.lsn
        } else {
            lsn
        };
        let count = updated_rows.len();
        let (out_cols, out_rows) = project_returning(&returning_cols, &updated_rows);
        Ok(QueryResult {
            columns: out_cols,
            rows: out_rows,
            command_tag: format!("UPDATE {count}"),
            lsn: final_lsn,
        })
    }

    async fn exec_delete(
        &self,
        db: &DbName,
        branch: &BranchName,
        sql: &str,
    ) -> Result<QueryResult, String> {
        let _guard = self.write_lock.lock().await;
        let lsn = self
            .backend
            .committed_lsn(db, branch)
            .await
            .map_err(|e| e.to_string())?;
        let catalog = self
            .load_catalog(db, branch, lsn)
            .await
            .map_err(|e| e.to_string())?;

        let rest = strip_prefix_ci(sql, "DELETE FROM").unwrap().trim();
        let (tbl_part, preds) = if let Some(w_idx) = find_kw_ci(rest, "WHERE") {
            (rest[..w_idx].trim(), parse_where(&rest[w_idx + 5..])?)
        } else {
            (rest, Vec::new())
        };
        let tbl_name = clean_ident(tbl_part);
        let meta = catalog
            .tables
            .get(&tbl_name)
            .ok_or_else(|| format!("relation \"{tbl_name}\" does not exist"))?;

        let mut records = Vec::new();
        let mut deleted_count = 0usize;
        for blkno in 0..meta.nblocks {
            let mut hp = self
                .load_heap_page(db, branch, meta.rel_id, blkno, lsn)
                .await
                .map_err(|e| e.to_string())?;
            let before = hp.rows.len();
            hp.rows.retain(|r| !matches_where(r, &preds));
            let removed = before - hp.rows.len();
            if removed > 0 {
                deleted_count += removed;
                let bytes = encode_page(&hp).map_err(|e| e.to_string())?;
                records.push(WalRecord::PageImage {
                    page_id: PageId::new(meta.rel_id, blkno),
                    data: bytes,
                });
            }
        }

        let final_lsn = if !records.is_empty() {
            self.commit_records(db, branch, lsn, records).await?.lsn
        } else {
            lsn
        };
        Ok(ok_tag(&format!("DELETE {deleted_count}"), final_lsn))
    }

    async fn exec_select(
        &self,
        db: &DbName,
        branch: &BranchName,
        sql: &str,
    ) -> Result<QueryResult, String> {
        let rest = strip_prefix_ci(sql, "SELECT").unwrap().trim();
        let from_idx = find_kw_ci(rest, "FROM")
            .ok_or_else(|| format!("unsupported SELECT without FROM: {sql}"))?;
        let proj_part = rest[..from_idx].trim();
        let mut tail = rest[from_idx + 4..].trim();

        // Optional `LIMIT n`
        let mut limit: Option<usize> = None;
        if let Some(l_idx) = find_kw_ci(tail, "LIMIT") {
            let num_s = tail[l_idx + 5..].trim();
            limit = Some(
                num_s
                    .parse::<usize>()
                    .map_err(|_| format!("invalid LIMIT: {num_s}"))?,
            );
            tail = tail[..l_idx].trim();
        }

        // Optional `ORDER BY col [ASC|DESC]`
        let mut order_by: Option<(String, bool)> = None;
        if let Some(o_idx) = find_kw_ci(tail, "ORDER BY") {
            let ord_s = tail[o_idx + 8..].trim();
            let parts: Vec<&str> = ord_s.split_whitespace().collect();
            if !parts.is_empty() {
                let desc = parts
                    .get(1)
                    .is_some_and(|d| d.eq_ignore_ascii_case("DESC"));
                order_by = Some((clean_ident(parts[0]), desc));
            }
            tail = tail[..o_idx].trim();
        }

        // Optional `WHERE ...`
        let preds = if let Some(w_idx) = find_kw_ci(tail, "WHERE") {
            let p = parse_where(&tail[w_idx + 5..])?;
            tail = tail[..w_idx].trim();
            p
        } else {
            Vec::new()
        };

        // Optional Mini-Neon time-travel clause: `AT LSN <n>`!
        let explicit_lsn = if let Some(at_idx) = find_kw_ci(tail, "AT LSN") {
            let lsn_s = tail[at_idx + 6..].trim();
            let parsed = lsn_s
                .parse::<Lsn>()
                .map_err(|_| format!("invalid AT LSN value: {lsn_s}"))?;
            tail = tail[..at_idx].trim();
            Some(parsed)
        } else {
            None
        };

        let tbl_name = clean_ident(tail);
        let read_lsn = match explicit_lsn {
            Some(l) => l,
            None => self
                .backend
                .committed_lsn(db, branch)
                .await
                .map_err(|e| e.to_string())?,
        };
        let catalog = self
            .load_catalog(db, branch, read_lsn)
            .await
            .map_err(|e| e.to_string())?;
        let meta = catalog
            .tables
            .get(&tbl_name)
            .ok_or_else(|| format!("relation \"{tbl_name}\" does not exist"))?;

        let mut matched: Vec<BTreeMap<String, Option<String>>> = Vec::new();
        for blkno in 0..meta.nblocks {
            let hp = self
                .load_heap_page(db, branch, meta.rel_id, blkno, read_lsn)
                .await
                .map_err(|e| e.to_string())?;
            for r in hp.rows {
                if matches_where(&r, &preds) {
                    matched.push(r);
                }
            }
        }

        if let Some((ocol, desc)) = order_by {
            matched.sort_by(|a, b| {
                let va = a.get(&ocol).and_then(|v| v.as_deref()).unwrap_or("");
                let vb = b.get(&ocol).and_then(|v| v.as_deref()).unwrap_or("");
                let cmp = match (va.parse::<i64>(), vb.parse::<i64>()) {
                    (Ok(ia), Ok(ib)) => ia.cmp(&ib),
                    _ => va.cmp(vb),
                };
                if desc { cmp.reverse() } else { cmp }
            });
        }
        if let Some(n) = limit {
            matched.truncate(n);
        }

        if proj_part.eq_ignore_ascii_case("COUNT(*)") {
            return Ok(QueryResult {
                columns: vec!["count".into()],
                rows: vec![vec![Some(matched.len().to_string())]],
                command_tag: "SELECT 1".into(),
                lsn: read_lsn,
            });
        }

        let cols: Vec<String> = if proj_part == "*" {
            meta.columns.clone()
        } else {
            split_csv(proj_part)
                .into_iter()
                .map(|c| clean_ident(&c))
                .collect()
        };
        let rows: Vec<Vec<Option<String>>> = matched
            .iter()
            .map(|r| {
                cols.iter()
                    .map(|c| r.get(c).cloned().flatten())
                    .collect()
            })
            .collect();
        let n = rows.len();
        Ok(QueryResult {
            columns: cols,
            rows,
            command_tag: format!("SELECT {n}"),
            lsn: read_lsn,
        })
    }
}

/// Bind and serve a real PostgreSQL v3 Wire Protocol (`pgwire`) listener backed by `NeonCompute`.
///
/// Clients can connect with standard `psql` or `psycopg2` using:
/// - `-d <db>` → connects to branch `"main"`
/// - `-d <db>/<branch>` or `-d <db>__<branch>` → connects directly to CoW branch `<branch>`!
pub async fn spawn_pgwire_server(
    bind_addr: &str,
    default_db: DbName,
    compute: Arc<NeonCompute>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> io::Result<std::net::SocketAddr> {
    let listener = TcpListener::bind(bind_addr).await?;
    let local_addr = listener.local_addr()?;
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => break,
                accepted = listener.accept() => {
                    let Ok((stream, _)) = accepted else { continue };
                    let comp = compute.clone();
                    let def_db = default_db.clone();
                    tokio::spawn(async move {
                        let _ = handle_pgwire_conn(stream, def_db, comp).await;
                    });
                }
            }
        }
    });
    Ok(local_addr)
}

async fn handle_pgwire_conn(
    mut stream: TcpStream,
    default_db: DbName,
    compute: Arc<NeonCompute>,
) -> io::Result<()> {
    // 1. Handshake: handle optional SSLRequest (80877103) followed by StartupMessage (196608).
    let params = loop {
        let mut hdr = [0u8; 8];
        if stream.read_exact(&mut hdr).await.is_err() {
            return Ok(());
        }
        let len = u32::from_be_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]) as usize;
        let code = u32::from_be_bytes([hdr[4], hdr[5], hdr[6], hdr[7]]);
        if code == 80877103 {
            // SSLRequest -> decline SSL cleanly so psql falls back to plain TCP.
            stream.write_all(b"N").await?;
            continue;
        }
        if !(8..=65536).contains(&len) {
            return Ok(());
        }
        let mut body = vec![0u8; len - 8];
        stream.read_exact(&mut body).await?;
        let mut map = BTreeMap::new();
        let mut parts = body.split(|&b| b == 0);
        while let Some(k) = parts.next() {
            if k.is_empty() {
                break;
            }
            if let Some(v) = parts.next() {
                map.insert(
                    String::from_utf8_lossy(k).to_string(),
                    String::from_utf8_lossy(v).to_string(),
                );
            }
        }
        break map;
    };

    // Route database / CoW branch from startup `database` parameter (`<db>` or `<db>/<branch>`).
    let (db_name, branch_name) = match params.get("database").map(String::as_str) {
        Some(raw) if !raw.is_empty() && raw != "postgres" => {
            if let Some((d, b)) = raw.split_once('/').or_else(|| raw.split_once("__")) {
                (DbName(d.to_string()), BranchName(b.to_string()))
            } else {
                (DbName(raw.to_string()), BranchName::main())
            }
        }
        _ => (default_db, BranchName::main()),
    };

    // Wake-on-connect right during startup if branch is suspended!
    if let Err(e) = compute.backend.ensure_awake(&db_name, &branch_name).await {
        write_error_response(&mut stream, &format!("wake failed: {e}")).await?;
        return Ok(());
    }

    // Send AuthenticationOk + standard ParameterStatus + BackendKeyData + ReadyForQuery.
    write_pg_msg(&mut stream, b'R', &0u32.to_be_bytes()).await?;
    for (k, v) in [
        ("server_version", "15.0"),
        ("server_encoding", "UTF8"),
        ("client_encoding", "UTF8"),
        ("DateStyle", "ISO, MDY"),
        ("integer_datetimes", "on"),
        ("standard_conforming_strings", "on"),
    ] {
        let mut p = Vec::new();
        p.extend_from_slice(k.as_bytes());
        p.push(0);
        p.extend_from_slice(v.as_bytes());
        p.push(0);
        write_pg_msg(&mut stream, b'S', &p).await?;
    }
    let mut bkd = Vec::with_capacity(8);
    bkd.extend_from_slice(&1u32.to_be_bytes());
    bkd.extend_from_slice(&1u32.to_be_bytes());
    write_pg_msg(&mut stream, b'K', &bkd).await?;
    write_pg_msg(&mut stream, b'Z', b"I").await?;
    stream.flush().await?;

    // 2. Main query loop supporting both Simple Query ('Q') and Extended Query ('P'/'B'/'D'/'E'/'S').
    let mut prepared: BTreeMap<String, String> = BTreeMap::new();
    let mut portals: BTreeMap<String, String> = BTreeMap::new();

    loop {
        let mut msg_hdr = [0u8; 5];
        if stream.read_exact(&mut msg_hdr).await.is_err() {
            break;
        }
        let tag = msg_hdr[0];
        let len = u32::from_be_bytes([msg_hdr[1], msg_hdr[2], msg_hdr[3], msg_hdr[4]]) as usize;
        if !(4..=4 * 1024 * 1024).contains(&len) {
            break;
        }
        let mut payload = vec![0u8; len - 4];
        stream.read_exact(&mut payload).await?;

        match tag {
            b'X' => break, // Terminate
            b'Q' => {
                let query = cstr_prefix(&payload);
                for stmt in split_statements(&query) {
                    match compute.execute_sql(&db_name, &branch_name, &stmt).await {
                        Ok(res) => write_query_result(&mut stream, &res).await?,
                        Err(e) => {
                            write_error_response(&mut stream, &e).await?;
                            break;
                        }
                    }
                }
                write_pg_msg(&mut stream, b'Z', b"I").await?;
                stream.flush().await?;
            }
            b'P' => {
                // Parse: stmt_name\0 query\0 int16 num_params ...
                let (stmt_name, rest) = split_cstr(&payload);
                let (query, _) = split_cstr(rest);
                prepared.insert(stmt_name, query);
                write_pg_msg(&mut stream, b'1', &[]).await?; // ParseComplete
            }
            b'B' => {
                // Bind: portal\0 stmt\0 int16 nfmt ... int16 nparams (int32 len + bytes)...
                let (portal, rest) = split_cstr(&payload);
                let (stmt_name, mut cur) = split_cstr(rest);
                let base_sql = prepared.get(&stmt_name).cloned().unwrap_or_default();
                let mut bound_params: Vec<Option<String>> = Vec::new();
                if cur.len() >= 2 {
                    let nfmt = u16::from_be_bytes([cur[0], cur[1]]) as usize;
                    cur = &cur[2.min(cur.len())..];
                    let skip = (nfmt * 2).min(cur.len());
                    cur = &cur[skip..];
                    if cur.len() >= 2 {
                        let nparams = u16::from_be_bytes([cur[0], cur[1]]) as usize;
                        cur = &cur[2..];
                        for _ in 0..nparams {
                            if cur.len() < 4 {
                                break;
                            }
                            let plen = i32::from_be_bytes([cur[0], cur[1], cur[2], cur[3]]);
                            cur = &cur[4..];
                            if plen < 0 {
                                bound_params.push(None);
                            } else {
                                let n = (plen as usize).min(cur.len());
                                bound_params.push(Some(
                                    String::from_utf8_lossy(&cur[..n]).to_string(),
                                ));
                                cur = &cur[n..];
                            }
                        }
                    }
                }
                let substituted = substitute_pg_params(&base_sql, &bound_params);
                portals.insert(portal, substituted);
                write_pg_msg(&mut stream, b'2', &[]).await?; // BindComplete
            }
            b'D' => {
                // Describe: minimal NoData / ParameterDescription response
                if payload.first() == Some(&b'S') {
                    write_pg_msg(&mut stream, b't', &0u16.to_be_bytes()).await?;
                }
                write_pg_msg(&mut stream, b'n', &[]).await?;
            }
            b'E' => {
                let (portal, _) = split_cstr(&payload);
                let sql = portals.get(&portal).cloned().unwrap_or_default();
                match compute.execute_sql(&db_name, &branch_name, &sql).await {
                    Ok(res) => write_query_result(&mut stream, &res).await?,
                    Err(e) => write_error_response(&mut stream, &e).await?,
                }
            }
            b'S' => {
                // Sync
                write_pg_msg(&mut stream, b'Z', b"I").await?;
                stream.flush().await?;
            }
            b'C' => {
                // Close
                write_pg_msg(&mut stream, b'3', &[]).await?;
            }
            _ => {}
        }
    }
    Ok(())
}

async fn write_pg_msg(stream: &mut TcpStream, tag: u8, payload: &[u8]) -> io::Result<()> {
    let len = (payload.len() + 4) as u32;
    let mut buf = Vec::with_capacity(5 + payload.len());
    buf.push(tag);
    buf.extend_from_slice(&len.to_be_bytes());
    buf.extend_from_slice(payload);
    stream.write_all(&buf).await
}

async fn write_query_result(stream: &mut TcpStream, res: &QueryResult) -> io::Result<()> {
    if !res.columns.is_empty() {
        let mut rd = Vec::new();
        rd.extend_from_slice(&(res.columns.len() as u16).to_be_bytes());
        for col in &res.columns {
            rd.extend_from_slice(col.as_bytes());
            rd.push(0);
            rd.extend_from_slice(&0u32.to_be_bytes()); // table OID
            rd.extend_from_slice(&0u16.to_be_bytes()); // attr num
            rd.extend_from_slice(&25u32.to_be_bytes()); // TEXTOID
            rd.extend_from_slice(&(-1i16).to_be_bytes()); // typlen
            rd.extend_from_slice(&(-1i32).to_be_bytes()); // typmod
            rd.extend_from_slice(&0u16.to_be_bytes()); // text format
        }
        write_pg_msg(stream, b'T', &rd).await?;
        for row in &res.rows {
            let mut dr = Vec::new();
            dr.extend_from_slice(&(row.len() as u16).to_be_bytes());
            for cell in row {
                match cell {
                    None => dr.extend_from_slice(&(-1i32).to_be_bytes()),
                    Some(v) => {
                        let b = v.as_bytes();
                        dr.extend_from_slice(&(b.len() as i32).to_be_bytes());
                        dr.extend_from_slice(b);
                    }
                }
            }
            write_pg_msg(stream, b'D', &dr).await?;
        }
    }
    let mut cc = res.command_tag.as_bytes().to_vec();
    cc.push(0);
    write_pg_msg(stream, b'C', &cc).await
}

async fn write_error_response(stream: &mut TcpStream, msg: &str) -> io::Result<()> {
    let mut body = Vec::new();
    body.push(b'S');
    body.extend_from_slice(b"ERROR\0");
    body.push(b'C');
    body.extend_from_slice(b"42000\0");
    body.push(b'M');
    body.extend_from_slice(msg.as_bytes());
    body.push(0);
    body.push(0);
    write_pg_msg(stream, b'E', &body).await
}

// --- Page serialization & SQL parser helpers ---

fn encode_page<T: Serialize>(val: &T) -> io::Result<Vec<u8>> {
    let payload = serde_json::to_vec(val).map_err(io::Error::other)?;
    if payload.len() > MAX_PAGE_PAYLOAD {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "page payload exceeds 4 KiB page size",
        ));
    }
    let mut page = vec![0u8; PAGE_SIZE];
    page[..4].copy_from_slice(&(payload.len() as u32).to_le_bytes());
    page[4..4 + payload.len()].copy_from_slice(&payload);
    Ok(page)
}

fn decode_page<T: Default + for<'de> Deserialize<'de>>(page: &[u8]) -> io::Result<T> {
    if page.len() < 4 {
        return Ok(T::default());
    }
    let len = u32::from_le_bytes([page[0], page[1], page[2], page[3]]) as usize;
    if len == 0 {
        return Ok(T::default());
    }
    if 4 + len > page.len() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "corrupt page length header",
        ));
    }
    serde_json::from_slice(&page[4..4 + len])
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}

fn ok_tag(tag: &str, lsn: Lsn) -> QueryResult {
    QueryResult {
        columns: Vec::new(),
        rows: Vec::new(),
        command_tag: tag.to_string(),
        lsn,
    }
}

fn strip_prefix_ci<'a>(s: &'a str, prefix: &str) -> Option<&'a str> {
    if s.len() >= prefix.len() && s[..prefix.len()].eq_ignore_ascii_case(prefix) {
        Some(&s[prefix.len()..])
    } else {
        None
    }
}

fn find_kw_ci(s: &str, kw: &str) -> Option<usize> {
    let bytes = s.as_bytes();
    let klen = kw.len();
    let mut in_quote = false;
    let mut i = 0;
    while i + klen <= bytes.len() {
        if bytes[i] == b'\'' {
            in_quote = !in_quote;
            i += 1;
            continue;
        }
        if !in_quote && s[i..i + klen].eq_ignore_ascii_case(kw) {
            let left_ok = i == 0 || !bytes[i - 1].is_ascii_alphanumeric() && bytes[i - 1] != b'_';
            let right_ok = i + klen == bytes.len()
                || !bytes[i + klen].is_ascii_alphanumeric() && bytes[i + klen] != b'_';
            if left_ok && right_ok {
                return Some(i);
            }
        }
        i += 1;
    }
    None
}

fn clean_ident(s: &str) -> String {
    s.trim()
        .trim_matches('"')
        .trim_matches('`')
        .to_ascii_lowercase()
}

fn split_csv(s: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut in_quote = false;
    let mut depth = 0usize;
    let mut chars = s.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\'' => {
                cur.push(c);
                if in_quote && chars.peek() == Some(&'\'') {
                    cur.push(chars.next().unwrap());
                } else {
                    in_quote = !in_quote;
                }
            }
            '(' if !in_quote => {
                depth += 1;
                cur.push(c);
            }
            ')' if !in_quote => {
                depth = depth.saturating_sub(1);
                cur.push(c);
            }
            ',' if !in_quote && depth == 0 => {
                out.push(cur.trim().to_string());
                cur.clear();
            }
            _ => cur.push(c),
        }
    }
    if !cur.trim().is_empty() {
        out.push(cur.trim().to_string());
    }
    out
}

fn split_statements(s: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut in_quote = false;
    for c in s.chars() {
        if c == '\'' {
            in_quote = !in_quote;
            cur.push(c);
        } else if c == ';' && !in_quote {
            if !cur.trim().is_empty() {
                out.push(cur.trim().to_string());
            }
            cur.clear();
        } else {
            cur.push(c);
        }
    }
    if !cur.trim().is_empty() {
        out.push(cur.trim().to_string());
    }
    out
}

fn parse_sql_literal(raw: &str) -> Option<String> {
    let t = raw.trim();
    if t.eq_ignore_ascii_case("NULL") {
        return None;
    }
    if t.starts_with('\'') && t.ends_with('\'') && t.len() >= 2 {
        return Some(t[1..t.len() - 1].replace("''", "'"));
    }
    Some(t.to_string())
}

fn split_returning(s: &str) -> (&str, Option<Vec<String>>) {
    if let Some(idx) = find_kw_ci(s, "RETURNING") {
        let cols = split_csv(&s[idx + 9..])
            .into_iter()
            .map(|c| clean_ident(&c))
            .collect();
        (s[..idx].trim(), Some(cols))
    } else {
        (s, None)
    }
}

fn project_returning(
    returning_cols: &Option<Vec<String>>,
    rows: &[BTreeMap<String, Option<String>>],
) -> (Vec<String>, Vec<Vec<Option<String>>>) {
    let Some(cols) = returning_cols else {
        return (Vec::new(), Vec::new());
    };
    let projected = rows
        .iter()
        .map(|r| cols.iter().map(|c| r.get(c).cloned().flatten()).collect())
        .collect();
    (cols.clone(), projected)
}

fn parse_where(clause: &str) -> Result<Vec<(String, Option<String>)>, String> {
    let mut preds = Vec::new();
    let mut rest = clause.trim();
    while !rest.is_empty() {
        let part = if let Some(idx) = find_kw_ci(rest, "AND") {
            let p = rest[..idx].trim();
            rest = rest[idx + 3..].trim();
            p
        } else {
            let p = rest;
            rest = "";
            p
        };
        let (lhs, rhs) = part
            .split_once('=')
            .ok_or_else(|| format!("unsupported WHERE condition: {part}"))?;
        preds.push((clean_ident(lhs), parse_sql_literal(rhs)));
    }
    Ok(preds)
}

fn matches_where(
    row: &BTreeMap<String, Option<String>>,
    preds: &[(String, Option<String>)],
) -> bool {
    preds
        .iter()
        .all(|(col, expected)| row.get(col).cloned().flatten() == *expected)
}

fn cstr_prefix(bytes: &[u8]) -> String {
    let end = bytes.iter().position(|&b| b == 0).unwrap_or(bytes.len());
    String::from_utf8_lossy(&bytes[..end]).to_string()
}

fn split_cstr(bytes: &[u8]) -> (String, &[u8]) {
    match bytes.iter().position(|&b| b == 0) {
        Some(pos) => (
            String::from_utf8_lossy(&bytes[..pos]).to_string(),
            &bytes[pos + 1..],
        ),
        None => (String::from_utf8_lossy(bytes).to_string(), &[]),
    }
}

fn substitute_pg_params(sql: &str, params: &[Option<String>]) -> String {
    let mut out = sql.to_string();
    // Replace highest index first so `$10` isn't partially matched by `$1`.
    for (idx, val) in params.iter().enumerate().rev() {
        let placeholder = format!("${}", idx + 1);
        let lit = match val {
            None => "NULL".to_string(),
            Some(v) => format!("'{}'", v.replace('\'', "''")),
        };
        out = out.replace(&placeholder, &lit);
    }
    out
}
