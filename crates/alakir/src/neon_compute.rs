//! Stateless page-cached Compute Engine + PostgreSQL v3 Wire Protocol (`pgwire`) server
//! for Mini-Neon Postgres.
//!
//! - **100% stateless on disk:** holds zero local files; every read fetches 4 KiB pages via
//!   `GetPage@LSN` from the S3-backed LSM PageServer, and every write commits an atomic
//!   fenced `WalEntry` to the Multi-Raft Safekeeper quorum.
//! - **Real PostgreSQL-compatible SQL:** powered by `sqlparser` (`PostgreSqlDialect`) and
//!   `neon_sql` typed expression/relational evaluation (JOINs, GROUP BY, aggregates, CTEs,
//!   subqueries, UNION/INTERSECT/EXCEPT, views, `information_schema`/`pg_catalog`, constraints,
//!   `ON CONFLICT DO UPDATE`, `RETURNING`, and `AT LSN <n>` time travel).
//! - **Real ACID multi-statement transactions:** per-connection `NeonSession` buffers dirty
//!   pages at `snapshot_lsn`, provides Read-Your-Own-Writes + `SAVEPOINT`s + `ROLLBACK` with
//!   zero Safekeeper traffic, and commits atomically via `expected_lsn: Some(snapshot_lsn)`
//!   (mapping concurrent write conflicts to PostgreSQL SQLSTATE `40001`).

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::ops::Bound;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use alakir_core::safekeeper::{CommittedWalEntry, Lsn, PAGE_SIZE, PageId, WalEntry, WalRecord};
use alakir_core::types::{BranchName, DbName};
use serde::{Deserialize, Serialize};
use sqlparser::ast::{
    self, AlterTableOperation, AssignmentTarget, ColumnDef, ColumnOption, ConflictTarget,
    CreateTable, Delete, FromTable, Insert, ObjectName, ObjectType, OnConflictAction, OnInsert,
    Query, RenameTableNameKind, SelectItem, Statement, TableConstraint, TableFactor, TableObject,
    TableWithJoins, Update, UpdateTableFromKind,
};
use tokio::sync::Mutex;

use crate::neon_btree::{
    BTreeEntryKey, BTreePageStore, IndexVal, RowTid, btree_bulk_build, btree_insert,
    btree_point_lookup, btree_range_scan, btree_read_meta, btree_remove, encode_btree_page,
    sql_tuple_to_index_key,
};
use crate::neon_sql::{
    Catalog, FkAction, ForeignKeyMeta, HeapPage, IndexBound, IndexMeta, IndexScanPlan,
    QueryContext, Relation, RowScope, SqlError, SqlType, SqlVal, TableMeta, collect_col_refs,
    collect_expr_tables, collect_query_tables, collect_twj_tables, collect_with_tables,
    default_expr_name, eval_expr, eval_query, eval_row_predicate, eval_with_ctes,
    explain_statement, extract_at_lsn, ident_lower, obj_name_last, parse_pg_sql, parse_sql_expr,
    plan_index_scan, split_and_conjuncts,
};
use crate::runtime::BoxFuture;

const CATALOG_PAGE: PageId = PageId::new(0, 0);
const MAX_PAGE_PAYLOAD: usize = PAGE_SIZE - 4;

/// Backend interface connecting a stateless `NeonCompute` to Safekeeper + PageServer.
pub trait NeonComputeBackend: Send + Sync {
    /// Wake the branch if suspended and ensure this node (or target primary) can serve it.
    fn ensure_awake<'a>(
        &'a self,
        db: &'a DbName,
        branch: &'a BranchName,
    ) -> BoxFuture<'a, io::Result<()>>;

    /// Current active Chubby lease `fence_token` for `(db, branch)`.
    fn fence_token<'a>(
        &'a self,
        db: &'a DbName,
        branch: &'a BranchName,
    ) -> BoxFuture<'a, io::Result<u64>>;

    /// Current committed LSN visible for `(db, branch)`.
    fn committed_lsn<'a>(
        &'a self,
        db: &'a DbName,
        branch: &'a BranchName,
    ) -> BoxFuture<'a, io::Result<Lsn>>;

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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueryResult {
    pub columns: Vec<String>,
    #[serde(default)]
    pub col_oids: Vec<u32>,
    pub rows: Vec<Vec<Option<String>>>,
    pub command_tag: String,
    pub lsn: Lsn,
}

#[derive(Debug, Clone)]
struct SavepointState {
    name: String,
    dirty_pages: BTreeMap<PageId, Vec<u8>>,
    aborted: bool,
}

#[derive(Debug, Clone)]
struct TxState {
    snapshot_lsn: Lsn,
    dirty_pages: BTreeMap<PageId, Vec<u8>>,
    aborted: bool,
    savepoints: Vec<SavepointState>,
}

/// Per-connection ACID transaction session state for Mini-Neon Compute (`pgwire` & scripted SQL).
#[derive(Debug)]
pub struct NeonSession {
    tx: Option<TxState>,
    search_path: String,
}

impl Default for NeonSession {
    fn default() -> Self {
        Self::new()
    }
}

impl NeonSession {
    pub fn new() -> Self {
        Self {
            tx: None,
            search_path: "public".to_string(),
        }
    }

    pub fn in_transaction(&self) -> bool {
        self.tx.is_some()
    }

    pub fn is_aborted(&self) -> bool {
        self.tx.as_ref().is_some_and(|t| t.aborted)
    }

    /// PostgreSQL `ReadyForQuery` (`Z`) transaction status indicator byte:
    /// - `b'I'`: idle (not in a transaction block)
    /// - `b'T'`: in a transaction block
    /// - `b'E'`: in a failed transaction block (queries rejected until `ROLLBACK`)
    pub fn tx_status_byte(&self) -> u8 {
        match &self.tx {
            None => b'I',
            Some(t) if t.aborted => b'E',
            Some(_) => b'T',
        }
    }
}

type PageCacheKey = (String, String, Lsn, PageId);
type TableCacheKey = (String, String, u32);
type StoredRow = BTreeMap<String, Option<String>>;

struct CachedTable {
    meta: TableMeta,
    /// Rows stored per 4 KiB heap block (`0..meta.nblocks`), addressed by `RowTid(blkno, slot)`.
    blocks: Vec<Vec<StoredRow>>,
    /// Lazily materialized flat row slice (only allocated when a `SeqScan` needs all rows).
    flat_rows: OnceLock<Arc<Vec<StoredRow>>>,
    unique_maps: BTreeMap<Vec<String>, BTreeMap<Vec<SqlVal>, RowTid>>,
    /// Secondary & partial B-tree indexes keyed by lowercase index name:
    /// `index_name -> BTreeMap<key_tuple, Vec<RowTid>>` (O(log N + K) point, prefix, range, LIKE 'foo%').
    secondary_indexes: BTreeMap<String, BTreeMap<Vec<SqlVal>, Vec<RowTid>>>,
}

struct CachedTableEntry {
    lsn: Lsn,
    table: Arc<CachedTable>,
}

impl CachedTable {
    fn matches_meta(&self, meta: &TableMeta) -> bool {
        self.meta.columns == meta.columns
            && self.meta.col_types == meta.col_types
            && self.meta.primary_key == meta.primary_key
            && self.meta.primary_key_cols == meta.primary_key_cols
            && self.meta.pk_index_rel_id == meta.pk_index_rel_id
            && self.meta.unique_constraints == meta.unique_constraints
            && self.meta.indexes == meta.indexes
    }

    fn get_row(&self, tid: RowTid) -> Option<&StoredRow> {
        self.blocks
            .get(tid.blkno as usize)
            .and_then(|b| b.get(tid.slot as usize))
    }

    fn flat_rows(&self) -> Arc<Vec<StoredRow>> {
        self.flat_rows
            .get_or_init(|| {
                let total: usize = self.blocks.iter().map(Vec::len).sum();
                let mut out = Vec::with_capacity(total);
                for b in &self.blocks {
                    out.extend(b.iter().cloned());
                }
                Arc::new(out)
            })
            .clone()
    }

    fn find_unique_conflict(
        &self,
        tbl_name: &str,
        meta: &TableMeta,
        row: &StoredRow,
    ) -> Option<(RowTid, String, Vec<String>)> {
        for (suffix, cols) in meta.all_unique_key_sets() {
            if let Some(kt) = row_key_tuple(meta, row, &cols)
                && let Some(map) = self.unique_maps.get(&cols)
                && let Some(&conflict_tid) = map.get(&kt)
            {
                return Some((conflict_tid, format!("{tbl_name}_{suffix}"), cols));
            }
        }
        None
    }

    fn find_unique_conflict_excluding(
        &self,
        tbl_name: &str,
        meta: &TableMeta,
        row: &StoredRow,
        excluded_tids: &BTreeSet<RowTid>,
    ) -> Option<(RowTid, String, Vec<String>)> {
        for (suffix, cols) in meta.all_unique_key_sets() {
            if let Some(kt) = row_key_tuple(meta, row, &cols)
                && let Some(map) = self.unique_maps.get(&cols)
                && let Some(&conflict_tid) = map.get(&kt)
                && !excluded_tids.contains(&conflict_tid)
            {
                return Some((conflict_tid, format!("{tbl_name}_{suffix}"), cols));
            }
        }
        None
    }

    fn remove_row_from_indexes(
        meta: &TableMeta,
        unique_maps: &mut BTreeMap<Vec<String>, BTreeMap<Vec<SqlVal>, RowTid>>,
        secondary_indexes: &mut BTreeMap<String, BTreeMap<Vec<SqlVal>, Vec<RowTid>>>,
        parsed_preds: &[(String, Vec<String>, Option<ast::Expr>)],
        row: &StoredRow,
        tid: RowTid,
    ) {
        for (cols, map) in unique_maps.iter_mut() {
            if let Some(kt) = row_key_tuple(meta, row, cols)
                && map.get(&kt) == Some(&tid)
            {
                map.remove(&kt);
            }
        }
        for (idx_name, cols, pred_expr) in parsed_preds {
            if let Some(pe) = pred_expr
                && !eval_row_predicate(meta, row, pe)
            {
                continue;
            }
            let kt = row_index_tuple(meta, row, cols);
            if let Some(btree) = secondary_indexes.get_mut(idx_name)
                && let Some(tids) = btree.get_mut(&kt)
            {
                tids.retain(|&t| t != tid);
                if tids.is_empty() {
                    btree.remove(&kt);
                }
            }
        }
    }

    fn insert_row_into_indexes(
        meta: &TableMeta,
        unique_maps: &mut BTreeMap<Vec<String>, BTreeMap<Vec<SqlVal>, RowTid>>,
        secondary_indexes: &mut BTreeMap<String, BTreeMap<Vec<SqlVal>, Vec<RowTid>>>,
        parsed_preds: &[(String, Vec<String>, Option<ast::Expr>)],
        row: &StoredRow,
        tid: RowTid,
    ) {
        for (cols, map) in unique_maps.iter_mut() {
            if let Some(kt) = row_key_tuple(meta, row, cols) {
                map.insert(kt, tid);
            }
        }
        for (idx_name, cols, pred_expr) in parsed_preds {
            if let Some(pe) = pred_expr
                && !eval_row_predicate(meta, row, pe)
            {
                continue;
            }
            let kt = row_index_tuple(meta, row, cols);
            let vec = secondary_indexes
                .entry(idx_name.clone())
                .or_default()
                .entry(kt)
                .or_default();
            if let Err(pos) = vec.binary_search(&tid) {
                vec.insert(pos, tid);
            }
        }
    }

    /// Incrementally patch ONLY the dirty 4 KiB heap blocks (`INSERT`, in-place HOT `UPDATE`,
    /// overflow `UPDATE`, or `DELETE`) directly onto this cached table in `O(rows_on_dirty_blocks)`
    /// without re-reading untouched blocks or rebuilding indexes over the whole table!
    fn try_apply_dirty_pages(&mut self, dirty_pages: &BTreeMap<u32, Vec<u8>>) -> bool {
        if dirty_pages.is_empty() {
            return true;
        }
        let mut decoded: Vec<(u32, HeapPage)> = Vec::with_capacity(dirty_pages.len());
        for (&blkno, bytes) in dirty_pages {
            let Ok(hp) = decode_page::<HeapPage>(bytes) else {
                return false;
            };
            decoded.push((blkno, hp));
        }

        let parsed_preds: Vec<(String, Vec<String>, Option<ast::Expr>)> = self
            .meta
            .indexes
            .iter()
            .filter_map(|idx_meta| {
                let pred_expr = match idx_meta.predicate.as_deref() {
                    Some(s) => Some(parse_sql_expr(s).ok()?),
                    None => None,
                };
                Some((idx_meta.name.clone(), idx_meta.columns.clone(), pred_expr))
            })
            .collect();

        // Phase 1: remove changed/deleted rows across all dirty blocks first (supports cross-row key swaps!).
        // Phase 2: insert updated/new rows across all dirty blocks.
        let mut to_insert: Vec<(RowTid, StoredRow)> = Vec::new();
        for (blkno, hp) in decoded {
            let bidx = blkno as usize;
            if bidx >= self.blocks.len() {
                self.blocks.resize_with(bidx + 1, Vec::new);
            }
            let old_rows = &self.blocks[bidx];
            let new_rows = &hp.rows;

            if old_rows.len() == new_rows.len() {
                // Fast path for in-place `UPDATE`: only touch slots whose row actually changed,
                // and skip indexes whose indexed columns/predicate did not change (HOT optimization)!
                for (slot, (old_r, new_r)) in old_rows.iter().zip(new_rows.iter()).enumerate() {
                    if old_r == new_r {
                        continue;
                    }
                    let tid = RowTid::new(blkno, slot as u16);
                    for (cols, map) in &mut self.unique_maps {
                        let old_k = row_key_tuple(&self.meta, old_r, cols);
                        let new_k = row_key_tuple(&self.meta, new_r, cols);
                        if old_k != new_k {
                            if let Some(ok) = old_k
                                && map.get(&ok) == Some(&tid)
                            {
                                map.remove(&ok);
                            }
                            if let Some(nk) = new_k {
                                map.insert(nk, tid);
                            }
                        }
                    }
                    for (idx_name, cols, pred_expr) in &parsed_preds {
                        let old_in = pred_expr
                            .as_ref()
                            .is_none_or(|pe| eval_row_predicate(&self.meta, old_r, pe));
                        let new_in = pred_expr
                            .as_ref()
                            .is_none_or(|pe| eval_row_predicate(&self.meta, new_r, pe));
                        let old_k = old_in.then(|| row_index_tuple(&self.meta, old_r, cols));
                        let new_k = new_in.then(|| row_index_tuple(&self.meta, new_r, cols));
                        if old_k == new_k {
                            continue; // HOT skip!
                        }
                        if let Some(ok) = old_k
                            && let Some(btree) = self.secondary_indexes.get_mut(idx_name)
                            && let Some(tids) = btree.get_mut(&ok)
                        {
                            tids.retain(|&t| t != tid);
                            if tids.is_empty() {
                                btree.remove(&ok);
                            }
                        }
                        if let Some(nk) = new_k {
                            let vec = self
                                .secondary_indexes
                                .entry(idx_name.clone())
                                .or_default()
                                .entry(nk)
                                .or_default();
                            if let Err(pos) = vec.binary_search(&tid) {
                                vec.insert(pos, tid);
                            }
                        }
                    }
                }
            } else if new_rows.len() > old_rows.len() && new_rows[..old_rows.len()] == old_rows[..]
            {
                // Pure tail-append `INSERT` on `blkno`: only insert newly appended slots!
                for (slot, r) in new_rows.iter().enumerate().skip(old_rows.len()) {
                    to_insert.push((RowTid::new(blkno, slot as u16), r.clone()));
                }
            } else {
                // `DELETE` or non-tail rewrite on this single block: re-index ONLY `blkno` (~10-20 rows)!
                for (slot, old_r) in old_rows.iter().enumerate() {
                    Self::remove_row_from_indexes(
                        &self.meta,
                        &mut self.unique_maps,
                        &mut self.secondary_indexes,
                        &parsed_preds,
                        old_r,
                        RowTid::new(blkno, slot as u16),
                    );
                }
                for (slot, new_r) in new_rows.iter().enumerate() {
                    to_insert.push((RowTid::new(blkno, slot as u16), new_r.clone()));
                }
            }
            self.blocks[bidx] = hp.rows;
        }

        for (tid, row) in to_insert {
            Self::insert_row_into_indexes(
                &self.meta,
                &mut self.unique_maps,
                &mut self.secondary_indexes,
                &parsed_preds,
                &row,
                tid,
            );
        }

        self.flat_rows = OnceLock::new();
        self.meta.nblocks = self.blocks.len() as u32;
        true
    }

    fn scan_secondary_range_tids(
        &self,
        index_name: &str,
        eq_prefix: &[SqlVal],
        low: &IndexBound,
        high: &IndexBound,
    ) -> Vec<RowTid> {
        let Some(btree) = self.secondary_indexes.get(index_name) else {
            return Vec::new();
        };
        let k = eq_prefix.len();
        if matches!(low, IndexBound::Unbounded)
            && matches!(high, IndexBound::Unbounded)
            && let Some(first_key) = btree.keys().next()
            && first_key.len() == k
        {
            return btree.get(eq_prefix).cloned().unwrap_or_default();
        }

        let start_bound = match low {
            IndexBound::Unbounded => {
                if eq_prefix.is_empty() {
                    Bound::Unbounded
                } else {
                    Bound::Included(eq_prefix.to_vec())
                }
            }
            IndexBound::Included(v) | IndexBound::Excluded(v) => {
                let mut start = eq_prefix.to_vec();
                start.push(v.clone());
                Bound::Included(start)
            }
        };

        let mut matched = Vec::new();
        for (key, row_tids) in btree.range::<Vec<SqlVal>, _>((start_bound, Bound::Unbounded)) {
            if key.len() < k || key[..k] != eq_prefix[..] {
                break;
            }
            if let Some(col_val) = key.get(k) {
                if col_val.is_null()
                    && (!matches!(low, IndexBound::Unbounded)
                        || !matches!(high, IndexBound::Unbounded))
                {
                    break;
                }
                match low {
                    IndexBound::Excluded(lo) if col_val <= lo => continue,
                    IndexBound::Included(lo) if col_val < lo => continue,
                    _ => {}
                }
                match high {
                    IndexBound::Included(hi) if col_val > hi => break,
                    IndexBound::Excluded(hi) if col_val >= hi => break,
                    _ => {}
                }
            }
            matched.extend(row_tids.iter().copied());
        }
        matched
    }

    fn exec_index_plan_tids(&self, plan: &IndexScanPlan) -> Vec<RowTid> {
        match plan {
            IndexScanPlan::UniqueEq {
                key_cols,
                key_tuple,
                ..
            } => self
                .unique_maps
                .get(key_cols)
                .and_then(|m| m.get(key_tuple))
                .copied()
                .into_iter()
                .collect(),
            IndexScanPlan::SecondaryRange {
                index_name,
                eq_prefix,
                low,
                high,
                ..
            } => self.scan_secondary_range_tids(index_name, eq_prefix, low, high),
        }
    }

    fn exec_index_plan(&self, plan: &IndexScanPlan) -> Vec<StoredRow> {
        self.exec_index_plan_tids(plan)
            .into_iter()
            .filter_map(|tid| self.get_row(tid).cloned())
            .collect()
    }

    /// Look up all rows matching `col IN vals` using an exact single-column PK/UNIQUE map or any
    /// non-partial secondary index whose leading column is `col`. Returns `None` if no index
    /// covers `col` (in which case the caller falls back to the full table slice).
    fn lookup_eq_column(&self, col: &str, vals: &BTreeSet<SqlVal>) -> Option<Vec<StoredRow>> {
        if vals.is_empty() {
            return Some(Vec::new());
        }
        let single_col = vec![col.to_string()];
        if let Some(map) = self.unique_maps.get(&single_col) {
            let mut tids = BTreeSet::new();
            for v in vals {
                if let Some(&tid) = map.get(std::slice::from_ref(v)) {
                    tids.insert(tid);
                }
            }
            return Some(
                tids.into_iter()
                    .filter_map(|t| self.get_row(t).cloned())
                    .collect(),
            );
        }
        for idx_meta in &self.meta.indexes {
            if idx_meta.predicate.is_some()
                || idx_meta.columns.first().map(String::as_str) != Some(col)
            {
                continue;
            }
            let Some(btree) = self.secondary_indexes.get(&idx_meta.name) else {
                continue;
            };
            let exact_len = idx_meta.columns.len() == 1;
            let mut tids = BTreeSet::new();
            for v in vals {
                let prefix = [v.clone()];
                if exact_len {
                    if let Some(row_tids) = btree.get(prefix.as_slice()) {
                        tids.extend(row_tids.iter().copied());
                    }
                } else {
                    for (key, row_tids) in btree.range::<Vec<SqlVal>, _>((
                        Bound::Included(prefix.to_vec()),
                        Bound::Unbounded,
                    )) {
                        if key.first() != Some(v) {
                            break;
                        }
                        tids.extend(row_tids.iter().copied());
                    }
                }
            }
            return Some(
                tids.into_iter()
                    .filter_map(|t| self.get_row(t).cloned())
                    .collect(),
            );
        }
        None
    }
}

/// Default in-memory Mini-Neon compute buffer pool size (64 MiB = 16,384 × 4 KiB pages).
pub const DEFAULT_NEON_PAGE_CACHE_BYTES: u64 = 64 * 1024 * 1024;

#[derive(Default)]
struct PageCacheState {
    tick: u64,
    /// `(db, branch, lsn, page_id) -> (4 KiB page bytes, last_access_tick)`
    entries: BTreeMap<PageCacheKey, (Vec<u8>, u64)>,
}

/// Stateless page-cached SQL compute engine backed strictly by `GetPage@LSN` + `AppendWal`.
pub struct NeonCompute {
    pub(crate) backend: Arc<dyn NeonComputeBackend>,
    next_tx_id: AtomicU64,
    /// Per-compute write serialization lock so concurrent commits serialize cleanly.
    write_lock: Mutex<()>,
    /// Bounded LRU in-memory page cache keyed by `(db, branch, lsn, page_id)` (zero disk state!).
    page_cache: Mutex<PageCacheState>,
    max_cached_pages: usize,
    /// LSN-versioned ephemeral PK/UNIQUE index & decoded-row cache keyed by `(db, branch, rel_id)`.
    /// Valid strictly when `entry.lsn == read_lsn`, `entry.table.matches_meta(meta)`, and no overlay touches `rel_id`.
    table_cache: Mutex<BTreeMap<TableCacheKey, CachedTableEntry>>,
    /// Counter of cold-cache `IndexScan`s served directly from persisted 4 KiB paged B+Trees (zero heap full-scan).
    pub btree_cold_scans: AtomicU64,
    /// Counter of HOT-style index updates skipped because indexed columns & `RowTid` did not change.
    pub btree_hot_skips: AtomicU64,
    /// Number of 4 KiB `WalRecord::PageImage` records committed in the most recent transaction.
    pub last_commit_wal_pages: AtomicU64,
}

impl NeonCompute {
    pub fn new(backend: Arc<dyn NeonComputeBackend>) -> Self {
        Self::with_page_cache_bytes(backend, DEFAULT_NEON_PAGE_CACHE_BYTES)
    }

    pub fn with_page_cache_bytes(backend: Arc<dyn NeonComputeBackend>, max_bytes: u64) -> Self {
        let mut seed_bytes = [0u8; 8];
        let _ = getrandom::getrandom(&mut seed_bytes);
        let initial_tx_id = (u64::from_le_bytes(seed_bytes) & 0xFFFF_FFFF_FFFF_0000) | 1;
        let max_cached_pages = ((max_bytes / PAGE_SIZE as u64) as usize).max(1);
        Self {
            backend,
            next_tx_id: AtomicU64::new(initial_tx_id),
            write_lock: Mutex::new(()),
            page_cache: Mutex::new(PageCacheState::default()),
            max_cached_pages,
            table_cache: Mutex::new(BTreeMap::new()),
            btree_cold_scans: AtomicU64::new(0),
            btree_hot_skips: AtomicU64::new(0),
            last_commit_wal_pages: AtomicU64::new(0),
        }
    }

    /// Return current Mini-Neon page buffer pool utilization (`used`, `capacity`, `usage_pct`).
    pub async fn page_cache_usage(&self) -> crate::api::CacheUsage {
        let guard = self.page_cache.lock().await;
        let entries = guard.entries.len();
        crate::api::CacheUsage::new(
            (entries as u64).saturating_mul(PAGE_SIZE as u64),
            (self.max_cached_pages as u64).saturating_mul(PAGE_SIZE as u64),
            entries,
            "bytes",
        )
    }

    /// Drop the entire ephemeral in-memory buffer pool & index cache (simulates compute wipe!).
    pub async fn wipe_buffer_pool(&self) {
        self.page_cache.lock().await.entries.clear();
        self.table_cache.lock().await.clear();
    }

    async fn try_get_warm_cached_table(
        &self,
        db: &DbName,
        branch: &BranchName,
        meta: &TableMeta,
        lsn: Lsn,
    ) -> Option<Arc<CachedTable>> {
        let key = (db.0.clone(), branch.0.clone(), meta.rel_id);
        let guard = self.table_cache.lock().await;
        if let Some(entry) = guard.get(&key)
            && entry.lsn == lsn
            && entry.table.matches_meta(meta)
        {
            return Some(entry.table.clone());
        }
        None
    }

    async fn load_cached_table(
        &self,
        db: &DbName,
        branch: &BranchName,
        meta: &TableMeta,
        lsn: Lsn,
    ) -> Result<Arc<CachedTable>, SqlError> {
        let key = (db.0.clone(), branch.0.clone(), meta.rel_id);
        if let Some(hit) = self.try_get_warm_cached_table(db, branch, meta, lsn).await {
            return Ok(hit);
        }
        let mut blocks = Vec::with_capacity(meta.nblocks as usize);
        for blkno in 0..meta.nblocks {
            let hp = self
                .load_heap_page_overlay(db, branch, meta.rel_id, blkno, lsn, None)
                .await?;
            blocks.push(hp.rows);
        }
        let mut unique_maps = BTreeMap::new();
        for (_, cols) in meta.all_unique_key_sets() {
            let mut map = BTreeMap::new();
            for (bidx, block_rows) in blocks.iter().enumerate() {
                for (slot, row) in block_rows.iter().enumerate() {
                    if let Some(kt) = row_key_tuple(meta, row, &cols) {
                        map.insert(kt, RowTid::new(bidx as u32, slot as u16));
                    }
                }
            }
            unique_maps.insert(cols, map);
        }
        let mut secondary_indexes = BTreeMap::new();
        for idx_meta in &meta.indexes {
            let pred_expr = idx_meta
                .predicate
                .as_deref()
                .and_then(|s| parse_sql_expr(s).ok());
            if idx_meta.predicate.is_some() && pred_expr.is_none() {
                continue;
            }
            let mut btree: BTreeMap<Vec<SqlVal>, Vec<RowTid>> = BTreeMap::new();
            for (bidx, block_rows) in blocks.iter().enumerate() {
                for (slot, row) in block_rows.iter().enumerate() {
                    if let Some(pe) = &pred_expr
                        && !eval_row_predicate(meta, row, pe)
                    {
                        continue;
                    }
                    let kt = row_index_tuple(meta, row, &idx_meta.columns);
                    btree
                        .entry(kt)
                        .or_default()
                        .push(RowTid::new(bidx as u32, slot as u16));
                }
            }
            secondary_indexes.insert(idx_meta.name.clone(), btree);
        }
        let table = Arc::new(CachedTable {
            meta: meta.clone(),
            blocks,
            flat_rows: OnceLock::new(),
            unique_maps,
            secondary_indexes,
        });
        let mut guard = self.table_cache.lock().await;
        if guard.len() >= 128 {
            guard.clear();
        }
        guard.insert(
            key,
            CachedTableEntry {
                lsn,
                table: table.clone(),
            },
        );
        Ok(table)
    }

    fn cache_page_locked(
        guard: &mut PageCacheState,
        max_cached_pages: usize,
        cache_key: PageCacheKey,
        bytes: Vec<u8>,
    ) {
        guard.tick = guard.tick.saturating_add(1);
        let tick = guard.tick;
        guard.entries.insert(cache_key.clone(), (bytes, tick));
        while guard.entries.len() > max_cached_pages {
            let victim = guard
                .entries
                .iter()
                .filter(|(k, _)| *k != &cache_key)
                .min_by_key(|(_, (_, t))| *t)
                .map(|(k, _)| k.clone());
            let Some(k) = victim else {
                break;
            };
            guard.entries.remove(&k);
        }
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
        {
            let mut guard = self.page_cache.lock().await;
            if guard.entries.contains_key(&cache_key) {
                guard.tick = guard.tick.saturating_add(1);
                let tick = guard.tick;
                if let Some((bytes, t)) = guard.entries.get_mut(&cache_key) {
                    *t = tick;
                    return Ok(bytes.clone());
                }
            }
        }
        let (_, bytes) = self
            .backend
            .get_page(db, branch, page_id, Some(lsn))
            .await?;
        let mut guard = self.page_cache.lock().await;
        Self::cache_page_locked(&mut guard, self.max_cached_pages, cache_key, bytes.clone());
        Ok(bytes)
    }

    async fn read_page_with_overlay(
        &self,
        db: &DbName,
        branch: &BranchName,
        page_id: PageId,
        lsn: Lsn,
        overlay: Option<&BTreeMap<PageId, Vec<u8>>>,
    ) -> Result<Vec<u8>, SqlError> {
        if let Some(map) = overlay
            && let Some(bytes) = map.get(&page_id)
        {
            return Ok(bytes.clone());
        }
        self.read_page_cached(db, branch, page_id, lsn)
            .await
            .map_err(|e| {
                let msg = e.to_string();
                if msg.contains("lsn_gc:") {
                    SqlError::serialization_failure(msg)
                } else {
                    SqlError::new("XX000", msg)
                }
            })
    }

    async fn load_catalog_overlay(
        &self,
        db: &DbName,
        branch: &BranchName,
        lsn: Lsn,
        overlay: Option<&BTreeMap<PageId, Vec<u8>>>,
    ) -> Result<Catalog, SqlError> {
        let first = self
            .read_page_with_overlay(db, branch, CATALOG_PAGE, lsn, overlay)
            .await?;
        if first.len() < 4 {
            return Ok(Catalog::default());
        }
        let total_len = u32::from_le_bytes([first[0], first[1], first[2], first[3]]) as usize;
        if total_len == 0 {
            return Ok(Catalog::default());
        }
        if total_len <= MAX_PAGE_PAYLOAD {
            return serde_json::from_slice(&first[4..4 + total_len])
                .map_err(|e| SqlError::new("XX000", e.to_string()));
        }
        let mut raw = Vec::with_capacity(total_len);
        raw.extend_from_slice(&first[4..]);
        let mut blkno = 1u32;
        while raw.len() < total_len {
            let page = self
                .read_page_with_overlay(db, branch, PageId::new(0, blkno), lsn, overlay)
                .await?;
            let need = (total_len - raw.len()).min(page.len());
            raw.extend_from_slice(&page[..need]);
            blkno += 1;
        }
        serde_json::from_slice(&raw).map_err(|e| SqlError::new("XX000", e.to_string()))
    }

    async fn load_heap_page_overlay(
        &self,
        db: &DbName,
        branch: &BranchName,
        rel_id: u32,
        blkno: u32,
        lsn: Lsn,
        overlay: Option<&BTreeMap<PageId, Vec<u8>>>,
    ) -> Result<HeapPage, SqlError> {
        let raw = self
            .read_page_with_overlay(db, branch, PageId::new(rel_id, blkno), lsn, overlay)
            .await?;
        decode_page(&raw).map_err(|e| SqlError::new("XX000", e.to_string()))
    }

    async fn load_tables_rows(
        &self,
        db: &DbName,
        branch: &BranchName,
        catalog: &Catalog,
        needed: &BTreeSet<String>,
        lsn: Lsn,
        overlay: Option<&BTreeMap<PageId, Vec<u8>>>,
    ) -> Result<BTreeMap<String, Arc<Vec<StoredRow>>>, SqlError> {
        let mut loaded = BTreeMap::new();
        for name in needed {
            if let Some(meta) = catalog.tables.get(name) {
                let has_table_overlay =
                    overlay.is_some_and(|o| o.keys().any(|pid| pid.rel == meta.rel_id));
                let rows = if !has_table_overlay {
                    self.load_cached_table(db, branch, meta, lsn)
                        .await?
                        .flat_rows()
                } else {
                    Arc::new(
                        self.load_table_rows_flat(db, branch, meta, lsn, overlay)
                            .await?,
                    )
                };
                loaded.insert(name.clone(), rows);
            }
        }
        Ok(loaded)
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
            records: records.clone(),
        };
        let committed = self.backend.append_wal(db, branch, entry).await?;

        // Strict `expected_lsn` CAS succeeded: no other transaction committed between
        // `expected_lsn` and `committed.lsn`. Apply write-through updates to our ephemeral
        // `page_cache` (catalog, dirty heap blocks, AND dirty 4 KiB B+Tree index pages) and
        // incrementally patch `table_cache` so INSERT/UPDATE/DELETE stay O(dirty_rows)!
        let mut dirty_by_rel: BTreeMap<u32, BTreeMap<u32, Vec<u8>>> = BTreeMap::new();
        let mut wal_pages: u64 = 0;
        for rec in records {
            if let WalRecord::PageImage { page_id, mut data } = rec {
                wal_pages += 1;
                // Mirror `PageServerCore::ingest_wal`: zero-pad trimmed WAL images back to
                // exact `PAGE_SIZE` (4096 bytes) so binary CBOR pages ending in 0x00 bytes
                // stay identical between write-through `page_cache` and `GetPage@LSN`.
                if data.len() < PAGE_SIZE {
                    data.resize(PAGE_SIZE, 0);
                }
                dirty_by_rel
                    .entry(page_id.rel)
                    .or_default()
                    .insert(page_id.blkno, data);
            }
        }
        self.last_commit_wal_pages
            .store(wal_pages, Ordering::Relaxed);
        {
            let mut pguard = self.page_cache.lock().await;
            for (&rel, pages) in &dirty_by_rel {
                for (&blkno, bytes) in pages {
                    let ck = (
                        db.0.clone(),
                        branch.0.clone(),
                        committed.lsn,
                        PageId::new(rel, blkno),
                    );
                    Self::cache_page_locked(&mut pguard, self.max_cached_pages, ck, bytes.clone());
                }
            }
        }
        {
            let mut tguard = self.table_cache.lock().await;
            let keys: Vec<TableCacheKey> = tguard
                .keys()
                .filter(|(d, b, _)| d == &db.0 && b == &branch.0)
                .cloned()
                .collect();
            for key in keys {
                let rel_id = key.2;
                let mut invalidate = false;
                if let Some(cached_entry) = tguard.get_mut(&key)
                    && cached_entry.lsn == expected_lsn
                {
                    match dirty_by_rel.get(&rel_id) {
                        None => {
                            cached_entry.lsn = committed.lsn;
                        }
                        Some(dirty_pages) => {
                            if let Some(table_mut) = Arc::get_mut(&mut cached_entry.table)
                                && table_mut.try_apply_dirty_pages(dirty_pages)
                            {
                                cached_entry.lsn = committed.lsn;
                            } else {
                                invalidate = true;
                            }
                        }
                    }
                }
                if invalidate {
                    tguard.remove(&key);
                }
            }
        }
        Ok(committed)
    }

    /// Infer PostgreSQL parameter type OIDs (`ParameterDescription`) for `$1..$N` placeholders
    /// via the unified `neon_types` binder so strongly-typed drivers like Go `pgx/v5` encode
    /// `int64`, `bool`, `float64`, `time.Time`, `[]string`, `[]int64`, and `jsonb` natively.
    pub async fn infer_param_oids(
        &self,
        db: &DbName,
        branch: &BranchName,
        raw_sql: &str,
        nparams: usize,
        session: &NeonSession,
    ) -> Vec<u32> {
        if nparams == 0 {
            return Vec::new();
        }
        let trimmed = raw_sql.trim().trim_end_matches(';').trim();
        if let Ok((clean_sql, _)) = extract_at_lsn(trimmed)
            && let Ok(stmts) = parse_pg_sql(&clean_sql)
            && let Some(stmt) = stmts.last()
            && let Ok((read_lsn, overlay)) = self.read_snapshot(db, branch, None, session).await
            && let Ok(raw_catalog) = self
                .load_catalog_overlay(db, branch, read_lsn, overlay)
                .await
        {
            let catalog = scope_catalog_view(&raw_catalog, &session.search_path);
            return crate::neon_types::analyze_stmt(&catalog, stmt, nparams).param_oids();
        }
        vec![25u32; nparams]
    }

    /// Describe output columns & PostgreSQL type OIDs for an Extended Query Protocol `Describe`
    /// (`'S'` / `'P'`) message without executing side effects or scanning table rows.
    pub async fn describe_sql(
        &self,
        db: &DbName,
        branch: &BranchName,
        raw_sql: &str,
        session: &NeonSession,
    ) -> Option<(Vec<String>, Vec<u32>)> {
        let trimmed = raw_sql.trim().trim_end_matches(';').trim();
        if trimmed.is_empty() {
            return None;
        }
        let (clean_sql, _) = extract_at_lsn(trimmed).ok()?;
        let stmts = parse_pg_sql(&clean_sql).ok()?;
        let stmt = stmts.last()?;
        let (read_lsn, overlay) = self.read_snapshot(db, branch, None, session).await.ok()?;
        let raw_catalog = self
            .load_catalog_overlay(db, branch, read_lsn, overlay)
            .await
            .ok()?;
        let catalog = scope_catalog_view(&raw_catalog, &session.search_path);
        crate::neon_types::analyze_stmt(&catalog, stmt, 0).output_names_and_oids()
    }

    /// Execute one or more semicolon-separated SQL statements with bound `$1, $2, ...` parameters
    /// (used by Elm-Wasm `Cmd::QueryDb` from both Durable Objects and Request Workers).
    pub async fn execute_sql_with_params(
        &self,
        db: &DbName,
        branch: &BranchName,
        raw_sql: &str,
        params: &[alakir_sdk::SqlParam],
    ) -> Result<QueryResult, String> {
        let bound = substitute_typed_sql_params(raw_sql, params);
        self.execute_sql(db, branch, &bound).await
    }

    /// Execute one or more semicolon-separated SQL statements in an ephemeral session
    /// (used by REST `/api/v1/pg/.../sql`, CLI, and embedded Web UI SQL Console).
    pub async fn execute_sql(
        &self,
        db: &DbName,
        branch: &BranchName,
        raw_sql: &str,
    ) -> Result<QueryResult, String> {
        let stmts = split_statements(raw_sql);
        if stmts.is_empty() {
            self.backend
                .ensure_awake(db, branch)
                .await
                .map_err(|e| format!("compute wake failed: {e}"))?;
            return Ok(QueryResult {
                columns: Vec::new(),
                col_oids: Vec::new(),
                rows: Vec::new(),
                command_tag: "EMPTY".into(),
                lsn: self.backend.committed_lsn(db, branch).await.unwrap_or(0),
            });
        }
        let mut session = NeonSession::new();
        let mut last = None;
        for stmt in stmts {
            let res = self
                .execute_sql_in_session(db, branch, &stmt, &mut session)
                .await
                .map_err(|e| e.message)?;
            last = Some(res);
        }
        Ok(last.unwrap())
    }

    /// Execute a single SQL statement inside a persistent `NeonSession` (used by `pgwire`
    /// connections to support real multi-statement `BEGIN`/`COMMIT`/`ROLLBACK`/`SAVEPOINT`).
    pub async fn execute_sql_in_session(
        &self,
        db: &DbName,
        branch: &BranchName,
        raw_sql: &str,
        session: &mut NeonSession,
    ) -> Result<QueryResult, SqlError> {
        self.backend
            .ensure_awake(db, branch)
            .await
            .map_err(|e| SqlError::new("08006", format!("compute wake failed: {e}")))?;

        let trimmed = raw_sql.trim().trim_end_matches(';').trim();
        if trimmed.is_empty() {
            let lsn = self.backend.committed_lsn(db, branch).await.unwrap_or(0);
            return Ok(QueryResult {
                columns: Vec::new(),
                col_oids: Vec::new(),
                rows: Vec::new(),
                command_tag: "EMPTY".into(),
                lsn,
            });
        }

        // Handle Mini-Neon `AT LSN <n>` time-travel clause before parsing with PostgreSqlDialect.
        let (clean_sql, explicit_lsn) = extract_at_lsn(trimmed)?;

        // Handle PostgreSQL `ABORT` (synonym for `ROLLBACK`) which sqlparser doesn't always parse.
        let upper_clean = clean_sql.trim().to_ascii_uppercase();
        if upper_clean == "ABORT"
            || upper_clean == "ABORT TRANSACTION"
            || upper_clean == "ABORT WORK"
        {
            return self.exec_rollback(db, branch, session, None).await;
        }
        if upper_clean == "CHECKPOINT" {
            if session.is_aborted() {
                return Err(SqlError::in_failed_tx());
            }
            let lsn = self.backend.committed_lsn(db, branch).await.unwrap_or(0);
            return Ok(ok_tag("CHECKPOINT", lsn));
        }
        if upper_clean.starts_with("RESET ") || upper_clean == "RESET ALL" {
            if session.is_aborted() {
                return Err(SqlError::in_failed_tx());
            }
            let lsn = self.backend.committed_lsn(db, branch).await.unwrap_or(0);
            return Ok(ok_tag("RESET", lsn));
        }

        let stmts = match parse_pg_sql(&clean_sql) {
            Ok(s) => s,
            Err(e) => {
                if let Some(tx) = session.tx.as_mut() {
                    tx.aborted = true;
                }
                return Err(e);
            }
        };
        if stmts.is_empty() {
            let lsn = self.backend.committed_lsn(db, branch).await.unwrap_or(0);
            return Ok(ok_tag("EMPTY", lsn));
        }

        let mut last = ok_tag("EMPTY", 0);
        for stmt in stmts {
            last = self
                .execute_statement(db, branch, stmt, explicit_lsn, session)
                .await?;
        }
        Ok(last)
    }

    async fn execute_statement(
        &self,
        db: &DbName,
        branch: &BranchName,
        stmt: Statement,
        explicit_lsn: Option<Lsn>,
        session: &mut NeonSession,
    ) -> Result<QueryResult, SqlError> {
        // 1. Transaction control statements are always handled first (even in aborted state!).
        match &stmt {
            Statement::StartTransaction { .. } => {
                if session.is_aborted() {
                    return Err(SqlError::in_failed_tx());
                }
                if let Some(tx) = &session.tx {
                    // Postgres issues a warning and keeps the existing transaction open.
                    return Ok(ok_tag("BEGIN", tx.snapshot_lsn));
                }
                let snapshot_lsn = self
                    .backend
                    .committed_lsn(db, branch)
                    .await
                    .map_err(|e| SqlError::new("XX000", e.to_string()))?;
                session.tx = Some(TxState {
                    snapshot_lsn,
                    dirty_pages: BTreeMap::new(),
                    aborted: false,
                    savepoints: Vec::new(),
                });
                return Ok(ok_tag("BEGIN", snapshot_lsn));
            }
            Statement::Commit { .. } => {
                return self.exec_commit(db, branch, session).await;
            }
            Statement::Rollback { savepoint, .. } => {
                let sp = savepoint.as_ref().map(ident_lower);
                return self.exec_rollback(db, branch, session, sp).await;
            }
            Statement::Savepoint { name } => {
                if session.is_aborted() {
                    return Err(SqlError::in_failed_tx());
                }
                let sp_name = ident_lower(name);
                let Some(tx) = session.tx.as_mut() else {
                    return Err(SqlError::new(
                        "25P01",
                        "SAVEPOINT can only be used in transaction blocks",
                    ));
                };
                tx.savepoints.push(SavepointState {
                    name: sp_name,
                    dirty_pages: tx.dirty_pages.clone(),
                    aborted: tx.aborted,
                });
                return Ok(ok_tag("SAVEPOINT", tx.snapshot_lsn));
            }
            Statement::ReleaseSavepoint { name } => {
                if session.is_aborted() {
                    return Err(SqlError::in_failed_tx());
                }
                let sp_name = ident_lower(name);
                let Some(tx) = session.tx.as_mut() else {
                    return Err(SqlError::new(
                        "25P01",
                        "RELEASE SAVEPOINT can only be used in transaction blocks",
                    ));
                };
                let Some(pos) = tx.savepoints.iter().rposition(|s| s.name == sp_name) else {
                    tx.aborted = true;
                    return Err(SqlError::new(
                        "3B001",
                        format!("savepoint \"{sp_name}\" does not exist"),
                    ));
                };
                tx.savepoints.truncate(pos);
                return Ok(ok_tag("RELEASE", tx.snapshot_lsn));
            }
            _ => {}
        }

        // 2. Reject any other command if the current transaction block is in aborted state (`25P02`).
        if session.is_aborted() {
            return Err(SqlError::in_failed_tx());
        }

        // 3. Read-only / session-config / query statements.
        let res = match stmt {
            Statement::Set(set_stmt) => {
                if let Some(sp) = extract_search_path_set(&set_stmt) {
                    session.search_path = sp;
                }
                let lsn = match &session.tx {
                    Some(tx) => tx.snapshot_lsn,
                    None => self.backend.committed_lsn(db, branch).await.unwrap_or(0),
                };
                Ok(ok_tag("SET", lsn))
            }
            Statement::Discard { .. } => {
                let lsn = match &session.tx {
                    Some(tx) => tx.snapshot_lsn,
                    None => self.backend.committed_lsn(db, branch).await.unwrap_or(0),
                };
                Ok(ok_tag("SET", lsn))
            }
            Statement::CreateSchema { .. } => {
                let lsn = match &session.tx {
                    Some(tx) => tx.snapshot_lsn,
                    None => self.backend.committed_lsn(db, branch).await.unwrap_or(0),
                };
                Ok(ok_tag("CREATE SCHEMA", lsn))
            }
            Statement::Lock(_) | Statement::LockTables { .. } => {
                let lsn = match &session.tx {
                    Some(tx) => tx.snapshot_lsn,
                    None => self.backend.committed_lsn(db, branch).await.unwrap_or(0),
                };
                Ok(ok_tag("LOCK TABLE", lsn))
            }
            Statement::ShowVariable { variable } => {
                let var = variable
                    .iter()
                    .map(ident_lower)
                    .collect::<Vec<_>>()
                    .join("_");
                let lsn = match &session.tx {
                    Some(tx) => tx.snapshot_lsn,
                    None => self.backend.committed_lsn(db, branch).await.unwrap_or(0),
                };
                let val = match var.as_str() {
                    "server_version" => "15.0 (Alakir Mini-Neon)",
                    "transaction_isolation" => "serializable",
                    "standard_conforming_strings" => "on",
                    "client_encoding" | "server_encoding" => "UTF8",
                    "datestyle" => "ISO, MDY",
                    "search_path" => "\"$user\", public",
                    _ => "",
                };
                Ok(QueryResult {
                    columns: vec![if var.is_empty() { "show".into() } else { var }],
                    col_oids: vec![25],
                    rows: vec![vec![Some(val.to_string())]],
                    command_tag: "SHOW".into(),
                    lsn,
                })
            }
            Statement::ShowTables { .. } => {
                let (lsn, overlay) = self
                    .read_snapshot(db, branch, explicit_lsn, session)
                    .await?;
                let raw_catalog = self.load_catalog_overlay(db, branch, lsn, overlay).await?;
                let catalog = scope_catalog_view(&raw_catalog, &session.search_path);
                let rows: Vec<Vec<Option<String>>> = catalog
                    .tables
                    .keys()
                    .map(|k| vec![Some(k.clone())])
                    .collect();
                let n = rows.len();
                Ok(QueryResult {
                    columns: vec!["table_name".into()],
                    col_oids: vec![25],
                    rows,
                    command_tag: format!("SELECT {n}"),
                    lsn,
                })
            }
            Statement::Explain { statement, .. } => {
                let (lsn, overlay) = self
                    .read_snapshot(db, branch, explicit_lsn, session)
                    .await?;
                let raw_catalog = self.load_catalog_overlay(db, branch, lsn, overlay).await?;
                let catalog = scope_catalog_view(&raw_catalog, &session.search_path);
                let plan_rows: Vec<Vec<Option<String>>> = explain_statement(&catalog, &statement)
                    .into_iter()
                    .map(|line| vec![Some(line)])
                    .collect();
                Ok(QueryResult {
                    columns: vec!["QUERY PLAN".into()],
                    col_oids: vec![25],
                    rows: plan_rows,
                    command_tag: "EXPLAIN".into(),
                    lsn,
                })
            }
            Statement::Query(query)
                if matches!(
                    query.body.as_ref(),
                    ast::SetExpr::Update(_) | ast::SetExpr::Insert(_) | ast::SetExpr::Delete(_)
                ) =>
            {
                self.exec_write_stmt(db, branch, Statement::Query(query), session)
                    .await
            }
            Statement::Query(query) => {
                self.exec_query_stmt(db, branch, &query, explicit_lsn, session)
                    .await
            }
            // Write / DDL statements.
            write_stmt => self.exec_write_stmt(db, branch, write_stmt, session).await,
        };

        if res.is_err()
            && let Some(tx) = session.tx.as_mut()
        {
            tx.aborted = true;
        }
        res
    }

    async fn read_snapshot<'s>(
        &self,
        db: &DbName,
        branch: &BranchName,
        explicit_lsn: Option<Lsn>,
        session: &'s NeonSession,
    ) -> Result<(Lsn, Option<&'s BTreeMap<PageId, Vec<u8>>>), SqlError> {
        if let Some(lsn) = explicit_lsn {
            return Ok((lsn, None));
        }
        if let Some(tx) = &session.tx {
            return Ok((tx.snapshot_lsn, Some(&tx.dirty_pages)));
        }
        let lsn = self
            .backend
            .committed_lsn(db, branch)
            .await
            .map_err(|e| SqlError::new("XX000", e.to_string()))?;
        Ok((lsn, None))
    }

    async fn exec_commit(
        &self,
        db: &DbName,
        branch: &BranchName,
        session: &mut NeonSession,
    ) -> Result<QueryResult, SqlError> {
        let Some(tx) = session.tx.take() else {
            let lsn = self.backend.committed_lsn(db, branch).await.unwrap_or(0);
            return Ok(ok_tag("COMMIT", lsn));
        };
        if tx.aborted {
            return Ok(ok_tag("ROLLBACK", tx.snapshot_lsn));
        }
        if tx.dirty_pages.is_empty() {
            return Ok(ok_tag("COMMIT", tx.snapshot_lsn));
        }
        let _guard = self.write_lock.lock().await;
        let records = staged_to_wal_records(tx.dirty_pages);
        match self
            .commit_records(db, branch, tx.snapshot_lsn, records)
            .await
        {
            Ok(committed) => Ok(ok_tag("COMMIT", committed.lsn)),
            Err(e) if e.contains("lsn_conflict:") => Err(SqlError::serialization_failure(
                "could not serialize access due to concurrent update",
            )),
            Err(e) => Err(SqlError::new("XX000", e)),
        }
    }

    async fn exec_rollback(
        &self,
        db: &DbName,
        branch: &BranchName,
        session: &mut NeonSession,
        savepoint: Option<String>,
    ) -> Result<QueryResult, SqlError> {
        if let Some(sp_name) = savepoint {
            let Some(tx) = session.tx.as_mut() else {
                return Err(SqlError::new(
                    "25P01",
                    "ROLLBACK TO SAVEPOINT can only be used in transaction blocks",
                ));
            };
            let Some(pos) = tx.savepoints.iter().rposition(|s| s.name == sp_name) else {
                tx.aborted = true;
                return Err(SqlError::new(
                    "3B001",
                    format!("savepoint \"{sp_name}\" does not exist"),
                ));
            };
            let snap = tx.savepoints[pos].clone();
            // PostgreSQL keeps the target savepoint active so subsequent ROLLBACK TO can reuse it,
            // while discarding any nested savepoints defined after it.
            tx.savepoints.truncate(pos + 1);
            tx.dirty_pages = snap.dirty_pages;
            tx.aborted = snap.aborted;
            return Ok(ok_tag("ROLLBACK", tx.snapshot_lsn));
        }
        let lsn = match session.tx.take() {
            Some(tx) => tx.snapshot_lsn,
            None => self.backend.committed_lsn(db, branch).await.unwrap_or(0),
        };
        Ok(ok_tag("ROLLBACK", lsn))
    }

    async fn exec_query_stmt(
        &self,
        db: &DbName,
        branch: &BranchName,
        query: &Query,
        explicit_lsn: Option<Lsn>,
        session: &NeonSession,
    ) -> Result<QueryResult, SqlError> {
        // If GC advances past an autocommit read's `committed_lsn` mid-query, retry cleanly on
        // the latest snapshot; explicit `AT LSN` and `BEGIN` snapshots fail closed (`40001`).
        let max_attempts = if explicit_lsn.is_none() && session.tx.is_none() {
            4
        } else {
            1
        };
        for attempt in 0..max_attempts {
            match self
                .exec_query_stmt_once(db, branch, query, explicit_lsn, session)
                .await
            {
                Ok(res) => return Ok(res),
                Err(e) if e.message.contains("lsn_gc:") && attempt + 1 < max_attempts => continue,
                Err(e) => return Err(e),
            }
        }
        unreachable!()
    }

    /// Pre-filter committed single-table `SELECT`s and multi-table `INNER JOIN`s using `CachedTable`
    /// PK/UNIQUE and secondary B-tree indexes. Seeds tables from constant `WHERE`/`ON` conjuncts and
    /// then iteratively propagates join equality keys through indexes into connected joined tables,
    /// storing narrow per-alias slices in `alias_rows` so `eval_query` never scans full tables.
    #[allow(clippy::too_many_arguments)]
    async fn plan_indexed_select_sources(
        &self,
        db: &DbName,
        branch: &BranchName,
        catalog: &Catalog,
        sel: &ast::Select,
        read_lsn: Lsn,
        overlay: Option<&BTreeMap<PageId, Vec<u8>>>,
        needed: &mut BTreeSet<String>,
        alias_rows: &mut BTreeMap<String, Arc<Vec<StoredRow>>>,
    ) -> Result<(), SqlError> {
        let twj = &sel.from[0];
        let mut tables: Vec<(String, String)> = Vec::with_capacity(1 + twj.joins.len());
        let extract_table = |tf: &TableFactor| -> Option<(String, String)> {
            let TableFactor::Table {
                name,
                alias,
                args: None,
                ..
            } = tf
            else {
                return None;
            };
            let tname = obj_name_last(name);
            catalog.tables.get(&tname)?;
            let qual = alias
                .as_ref()
                .map(|a| ident_lower(&a.name))
                .unwrap_or_else(|| tname.clone());
            Some((qual, tname))
        };

        let Some(first) = extract_table(&twj.relation) else {
            return Ok(());
        };
        tables.push(first);

        let mut on_exprs: Vec<&ast::Expr> = Vec::with_capacity(twj.joins.len());
        for join in &twj.joins {
            let on_e = match &join.join_operator {
                ast::JoinOperator::Inner(ast::JoinConstraint::On(e))
                | ast::JoinOperator::Join(ast::JoinConstraint::On(e)) => e,
                _ => return Ok(()),
            };
            let Some(pair) = extract_table(&join.relation) else {
                return Ok(());
            };
            tables.push(pair);
            on_exprs.push(on_e);
        }

        // Qualifiers in FROM/JOIN must be unique.
        let mut seen_quals = BTreeSet::new();
        for (q, _) in &tables {
            if !seen_quals.insert(q.clone()) {
                return Ok(());
            }
        }

        // Collect tables referenced inside subqueries so `alias_rows` never shadows a subquery scan.
        let mut subq_tables = BTreeSet::new();
        for item in &sel.projection {
            if let SelectItem::UnnamedExpr(e)
            | SelectItem::ExprWithAlias { expr: e, .. }
            | SelectItem::ExprWithAliases { expr: e, .. } = item
            {
                collect_expr_tables(catalog, e, &mut subq_tables);
            }
        }
        if let Some(where_e) = &sel.selection {
            collect_expr_tables(catalog, where_e, &mut subq_tables);
        }
        if let Some(having_e) = &sel.having {
            collect_expr_tables(catalog, having_e, &mut subq_tables);
        }
        for on_e in &on_exprs {
            collect_expr_tables(catalog, on_e, &mut subq_tables);
        }

        // Gather all top-level conjunctive predicates across WHERE and all INNER JOIN ON clauses.
        let mut all_conjuncts: Vec<&ast::Expr> = Vec::new();
        if let Some(where_e) = &sel.selection {
            split_and_conjuncts(where_e, &mut all_conjuncts);
        }
        for on_e in &on_exprs {
            split_and_conjuncts(on_e, &mut all_conjuncts);
        }
        if all_conjuncts.is_empty() {
            return Ok(());
        }

        let qual_to_tname: BTreeMap<&str, &str> = tables
            .iter()
            .map(|(q, t)| (q.as_str(), t.as_str()))
            .collect();

        let unique_owner_for_col = |col: &str| -> Option<&str> {
            let mut owner: Option<&str> = None;
            for (q, t) in &tables {
                if let Some(m) = catalog.tables.get(t)
                    && m.columns.iter().any(|c| c == col)
                {
                    if owner.is_some() {
                        return None;
                    }
                    owner = Some(q.as_str());
                }
            }
            owner
        };

        let resolve_col_expr = |expr: &ast::Expr| -> Option<(String, String)> {
            let mut cur = expr;
            while let ast::Expr::Nested(inner) = cur {
                cur = inner.as_ref();
            }
            match cur {
                ast::Expr::CompoundIdentifier(parts) if parts.len() >= 2 => {
                    let q = ident_lower(&parts[parts.len() - 2]);
                    let c = ident_lower(&parts[parts.len() - 1]);
                    let tname = qual_to_tname.get(q.as_str())?;
                    let meta = catalog.tables.get(*tname)?;
                    meta.columns.contains(&c).then_some((q, c))
                }
                ast::Expr::Identifier(id) => {
                    let c = ident_lower(id);
                    let q = unique_owner_for_col(&c)?;
                    Some((q.to_string(), c))
                }
                _ => None,
            }
        };

        let mut resolved: BTreeMap<String, Vec<StoredRow>> = BTreeMap::new();

        // 1. Seed step: plan single-table index scans from constant WHERE/ON conjuncts per alias.
        for (qual, tname) in &tables {
            if subq_tables.contains(qual) {
                continue;
            }
            let Some(meta) = catalog.tables.get(tname) else {
                continue;
            };
            let mut local_conjs: Vec<ast::Expr> = Vec::new();
            for conj in &all_conjuncts {
                let mut conj_subq = BTreeSet::new();
                collect_expr_tables(catalog, conj, &mut conj_subq);
                if !conj_subq.is_empty() {
                    continue;
                }
                let mut refs = Vec::new();
                collect_col_refs(conj, &mut refs);
                if refs.is_empty() {
                    continue;
                }
                let belongs_strictly_to_qual = refs.iter().all(|(q_opt, col)| match q_opt {
                    Some(q) => q == qual,
                    None => unique_owner_for_col(col) == Some(qual.as_str()),
                });
                if belongs_strictly_to_qual {
                    local_conjs.push((*conj).clone());
                }
            }
            let Some(combined) = local_conjs.into_iter().reduce(|a, b| ast::Expr::BinaryOp {
                left: Box::new(a),
                op: ast::BinaryOperator::And,
                right: Box::new(b),
            }) else {
                continue;
            };
            if let Some(plan) = plan_index_scan(meta, qual, &combined) {
                let rows = self
                    .exec_index_plan_fast(db, branch, meta, plan, read_lsn, overlay)
                    .await?;
                resolved.insert(qual.clone(), rows);
            }
        }

        // 2. Fixed-point join-key propagation across equi-join edges (`q1.c1 = q2.c2`).
        if tables.len() > 1 && !resolved.is_empty() {
            let mut edges: Vec<(String, String, String, String)> = Vec::new();
            for conj in &all_conjuncts {
                let mut cur = *conj;
                while let ast::Expr::Nested(inner) = cur {
                    cur = inner.as_ref();
                }
                if let ast::Expr::BinaryOp {
                    left,
                    op: ast::BinaryOperator::Eq,
                    right,
                } = cur
                    && let Some((q1, c1)) = resolve_col_expr(left)
                    && let Some((q2, c2)) = resolve_col_expr(right)
                    && q1 != q2
                {
                    edges.push((q1, c1, q2, c2));
                }
            }

            const MAX_DRIVING_ROWS: usize = 512;
            loop {
                let mut progress = false;
                for (q1, c1, q2, c2) in &edges {
                    for (src_q, src_c, dst_q, dst_c) in [(q1, c1, q2, c2), (q2, c2, q1, c1)] {
                        if resolved.contains_key(dst_q) || subq_tables.contains(dst_q) {
                            continue;
                        }
                        let Some(src_rows) = resolved.get(src_q) else {
                            continue;
                        };
                        if src_rows.len() > MAX_DRIVING_ROWS {
                            continue;
                        }
                        let (Some(&src_tname), Some(&dst_tname)) = (
                            qual_to_tname.get(src_q.as_str()),
                            qual_to_tname.get(dst_q.as_str()),
                        ) else {
                            continue;
                        };
                        let (Some(src_meta), Some(dst_meta)) =
                            (catalog.tables.get(src_tname), catalog.tables.get(dst_tname))
                        else {
                            continue;
                        };

                        let src_ty = src_meta.col_type(src_c);
                        let dst_ty = dst_meta.col_type(dst_c);
                        let mut vals: BTreeSet<SqlVal> = BTreeSet::new();
                        let mut had_coercion_err = false;
                        for row in src_rows {
                            let raw = SqlVal::from_stored(
                                row.get(src_c).and_then(|v| v.as_deref()),
                                src_ty,
                            );
                            if raw.is_null() {
                                continue;
                            }
                            match raw.coerce(dst_ty) {
                                Ok(coerced) if !coerced.is_null() => {
                                    vals.insert(coerced);
                                }
                                Ok(_) => {}
                                Err(_) => {
                                    had_coercion_err = true;
                                    break;
                                }
                            }
                        }
                        if had_coercion_err {
                            continue;
                        }
                        if vals.is_empty() {
                            resolved.insert(dst_q.clone(), Vec::new());
                            progress = true;
                            continue;
                        }
                        let dst_has_overlay =
                            overlay.is_some_and(|o| o.keys().any(|pid| pid.rel == dst_meta.rel_id));
                        if dst_has_overlay {
                            continue;
                        }
                        let cached_dst = self
                            .load_cached_table(db, branch, dst_meta, read_lsn)
                            .await?;
                        if let Some(matched) = cached_dst.lookup_eq_column(dst_c, &vals) {
                            resolved.insert(dst_q.clone(), matched);
                            progress = true;
                        }
                    }
                }
                if !progress {
                    break;
                }
            }
        }

        if resolved.is_empty() {
            return Ok(());
        }

        // Only remove a base table from `needed` when EVERY FROM/JOIN occurrence of that table
        // is covered by `alias_rows` and no subquery also references it.
        let mut unique_tnames: BTreeSet<&str> = BTreeSet::new();
        for (_, t) in &tables {
            unique_tnames.insert(t.as_str());
        }
        for tname in unique_tnames {
            let all_covered = tables
                .iter()
                .filter(|(_, t)| t == tname)
                .all(|(q, _)| resolved.contains_key(q));
            if all_covered && !subq_tables.contains(tname) {
                needed.remove(tname);
            }
        }

        for (qual, rows) in resolved {
            alias_rows.insert(qual, Arc::new(rows));
        }
        Ok(())
    }

    async fn exec_query_stmt_once(
        &self,
        db: &DbName,
        branch: &BranchName,
        query: &Query,
        explicit_lsn: Option<Lsn>,
        session: &NeonSession,
    ) -> Result<QueryResult, SqlError> {
        let (read_lsn, overlay) = self
            .read_snapshot(db, branch, explicit_lsn, session)
            .await?;
        let raw_catalog = self
            .load_catalog_overlay(db, branch, read_lsn, overlay)
            .await?;
        let catalog = scope_catalog_view(&raw_catalog, &session.search_path);
        let mut needed = collect_query_tables(&catalog, query);
        // O(log N) PK/UNIQUE/Secondary IndexScan fast path for single-table reads AND multi-table
        // INNER JOINs (seed tables via WHERE/ON constant predicates, then propagate join keys
        // through PK/UNIQUE/leading-column indexes into joined tables!).
        let mut alias_rows: BTreeMap<String, Arc<Vec<StoredRow>>> = BTreeMap::new();
        if query.with.is_none()
            && let ast::SetExpr::Select(sel) = query.body.as_ref()
            && sel.from.len() == 1
        {
            self.plan_indexed_select_sources(
                db,
                branch,
                &catalog,
                sel,
                read_lsn,
                overlay,
                &mut needed,
                &mut alias_rows,
            )
            .await?;
        }
        let table_rows = self
            .load_tables_rows(db, branch, &catalog, &needed, read_lsn, overlay)
            .await?;
        let ctx = QueryContext {
            db_name: &db.0,
            branch_name: &branch.0,
            lsn: read_lsn,
            catalog: &catalog,
            table_rows,
            alias_rows,
            ctes: BTreeMap::new(),
        };
        let rel = eval_query(&ctx, query)?;
        let cols = rel.column_names();
        let analyzed = crate::neon_types::analyze_query(&catalog, query);
        let runtime_oids = rel.infer_pg_oids(&catalog);
        let col_oids = if analyzed.len() == cols.len() {
            analyzed
                .iter()
                .enumerate()
                .map(|(i, (_, t))| {
                    if t.is_known() {
                        t.pg_oid()
                    } else {
                        runtime_oids.get(i).copied().unwrap_or(25)
                    }
                })
                .collect()
        } else {
            runtime_oids
        };
        let rows = rel.to_pg_rows();
        let n = rows.len();
        Ok(QueryResult {
            columns: cols,
            col_oids,
            rows,
            command_tag: format!("SELECT {n}"),
            lsn: read_lsn,
        })
    }

    async fn exec_write_stmt(
        &self,
        db: &DbName,
        branch: &BranchName,
        stmt: Statement,
        session: &mut NeonSession,
    ) -> Result<QueryResult, SqlError> {
        let search_path = session.search_path.clone();
        // Inside an explicit transaction: stage changes into `tx.dirty_pages` without committing.
        if let Some(tx) = session.tx.as_mut() {
            let mut staged = tx.dirty_pages.clone();
            let res = self
                .apply_write_scoped(
                    db,
                    branch,
                    &stmt,
                    &search_path,
                    tx.snapshot_lsn,
                    &mut staged,
                )
                .await?;
            // Statement succeeded -> publish staged pages into transaction buffer.
            tx.dirty_pages = staged;
            return Ok(res);
        }

        // Autocommit single-statement write: retry up to 16 times on `lsn_conflict:`.
        for attempt in 0..16 {
            let commit_outcome = {
                let _guard = self.write_lock.lock().await;
                let base_lsn = self
                    .backend
                    .committed_lsn(db, branch)
                    .await
                    .map_err(|e| SqlError::new("XX000", e.to_string()))?;
                let mut staged: BTreeMap<PageId, Vec<u8>> = BTreeMap::new();
                let mut res = match self
                    .apply_write_scoped(db, branch, &stmt, &search_path, base_lsn, &mut staged)
                    .await
                {
                    Ok(r) => r,
                    Err(e) if e.message.contains("lsn_gc:") && attempt < 15 => {
                        drop(_guard);
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                        continue;
                    }
                    Err(e) => return Err(e),
                };
                if staged.is_empty() {
                    res.lsn = base_lsn;
                    return Ok(res);
                }
                let records = staged_to_wal_records(staged);
                match self.commit_records(db, branch, base_lsn, records).await {
                    Ok(committed) => {
                        res.lsn = committed.lsn;
                        Ok(res)
                    }
                    Err(e) => Err(e),
                }
            };

            match commit_outcome {
                Ok(res) => return Ok(res),
                Err(e) if e.contains("lsn_conflict:") && attempt < 15 => {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    continue;
                }
                Err(e) if e.contains("lsn_conflict:") => {
                    return Err(SqlError::serialization_failure(
                        "could not serialize access due to concurrent update",
                    ));
                }
                Err(e) => return Err(SqlError::new("XX000", e)),
            }
        }
        Err(SqlError::serialization_failure(
            "could not serialize access due to concurrent update",
        ))
    }

    async fn apply_write_scoped(
        &self,
        db: &DbName,
        branch: &BranchName,
        stmt: &Statement,
        search_path: &str,
        base_lsn: Lsn,
        staged: &mut BTreeMap<PageId, Vec<u8>>,
    ) -> Result<QueryResult, SqlError> {
        if let Statement::Drop {
            object_type: ObjectType::Schema,
            names,
            ..
        } = stmt
        {
            let mut raw = self
                .load_catalog_overlay(db, branch, base_lsn, Some(staged))
                .await?;
            let mut changed = false;
            for n in names {
                let s = obj_name_last(n);
                let prefix = format!("{s}.");
                let dropped_metas: Vec<TableMeta> = raw
                    .tables
                    .iter()
                    .filter(|(k, _)| k.starts_with(&prefix))
                    .map(|(_, m)| m.clone())
                    .collect();
                for meta in &dropped_metas {
                    self.zero_table_and_index_pages(db, branch, meta, base_lsn, staged)
                        .await;
                }
                let before_t = raw.tables.len();
                let before_v = raw.views.len();
                raw.tables.retain(|k, _| !k.starts_with(&prefix));
                raw.views.retain(|k, _| !k.starts_with(&prefix));
                if raw.tables.len() != before_t || raw.views.len() != before_v {
                    changed = true;
                }
            }
            if changed {
                stage_catalog(staged, &raw)?;
            }
            return Ok(ok_tag("DROP SCHEMA", base_lsn));
        }

        let eff_schema = if search_path.is_empty() {
            "public"
        } else {
            search_path
        };
        let mut raw = self
            .load_catalog_overlay(db, branch, base_lsn, Some(staged))
            .await?;
        if eff_schema == "public"
            && raw.tables.keys().all(|k| !k.contains('.'))
            && raw.views.keys().all(|k| !k.contains('.'))
        {
            return self
                .apply_write_to_overlay(db, branch, stmt, base_lsn, staged)
                .await;
        }
        let scoped = scope_catalog_view(&raw, eff_schema);
        let mut inner = staged.clone();
        inner.retain(|pid, _| pid.rel != 0);
        stage_catalog(&mut inner, &scoped)?;
        let before_cat: BTreeMap<PageId, Vec<u8>> = inner
            .iter()
            .filter(|(pid, _)| pid.rel == 0)
            .map(|(k, v)| (*k, v.clone()))
            .collect();
        let res = self
            .apply_write_to_overlay(db, branch, stmt, base_lsn, &mut inner)
            .await?;
        let cat_changed = inner
            .iter()
            .filter(|(pid, _)| pid.rel == 0)
            .any(|(k, v)| before_cat.get(k) != Some(v));
        for (pid, data) in &inner {
            if pid.rel != 0 {
                staged.insert(*pid, data.clone());
            }
        }
        if cat_changed {
            let new_scoped = self
                .load_catalog_overlay(db, branch, base_lsn, Some(&inner))
                .await?;
            merge_catalog_back(&mut raw, &new_scoped, eff_schema);
            stage_catalog(staged, &raw)?;
        }
        Ok(res)
    }

    async fn apply_write_to_overlay(
        &self,
        db: &DbName,
        branch: &BranchName,
        stmt: &Statement,
        base_lsn: Lsn,
        staged: &mut BTreeMap<PageId, Vec<u8>>,
    ) -> Result<QueryResult, SqlError> {
        match stmt {
            Statement::CreateTable(ct) => {
                self.apply_create_table(db, branch, ct, base_lsn, staged)
                    .await
            }
            Statement::Drop {
                object_type,
                if_exists,
                names,
                ..
            } => {
                self.apply_drop(
                    db,
                    branch,
                    *object_type,
                    *if_exists,
                    names,
                    base_lsn,
                    staged,
                )
                .await
            }
            Statement::Truncate(tr) => self.apply_truncate(db, branch, tr, base_lsn, staged).await,
            Statement::AlterTable(at) => {
                self.apply_alter_table(db, branch, at, base_lsn, staged)
                    .await
            }
            Statement::CreateView(cv) => {
                let mut catalog = self
                    .load_catalog_overlay(db, branch, base_lsn, Some(staged))
                    .await?;
                let vname = obj_name_last(&cv.name);
                if (catalog.views.contains_key(&vname) || catalog.tables.contains_key(&vname))
                    && !cv.or_replace
                {
                    if cv.if_not_exists {
                        return Ok(ok_tag("CREATE VIEW", base_lsn));
                    }
                    return Err(SqlError::duplicate_table(&vname));
                }
                catalog.views.insert(vname, cv.query.to_string());
                stage_catalog(staged, &catalog)?;
                Ok(ok_tag("CREATE VIEW", base_lsn))
            }
            Statement::CreateIndex(ci) => {
                let mut catalog = self
                    .load_catalog_overlay(db, branch, base_lsn, Some(staged))
                    .await?;
                let tbl = obj_name_last(&ci.table_name);
                let Some(meta_snapshot) = catalog.tables.get(&tbl).cloned() else {
                    return Err(SqlError::undefined_table(&tbl));
                };
                let cols: Vec<String> = ci
                    .columns
                    .iter()
                    .filter_map(|ic| match &ic.column.expr {
                        ast::Expr::Identifier(id) => Some(ident_lower(id)),
                        _ => None,
                    })
                    .collect();
                if cols.is_empty() || cols.len() != ci.columns.len() {
                    return Err(SqlError::feature_not_supported(
                        "CREATE INDEX currently requires column identifiers",
                    ));
                }
                for c in &cols {
                    if !meta_snapshot.columns.contains(c) {
                        return Err(SqlError::undefined_column(c));
                    }
                }
                let idx_name = ci
                    .name
                    .as_ref()
                    .map(obj_name_last)
                    .unwrap_or_else(|| format!("{tbl}_{}_idx", cols.join("_")));
                let exists = catalog
                    .tables
                    .values()
                    .any(|t| t.indexes.iter().any(|i| i.name == idx_name));
                if exists {
                    if ci.if_not_exists {
                        return Ok(ok_tag("CREATE INDEX", base_lsn));
                    }
                    return Err(SqlError::new(
                        "42P07",
                        format!("relation \"{idx_name}\" already exists"),
                    ));
                }
                let pred_sql = ci.predicate.as_ref().map(|p| p.to_string());
                let pred_expr = if let Some(ps) = &pred_sql {
                    Some(parse_sql_expr(ps)?)
                } else {
                    None
                };

                // Load existing heap blocks once to verify UNIQUE constraints AND bulk-build the
                // persisted 4 KiB paged B+Tree (`PageId(index_rel_id, blkno)`).
                let mut existing_blocks: Vec<HeapPage> =
                    Vec::with_capacity(meta_snapshot.nblocks as usize);
                for blkno in 0..meta_snapshot.nblocks {
                    let mut hp = self
                        .load_heap_page_overlay(
                            db,
                            branch,
                            meta_snapshot.rel_id,
                            blkno,
                            base_lsn,
                            Some(staged),
                        )
                        .await?;
                    if blkno + 1 == meta_snapshot.nblocks && !hp.btree_synced {
                        hp.btree_synced = true;
                        stage_page(staged, PageId::new(meta_snapshot.rel_id, blkno), &hp)?;
                    }
                    existing_blocks.push(hp);
                }

                // For UNIQUE indexes (full or partial), verify existing rows satisfy uniqueness!
                if ci.unique {
                    let mut seen: BTreeSet<Vec<SqlVal>> = BTreeSet::new();
                    for hp in &existing_blocks {
                        for row in &hp.rows {
                            if let Some(pe) = &pred_expr
                                && !eval_row_predicate(&meta_snapshot, row, pe)
                            {
                                continue;
                            }
                            if let Some(kt) = row_key_tuple(&meta_snapshot, row, &cols)
                                && !seen.insert(kt)
                            {
                                return Err(SqlError::unique_violation(&idx_name));
                            }
                        }
                    }
                }

                let index_rel_id = catalog.next_rel_id;
                catalog.next_rel_id += 1;
                let meta = catalog.tables.get_mut(&tbl).unwrap();
                meta.indexes.push(IndexMeta {
                    name: idx_name,
                    columns: cols.clone(),
                    unique: ci.unique,
                    predicate: pred_sql,
                    index_rel_id: Some(index_rel_id),
                });
                if ci.unique && ci.predicate.is_none() && !meta.unique_constraints.contains(&cols) {
                    meta.unique_constraints.push(cols);
                }
                let updated_meta = meta.clone();
                // Bulk-build the new 4 KiB paged B+Tree (and resync any legacy indexes if table came from N-1).
                rebuild_all_table_btrees(&updated_meta, &existing_blocks, staged)?;
                stage_catalog(staged, &catalog)?;
                Ok(ok_tag("CREATE INDEX", base_lsn))
            }
            Statement::Insert(ins) => self.apply_insert(db, branch, ins, base_lsn, staged).await,
            Statement::Update(upd) => {
                self.apply_update(db, branch, upd, None, base_lsn, staged)
                    .await
            }
            Statement::Query(q) => match q.body.as_ref() {
                ast::SetExpr::Update(Statement::Update(upd)) => {
                    self.apply_update(db, branch, upd, q.with.as_ref(), base_lsn, staged)
                        .await
                }
                ast::SetExpr::Insert(Statement::Insert(ins)) => {
                    self.apply_insert(db, branch, ins, base_lsn, staged).await
                }
                ast::SetExpr::Delete(Statement::Delete(del)) => {
                    self.apply_delete(db, branch, del, base_lsn, staged).await
                }
                other => Err(SqlError::feature_not_supported(format!(
                    "unsupported CTE write statement: {other}"
                ))),
            },
            Statement::Delete(del) => self.apply_delete(db, branch, del, base_lsn, staged).await,
            other => Err(SqlError::feature_not_supported(format!(
                "unsupported SQL statement: {other}"
            ))),
        }
    }

    async fn apply_create_table(
        &self,
        db: &DbName,
        branch: &BranchName,
        ct: &CreateTable,
        base_lsn: Lsn,
        staged: &mut BTreeMap<PageId, Vec<u8>>,
    ) -> Result<QueryResult, SqlError> {
        let mut catalog = self
            .load_catalog_overlay(db, branch, base_lsn, Some(staged))
            .await?;
        let tbl_name = obj_name_last(&ct.name);
        if catalog.tables.contains_key(&tbl_name) {
            if ct.if_not_exists {
                return Ok(ok_tag("CREATE TABLE", base_lsn));
            }
            if !ct.or_replace {
                return Err(SqlError::duplicate_table(&tbl_name));
            }
        }

        // `CREATE TABLE name AS SELECT ...`
        if let Some(as_query) = &ct.query {
            let needed = collect_query_tables(&catalog, as_query);
            let table_rows = self
                .load_tables_rows(db, branch, &catalog, &needed, base_lsn, Some(staged))
                .await?;
            let ctx = QueryContext {
                db_name: &db.0,
                branch_name: &branch.0,
                lsn: base_lsn,
                catalog: &catalog,
                table_rows,
                alias_rows: BTreeMap::new(),
                ctes: BTreeMap::new(),
            };
            let rel = eval_query(&ctx, as_query)?;
            let columns: Vec<String> = if !ct.columns.is_empty() {
                ct.columns.iter().map(|c| ident_lower(&c.name)).collect()
            } else {
                rel.column_names()
            };
            let col_types: Vec<SqlType> = columns
                .iter()
                .enumerate()
                .map(|(i, _)| {
                    if let Some(cdef) = ct.columns.get(i) {
                        SqlType::from_ast(&cdef.data_type)
                    } else {
                        infer_col_type(&rel.rows, i)
                    }
                })
                .collect();
            let rel_id = catalog.next_rel_id;
            catalog.next_rel_id += 1;
            let mut meta = TableMeta {
                rel_id,
                columns: columns.clone(),
                col_types,
                col_defaults: BTreeMap::new(),
                col_generated: BTreeMap::new(),
                not_null_cols: BTreeSet::new(),
                serial_col: None,
                primary_key: None,
                primary_key_cols: Vec::new(),
                pk_index_rel_id: None,
                unique_constraints: Vec::new(),
                indexes: Vec::new(),
                check_constraints: Vec::new(),
                foreign_keys: Vec::new(),
                next_rowid: 1,
                nblocks: 1,
            };
            let mut stored_rows = Vec::with_capacity(rel.rows.len());
            for vals in &rel.rows {
                let mut m = BTreeMap::new();
                for (i, c) in columns.iter().enumerate() {
                    let v = vals.get(i).cloned().unwrap_or(SqlVal::Null);
                    m.insert(c.clone(), v.to_stored());
                }
                stored_rows.push(m);
            }
            let n_inserted = stored_rows.len();
            write_table_rows_to_staged(&mut meta, &stored_rows, staged)?;
            catalog.tables.insert(tbl_name, meta);
            stage_catalog(staged, &catalog)?;
            return Ok(ok_tag(&format!("SELECT {n_inserted}"), base_lsn));
        }

        let mut columns = Vec::new();
        let mut col_types = Vec::new();
        let mut col_defaults = BTreeMap::new();
        let mut col_generated = BTreeMap::new();
        let mut not_null_cols = BTreeSet::new();
        let mut serial_col = None;
        let mut primary_key_cols = Vec::new();
        let mut unique_constraints = Vec::new();
        let mut check_constraints = Vec::new();
        let mut foreign_keys = Vec::new();

        for cdef in &ct.columns {
            let (cname, ctype, is_serial) = parse_column_def(
                cdef,
                &mut col_defaults,
                &mut col_generated,
                &mut not_null_cols,
                &mut primary_key_cols,
                &mut unique_constraints,
                &mut check_constraints,
                &mut foreign_keys,
            );
            if is_serial {
                serial_col = Some(cname.clone());
                not_null_cols.insert(cname.clone());
            }
            columns.push(cname);
            col_types.push(ctype);
        }

        for tc in &ct.constraints {
            apply_table_constraint(
                tc,
                &mut not_null_cols,
                &mut primary_key_cols,
                &mut unique_constraints,
                &mut check_constraints,
                &mut foreign_keys,
            );
        }

        let primary_key = if primary_key_cols.len() == 1 {
            Some(primary_key_cols[0].clone())
        } else {
            None
        };

        let rel_id = catalog.next_rel_id;
        catalog.next_rel_id += 1;
        let pk_index_rel_id = if !primary_key_cols.is_empty() {
            let id = catalog.next_rel_id;
            catalog.next_rel_id += 1;
            Some(id)
        } else {
            None
        };
        let new_meta = TableMeta {
            rel_id,
            columns,
            col_types,
            col_defaults,
            col_generated,
            not_null_cols,
            serial_col,
            primary_key,
            primary_key_cols,
            pk_index_rel_id,
            unique_constraints,
            indexes: Vec::new(),
            check_constraints,
            foreign_keys,
            next_rowid: 1,
            nblocks: 1,
        };
        reset_all_table_btrees_empty(&new_meta, staged)?;
        catalog.tables.insert(tbl_name, new_meta);
        stage_catalog(staged, &catalog)?;
        stage_page(
            staged,
            PageId::new(rel_id, 0),
            &HeapPage {
                rows: Vec::new(),
                btree_synced: true,
            },
        )?;
        Ok(ok_tag("CREATE TABLE", base_lsn))
    }

    #[allow(clippy::too_many_arguments)]
    async fn apply_drop(
        &self,
        db: &DbName,
        branch: &BranchName,
        object_type: ObjectType,
        if_exists: bool,
        names: &[ObjectName],
        base_lsn: Lsn,
        staged: &mut BTreeMap<PageId, Vec<u8>>,
    ) -> Result<QueryResult, SqlError> {
        let mut catalog = self
            .load_catalog_overlay(db, branch, base_lsn, Some(staged))
            .await?;
        let mut changed = false;
        let tag = match object_type {
            ObjectType::Table => {
                for n in names {
                    let tname = obj_name_last(n);
                    if let Some(meta) = catalog.tables.remove(&tname) {
                        self.zero_table_and_index_pages(db, branch, &meta, base_lsn, staged)
                            .await;
                        changed = true;
                    } else if !if_exists {
                        return Err(SqlError::undefined_table(&tname));
                    }
                }
                "DROP TABLE"
            }
            ObjectType::View => {
                for n in names {
                    let vname = obj_name_last(n);
                    if catalog.views.remove(&vname).is_some() {
                        changed = true;
                    } else if !if_exists {
                        return Err(SqlError::new(
                            "42P01",
                            format!("view \"{vname}\" does not exist"),
                        ));
                    }
                }
                "DROP VIEW"
            }
            ObjectType::Index => {
                for n in names {
                    let iname = obj_name_last(n);
                    let mut found = false;
                    for meta in catalog.tables.values_mut() {
                        if let Some(pos) = meta.indexes.iter().position(|i| i.name == iname) {
                            let removed = meta.indexes.remove(pos);
                            if let Some(idx_rel_id) = removed.index_rel_id {
                                self.zero_btree_rel_pages(db, branch, idx_rel_id, base_lsn, staged)
                                    .await;
                            }
                            if removed.unique
                                && removed.predicate.is_none()
                                && !meta.indexes.iter().any(|i| {
                                    i.unique
                                        && i.predicate.is_none()
                                        && i.columns == removed.columns
                                })
                            {
                                meta.unique_constraints.retain(|c| c != &removed.columns);
                            }
                            found = true;
                            changed = true;
                            break;
                        }
                    }
                    if !found && !if_exists {
                        return Err(SqlError::new(
                            "42704",
                            format!("index \"{iname}\" does not exist"),
                        ));
                    }
                }
                "DROP INDEX"
            }
            other => {
                return Err(SqlError::feature_not_supported(format!(
                    "DROP {other} not supported"
                )));
            }
        };
        if changed {
            stage_catalog(staged, &catalog)?;
        }
        Ok(ok_tag(tag, base_lsn))
    }

    async fn apply_truncate(
        &self,
        db: &DbName,
        branch: &BranchName,
        tr: &ast::Truncate,
        base_lsn: Lsn,
        staged: &mut BTreeMap<PageId, Vec<u8>>,
    ) -> Result<QueryResult, SqlError> {
        let mut catalog = self
            .load_catalog_overlay(db, branch, base_lsn, Some(staged))
            .await?;
        for target in &tr.table_names {
            let tname = obj_name_last(&target.name);
            let Some(meta) = catalog.tables.get_mut(&tname) else {
                if tr.if_exists {
                    continue;
                }
                return Err(SqlError::undefined_table(&tname));
            };
            let old_nblocks = meta.nblocks;
            meta.nblocks = 1;
            if matches!(tr.identity, Some(ast::TruncateIdentityOption::Restart)) {
                meta.next_rowid = 1;
            }
            for b in 0..old_nblocks.max(1) {
                stage_page(
                    staged,
                    PageId::new(meta.rel_id, b),
                    &HeapPage {
                        rows: Vec::new(),
                        btree_synced: b == 0,
                    },
                )?;
            }
            let old_btree_rels: Vec<u32> = table_persisted_btrees(meta)
                .into_iter()
                .map(|d| d.index_rel_id)
                .collect();
            for idx_rel_id in old_btree_rels {
                self.zero_btree_rel_pages(db, branch, idx_rel_id, base_lsn, staged)
                    .await;
            }
            reset_all_table_btrees_empty(meta, staged)?;
        }
        stage_catalog(staged, &catalog)?;
        Ok(ok_tag("TRUNCATE TABLE", base_lsn))
    }

    async fn apply_alter_table(
        &self,
        db: &DbName,
        branch: &BranchName,
        at: &ast::AlterTable,
        base_lsn: Lsn,
        staged: &mut BTreeMap<PageId, Vec<u8>>,
    ) -> Result<QueryResult, SqlError> {
        let mut catalog = self
            .load_catalog_overlay(db, branch, base_lsn, Some(staged))
            .await?;
        let mut tname = obj_name_last(&at.name);
        if !catalog.tables.contains_key(&tname) {
            if at.if_exists {
                return Ok(ok_tag("ALTER TABLE", base_lsn));
            }
            return Err(SqlError::undefined_table(&tname));
        }

        for op in &at.operations {
            match op {
                AlterTableOperation::AddColumn {
                    if_not_exists,
                    column_def,
                    ..
                } => {
                    let meta = catalog.tables.get_mut(&tname).unwrap();
                    let cname = ident_lower(&column_def.name);
                    if meta.columns.contains(&cname) {
                        if *if_not_exists {
                            continue;
                        }
                        return Err(SqlError::new(
                            "42701",
                            format!("column \"{cname}\" of relation \"{tname}\" already exists"),
                        ));
                    }
                    let mut pks = Vec::new();
                    let (_, ctype, is_serial) = parse_column_def(
                        column_def,
                        &mut meta.col_defaults,
                        &mut meta.col_generated,
                        &mut meta.not_null_cols,
                        &mut pks,
                        &mut meta.unique_constraints,
                        &mut meta.check_constraints,
                        &mut meta.foreign_keys,
                    );
                    if is_serial {
                        meta.serial_col = Some(cname.clone());
                        meta.not_null_cols.insert(cname.clone());
                    }
                    if !pks.is_empty() {
                        meta.primary_key_cols.extend(pks);
                    }
                    meta.columns.push(cname.clone());
                    meta.col_types.push(ctype);

                    // Backfill default or GENERATED ALWAYS AS (...) STORED value on existing rows.
                    let empty_ctx = QueryContext {
                        db_name: &db.0,
                        branch_name: &branch.0,
                        lsn: base_lsn,
                        catalog: &catalog,
                        table_rows: BTreeMap::new(),
                        alias_rows: BTreeMap::new(),
                        ctes: BTreeMap::new(),
                    };
                    let default_val = if let Some(def_sql) = catalog
                        .tables
                        .get(&tname)
                        .and_then(|m| m.col_defaults.get(&cname))
                        .cloned()
                    {
                        let v = eval_default_expr(&empty_ctx, &def_sql)?.coerce(ctype)?;
                        v.to_stored()
                    } else {
                        None
                    };
                    if let Some(meta_ref) = catalog.tables.get(&tname).cloned() {
                        let mut rows = self
                            .load_table_rows_flat(db, branch, &meta_ref, base_lsn, Some(staged))
                            .await?;
                        let is_generated = meta_ref.col_generated.contains_key(&cname);
                        for r in &mut rows {
                            r.insert(cname.clone(), default_val.clone());
                            if is_generated {
                                materialize_generated_cols(&empty_ctx, &tname, &meta_ref, r)?;
                            }
                        }
                        let meta_mut = catalog.tables.get_mut(&tname).unwrap();
                        write_table_rows_to_staged(meta_mut, &rows, staged)?;
                    }
                }
                AlterTableOperation::DropColumn {
                    column_names,
                    if_exists,
                    ..
                } => {
                    for col_ident in column_names {
                        let cname = ident_lower(col_ident);
                        let meta = catalog.tables.get_mut(&tname).unwrap();
                        let Some(idx) = meta.columns.iter().position(|c| c == &cname) else {
                            if *if_exists {
                                continue;
                            }
                            return Err(SqlError::undefined_column(&cname));
                        };
                        meta.columns.remove(idx);
                        if idx < meta.col_types.len() {
                            meta.col_types.remove(idx);
                        }
                        meta.col_defaults.remove(&cname);
                        meta.not_null_cols.remove(&cname);
                        let mut dropped_btree_rels = Vec::new();
                        if meta.primary_key.as_deref() == Some(cname.as_str()) {
                            meta.primary_key = None;
                        }
                        meta.primary_key_cols.retain(|c| c != &cname);
                        if meta.primary_key_cols.is_empty()
                            && let Some(pk_rel) = meta.pk_index_rel_id.take()
                        {
                            dropped_btree_rels.push(pk_rel);
                        }
                        meta.unique_constraints
                            .retain(|cols| !cols.contains(&cname));
                        meta.indexes.retain(|idx_meta| {
                            let drop_idx = idx_meta.columns.contains(&cname)
                                || idx_meta.predicate.as_ref().is_some_and(|pred| {
                                    parse_sql_expr(pred).ok().is_some_and(|expr| {
                                        let mut refs = Vec::new();
                                        crate::neon_sql::collect_col_refs(&expr, &mut refs);
                                        refs.iter().any(|(_, c)| c == &cname)
                                    })
                                });
                            if drop_idx {
                                if let Some(rel_id) = idx_meta.index_rel_id {
                                    dropped_btree_rels.push(rel_id);
                                }
                                false
                            } else {
                                true
                            }
                        });
                        for idx_rel_id in dropped_btree_rels {
                            self.zero_btree_rel_pages(db, branch, idx_rel_id, base_lsn, staged)
                                .await;
                        }
                        let meta_snap = meta.clone();
                        let mut rows = self
                            .load_table_rows_flat(db, branch, &meta_snap, base_lsn, Some(staged))
                            .await?;
                        for r in &mut rows {
                            r.remove(&cname);
                        }
                        let meta_mut = catalog.tables.get_mut(&tname).unwrap();
                        write_table_rows_to_staged(meta_mut, &rows, staged)?;
                    }
                }
                AlterTableOperation::RenameColumn {
                    old_column_name,
                    new_column_name,
                } => {
                    let old_c = ident_lower(old_column_name);
                    let new_c = ident_lower(new_column_name);
                    let meta = catalog.tables.get_mut(&tname).unwrap();
                    let Some(idx) = meta.columns.iter().position(|c| c == &old_c) else {
                        return Err(SqlError::undefined_column(&old_c));
                    };
                    meta.columns[idx] = new_c.clone();
                    if let Some(def) = meta.col_defaults.remove(&old_c) {
                        meta.col_defaults.insert(new_c.clone(), def);
                    }
                    if meta.not_null_cols.remove(&old_c) {
                        meta.not_null_cols.insert(new_c.clone());
                    }
                    if meta.primary_key.as_deref() == Some(old_c.as_str()) {
                        meta.primary_key = Some(new_c.clone());
                    }
                    for pk in &mut meta.primary_key_cols {
                        if pk == &old_c {
                            *pk = new_c.clone();
                        }
                    }
                    for ucols in &mut meta.unique_constraints {
                        for c in ucols {
                            if c == &old_c {
                                *c = new_c.clone();
                            }
                        }
                    }
                    for idx_meta in &mut meta.indexes {
                        for c in &mut idx_meta.columns {
                            if c == &old_c {
                                *c = new_c.clone();
                            }
                        }
                    }
                    let meta_snap = meta.clone();
                    let mut rows = self
                        .load_table_rows_flat(db, branch, &meta_snap, base_lsn, Some(staged))
                        .await?;
                    for r in &mut rows {
                        if let Some(v) = r.remove(&old_c) {
                            r.insert(new_c.clone(), v);
                        }
                    }
                    let meta_mut = catalog.tables.get_mut(&tname).unwrap();
                    write_table_rows_to_staged(meta_mut, &rows, staged)?;
                }
                AlterTableOperation::RenameTable { table_name } => {
                    let new_name = match table_name {
                        RenameTableNameKind::To(n) | RenameTableNameKind::As(n) => obj_name_last(n),
                    };
                    if catalog.tables.contains_key(&new_name) {
                        return Err(SqlError::duplicate_table(&new_name));
                    }
                    if let Some(meta) = catalog.tables.remove(&tname) {
                        catalog.tables.insert(new_name.clone(), meta);
                        tname = new_name;
                    }
                }
                AlterTableOperation::AddConstraint { constraint, .. } => {
                    let meta = catalog.tables.get_mut(&tname).unwrap();
                    apply_table_constraint(
                        constraint,
                        &mut meta.not_null_cols,
                        &mut meta.primary_key_cols,
                        &mut meta.unique_constraints,
                        &mut meta.check_constraints,
                        &mut meta.foreign_keys,
                    );
                    if meta.primary_key_cols.len() == 1 {
                        meta.primary_key = Some(meta.primary_key_cols[0].clone());
                    }
                }
                AlterTableOperation::AlterColumn { column_name, op } => {
                    let cname = ident_lower(column_name);
                    let meta = catalog.tables.get_mut(&tname).unwrap();
                    let Some(idx) = meta.columns.iter().position(|c| c == &cname) else {
                        return Err(SqlError::undefined_column(&cname));
                    };
                    match op {
                        ast::AlterColumnOperation::SetNotNull => {
                            meta.not_null_cols.insert(cname);
                        }
                        ast::AlterColumnOperation::DropNotNull => {
                            meta.not_null_cols.remove(&cname);
                        }
                        ast::AlterColumnOperation::SetDefault { value } => {
                            meta.col_defaults.insert(cname, value.to_string());
                        }
                        ast::AlterColumnOperation::DropDefault => {
                            meta.col_defaults.remove(&cname);
                        }
                        ast::AlterColumnOperation::SetDataType { data_type, .. }
                            if idx < meta.col_types.len() =>
                        {
                            meta.col_types[idx] = SqlType::from_ast(data_type);
                            if !table_persisted_btrees(meta).is_empty() {
                                let meta_snap = meta.clone();
                                let rows = self
                                    .load_table_rows_flat(
                                        db,
                                        branch,
                                        &meta_snap,
                                        base_lsn,
                                        Some(staged),
                                    )
                                    .await?;
                                let meta_mut = catalog.tables.get_mut(&tname).unwrap();
                                write_table_rows_to_staged(meta_mut, &rows, staged)?;
                            }
                        }
                        _ => {}
                    }
                }
                AlterTableOperation::DropConstraint { .. } => {
                    // Clear check constraints cleanly so updated CHECK constraints can replace them.
                    if let Some(meta) = catalog.tables.get_mut(&tname) {
                        meta.check_constraints.clear();
                    }
                }
                other => {
                    return Err(SqlError::feature_not_supported(format!(
                        "ALTER TABLE operation not supported: {other}"
                    )));
                }
            }
        }
        stage_catalog(staged, &catalog)?;
        Ok(ok_tag("ALTER TABLE", base_lsn))
    }

    async fn apply_insert(
        &self,
        db: &DbName,
        branch: &BranchName,
        ins: &Insert,
        base_lsn: Lsn,
        staged: &mut BTreeMap<PageId, Vec<u8>>,
    ) -> Result<QueryResult, SqlError> {
        let mut catalog = self
            .load_catalog_overlay(db, branch, base_lsn, Some(staged))
            .await?;
        let tbl_name = match &ins.table {
            TableObject::TableName(n) => obj_name_last(n),
            other => {
                return Err(SqlError::feature_not_supported(format!(
                    "INSERT into {other} not supported"
                )));
            }
        };
        let meta_initial = catalog
            .tables
            .get(&tbl_name)
            .cloned()
            .ok_or_else(|| SqlError::undefined_table(&tbl_name))?;

        let mut needed = BTreeSet::new();
        needed.insert(tbl_name.clone());
        if let Some(q) = &ins.source {
            needed.extend(collect_query_tables(&catalog, q));
        }
        if let Some(ret) = &ins.returning {
            for item in ret {
                if let SelectItem::UnnamedExpr(e)
                | SelectItem::ExprWithAlias { expr: e, .. }
                | SelectItem::ExprWithAliases { expr: e, .. } = item
                {
                    collect_expr_tables(&catalog, e, &mut needed);
                }
            }
        }
        // Determine target columns.
        let target_cols: Vec<String> = if ins.columns.is_empty() {
            meta_initial.columns.clone()
        } else {
            let cols: Vec<String> = ins.columns.iter().map(obj_name_last).collect();
            for c in &cols {
                if !meta_initial.columns.contains(c) {
                    return Err(SqlError::undefined_column(c));
                }
            }
            cols
        };

        let has_table_overlay = staged.keys().any(|pid| pid.rel == meta_initial.rel_id);
        let source_is_values_only = ins
            .source
            .as_ref()
            .is_none_or(|q| q.with.is_none() && matches!(q.body.as_ref(), ast::SetExpr::Values(_)));
        let conflict_is_none_or_do_nothing = ins.on.as_ref().is_none_or(|o| {
            matches!(
                o,
                OnInsert::OnConflict(oc) if matches!(oc.action, OnConflictAction::DoNothing)
            )
        });
        let has_partial_unique = meta_initial
            .indexes
            .iter()
            .any(|i| i.unique && i.predicate.is_some());

        // Zero-clone O(batch * log N) fast path for pure `INSERT ... VALUES ... [ON CONFLICT DO NOTHING]`:
        // validates uniqueness directly against `CachedTable.unique_maps` without cloning existing rows
        // or rebuilding `UniqueKeyIndex` over the full table, then tail-appends only the new batch.
        if !has_table_overlay
            && needed.len() == 1
            && source_is_values_only
            && conflict_is_none_or_do_nothing
            && meta_initial.foreign_keys.is_empty()
            && !has_partial_unique
        {
            let cached = self
                .load_cached_table(db, branch, &meta_initial, base_lsn)
                .await?;
            let query_ctx = QueryContext {
                db_name: &db.0,
                branch_name: &branch.0,
                lsn: base_lsn,
                catalog: &catalog,
                table_rows: BTreeMap::new(),
                alias_rows: BTreeMap::new(),
                ctes: BTreeMap::new(),
            };
            let source_rows: Vec<Vec<SqlVal>> = match &ins.source {
                Some(q) => eval_query(&query_ctx, q)?.rows,
                None => vec![Vec::new()],
            };

            let mut meta = meta_initial;
            let mut batch_unique = UniqueKeyIndex::build(&tbl_name, &meta, &[]);
            let mut catalog_changed = false;
            let mut new_rows: Vec<StoredRow> = Vec::with_capacity(source_rows.len());
            let mut affected_rows: Vec<(StoredRow, i64)> = if ins.returning.is_some() {
                Vec::with_capacity(source_rows.len())
            } else {
                Vec::new()
            };

            for raw_vals in source_rows {
                if ins.source.is_some() && raw_vals.len() != target_cols.len() {
                    return Err(SqlError::syntax(format!(
                        "INSERT has {} target columns but {} expressions",
                        target_cols.len(),
                        raw_vals.len()
                    )));
                }
                let mut row: StoredRow = BTreeMap::new();
                for c in &meta.columns {
                    row.insert(c.clone(), None);
                }
                for c in &meta.columns {
                    if let Some(def_sql) = meta.col_defaults.get(c) {
                        let v = eval_default_expr(&query_ctx, def_sql)?.coerce(meta.col_type(c))?;
                        row.insert(c.clone(), v.to_stored());
                    }
                }
                for (c, val) in target_cols.iter().zip(raw_vals) {
                    let coerced = val.coerce(meta.col_type(c))?;
                    row.insert(c.clone(), coerced.to_stored());
                }
                if let Some(scol) = &meta.serial_col
                    && row.get(scol).and_then(|v| v.as_ref()).is_none()
                {
                    let id = meta.next_rowid;
                    meta.next_rowid += 1;
                    row.insert(scol.clone(), Some(id.to_string()));
                    catalog_changed = true;
                } else if let Some(scol) = &meta.serial_col
                    && let Some(Some(s)) = row.get(scol)
                    && let Ok(n) = s.parse::<i64>()
                    && n >= meta.next_rowid
                {
                    meta.next_rowid = n + 1;
                    catalog_changed = true;
                }

                finalize_row(&query_ctx, &tbl_name, &meta, &mut row)?;

                let conflict = cached
                    .find_unique_conflict(&tbl_name, &meta, &row)
                    .map(|(_, name, cols)| (name, cols))
                    .or_else(|| {
                        batch_unique
                            .find_conflict(&meta, &row, None)
                            .map(|(_, name, cols)| (name, cols))
                    });
                match conflict {
                    None => {
                        let new_idx = new_rows.len();
                        batch_unique.insert_row(&meta, new_idx, &row);
                        if ins.returning.is_some() {
                            affected_rows.push((row.clone(), 0));
                        }
                        new_rows.push(row);
                    }
                    Some((constraint_name, conflict_cols)) => {
                        let Some(OnInsert::OnConflict(oc)) = &ins.on else {
                            return Err(SqlError::unique_violation(&constraint_name));
                        };
                        if let Some(ConflictTarget::Columns { columns, .. }) = &oc.conflict_target {
                            let target_set: BTreeSet<String> =
                                columns.iter().map(ident_lower).collect();
                            let actual_set: BTreeSet<String> = conflict_cols.into_iter().collect();
                            if target_set != actual_set {
                                return Err(SqlError::unique_violation(&constraint_name));
                            }
                        }
                    }
                }
            }

            let (out_cols, out_rows) = project_returning_items(
                &query_ctx,
                &tbl_name,
                &meta,
                ins.returning.as_deref(),
                &affected_rows,
            )?;
            drop(query_ctx);
            drop(cached);

            let inserted_count = new_rows.len();
            if inserted_count > 0 || catalog_changed {
                let old_nblocks = meta.nblocks;
                if inserted_count > 0 {
                    self.ensure_table_btrees_synced(db, branch, base_lsn, &meta, staged)
                        .await?;
                    let tids = self
                        .append_table_rows_to_staged(
                            db, branch, base_lsn, &mut meta, &new_rows, staged,
                        )
                        .await?;
                    self.apply_btree_inserts(db, branch, base_lsn, &meta, &new_rows, &tids, staged)
                        .await?;
                }
                if meta.nblocks != old_nblocks {
                    catalog_changed = true;
                }
                if catalog_changed {
                    catalog.tables.insert(tbl_name.clone(), meta.clone());
                    stage_catalog(staged, &catalog)?;
                }
            }

            let analyzed_ret =
                crate::neon_types::analyze_returning(&catalog, &tbl_name, ins.returning.as_deref());
            let out_oids: Vec<u32> = if analyzed_ret.len() == out_cols.len() {
                analyzed_ret.iter().map(|(_, t)| t.pg_oid()).collect()
            } else {
                out_cols.iter().map(|c| meta.col_type(c).pg_oid()).collect()
            };
            return Ok(QueryResult {
                columns: out_cols,
                col_oids: out_oids,
                rows: out_rows,
                command_tag: format!("INSERT 0 {inserted_count}"),
                lsn: base_lsn,
            });
        }

        let table_rows = self
            .load_tables_rows(db, branch, &catalog, &needed, base_lsn, Some(staged))
            .await?;
        let query_ctx = QueryContext {
            db_name: &db.0,
            branch_name: &branch.0,
            lsn: base_lsn,
            catalog: &catalog,
            table_rows: table_rows.clone(),
            alias_rows: BTreeMap::new(),
            ctes: BTreeMap::new(),
        };

        // Evaluate source rows (`VALUES ...`, `SELECT ...`, or `DEFAULT VALUES`).
        let source_rows: Vec<Vec<SqlVal>> = match &ins.source {
            Some(q) => {
                let rel = eval_query(&query_ctx, q)?;
                rel.rows
            }
            None => {
                // `INSERT INTO t DEFAULT VALUES`
                vec![Vec::new()]
            }
        };

        let mut existing_rows: Vec<StoredRow> = table_rows
            .get(&tbl_name)
            .map(|a| (**a).clone())
            .unwrap_or_default();
        let initial_row_count = existing_rows.len();
        let mut mutated_existing = false;
        let mut meta = meta_initial;
        let mut unique_idx = UniqueKeyIndex::build(&tbl_name, &meta, &existing_rows);
        let mut catalog_changed = false;
        let mut affected_rows: Vec<(BTreeMap<String, Option<String>>, i64)> = Vec::new();
        let mut inserted_or_updated = 0usize;

        for raw_vals in source_rows {
            if ins.source.is_some() && raw_vals.len() != target_cols.len() {
                return Err(SqlError::syntax(format!(
                    "INSERT has {} target columns but {} expressions",
                    target_cols.len(),
                    raw_vals.len()
                )));
            }

            // Build candidate row with defaults, explicit values, SERIAL, and type coercion.
            let mut row: BTreeMap<String, Option<String>> = BTreeMap::new();
            for c in &meta.columns {
                row.insert(c.clone(), None);
            }
            // Apply column defaults first for unspecified columns.
            for c in &meta.columns {
                if let Some(def_sql) = meta.col_defaults.get(c) {
                    let v = eval_default_expr(&query_ctx, def_sql)?.coerce(meta.col_type(c))?;
                    row.insert(c.clone(), v.to_stored());
                }
            }
            // Apply explicitly provided values.
            for (c, val) in target_cols.iter().zip(raw_vals) {
                let coerced = val.coerce(meta.col_type(c))?;
                row.insert(c.clone(), coerced.to_stored());
            }
            // Apply SERIAL auto-increment if NULL.
            if let Some(scol) = &meta.serial_col
                && row.get(scol).and_then(|v| v.as_ref()).is_none()
            {
                let id = meta.next_rowid;
                meta.next_rowid += 1;
                row.insert(scol.clone(), Some(id.to_string()));
                catalog_changed = true;
            } else if let Some(scol) = &meta.serial_col
                && let Some(Some(s)) = row.get(scol)
                && let Ok(n) = s.parse::<i64>()
                && n >= meta.next_rowid
            {
                meta.next_rowid = n + 1;
                catalog_changed = true;
            }

            // Materialize GENERATED ALWAYS AS (...) STORED columns and validate constraints.
            finalize_row(&query_ctx, &tbl_name, &meta, &mut row)?;

            // Check PRIMARY KEY and UNIQUE constraints in O(log N) via `UniqueKeyIndex`.
            let conflict = unique_idx.find_conflict(&meta, &row, None);
            match conflict {
                None => {
                    let new_idx = existing_rows.len();
                    unique_idx.insert_row(&meta, new_idx, &row);
                    existing_rows.push(row.clone());
                    affected_rows.push((row, 0));
                    inserted_or_updated += 1;
                }
                Some((conflict_idx, constraint_name, conflict_cols)) => {
                    let Some(OnInsert::OnConflict(oc)) = &ins.on else {
                        return Err(SqlError::unique_violation(&constraint_name));
                    };
                    // Verify conflict target matches if explicitly specified.
                    if let Some(ConflictTarget::Columns { columns, .. }) = &oc.conflict_target {
                        let target_set: BTreeSet<String> =
                            columns.iter().map(ident_lower).collect();
                        let actual_set: BTreeSet<String> = conflict_cols.into_iter().collect();
                        if target_set != actual_set {
                            return Err(SqlError::unique_violation(&constraint_name));
                        }
                    }
                    match &oc.action {
                        OnConflictAction::DoNothing => {
                            // Skip silently.
                        }
                        OnConflictAction::DoUpdate(do_upd) => {
                            let existing_row = existing_rows[conflict_idx].clone();
                            let merged_scope_schema = build_conflict_schema(&tbl_name, &meta);
                            let merged_scope_vals = build_conflict_vals(&meta, &existing_row, &row);
                            let scope =
                                RowScope::new(&merged_scope_schema, &merged_scope_vals, None);
                            // Optional `WHERE` predicate on `DO UPDATE`.
                            if let Some(where_e) = &do_upd.selection {
                                let keep = eval_expr(&query_ctx, where_e, &scope)?
                                    .as_bool()
                                    .unwrap_or(false);
                                if !keep {
                                    continue;
                                }
                            }
                            let mut updated = existing_row.clone();
                            for assign in &do_upd.assignments {
                                let col = assignment_col(&assign.target)?;
                                if !meta.columns.contains(&col) {
                                    return Err(SqlError::undefined_column(&col));
                                }
                                let v = eval_expr(&query_ctx, &assign.value, &scope)?
                                    .coerce(meta.col_type(&col))?;
                                updated.insert(col, v.to_stored());
                            }
                            finalize_row(&query_ctx, &tbl_name, &meta, &mut updated)?;
                            if let Some((_, cname, _)) =
                                unique_idx.find_conflict(&meta, &updated, Some(conflict_idx))
                            {
                                return Err(SqlError::unique_violation(&cname));
                            }
                            unique_idx.replace_row(&meta, conflict_idx, &existing_row, &updated);
                            existing_rows[conflict_idx] = updated.clone();
                            mutated_existing = true;
                            affected_rows.push((updated, 1));
                            inserted_or_updated += 1;
                        }
                    }
                }
            }
        }

        let (out_cols, out_rows) = project_returning_items(
            &query_ctx,
            &tbl_name,
            &meta,
            ins.returning.as_deref(),
            &affected_rows,
        )?;
        drop(query_ctx);

        if inserted_or_updated > 0 || catalog_changed {
            let old_nblocks = meta.nblocks;
            if !mutated_existing && existing_rows.len() > initial_row_count {
                self.ensure_table_btrees_synced(db, branch, base_lsn, &meta, staged)
                    .await?;
                let new_slice = &existing_rows[initial_row_count..];
                let tids = self
                    .append_table_rows_to_staged(db, branch, base_lsn, &mut meta, new_slice, staged)
                    .await?;
                self.apply_btree_inserts(db, branch, base_lsn, &meta, new_slice, &tids, staged)
                    .await?;
            } else if inserted_or_updated > 0 {
                write_table_rows_to_staged(&mut meta, &existing_rows, staged)?;
            }
            if meta.nblocks != old_nblocks {
                catalog_changed = true;
            }
            if catalog_changed {
                catalog.tables.insert(tbl_name.clone(), meta.clone());
                stage_catalog(staged, &catalog)?;
            }
        }

        let analyzed_ret =
            crate::neon_types::analyze_returning(&catalog, &tbl_name, ins.returning.as_deref());
        let out_oids: Vec<u32> = if analyzed_ret.len() == out_cols.len() {
            analyzed_ret.iter().map(|(_, t)| t.pg_oid()).collect()
        } else {
            out_cols.iter().map(|c| meta.col_type(c).pg_oid()).collect()
        };
        Ok(QueryResult {
            columns: out_cols,
            col_oids: out_oids,
            rows: out_rows,
            command_tag: format!("INSERT 0 {inserted_or_updated}"),
            lsn: base_lsn,
        })
    }

    /// Locate candidate `RowTid`s for an `UPDATE`/`DELETE` `WHERE` clause in `O(log N)` using
    /// warm `CachedTable` or a cold persisted 4 KiB paged B+Tree. Returns `Ok(None)` when no
    /// index covers `selection`, letting the caller fall back to a block-by-block scan.
    #[allow(clippy::too_many_arguments)]
    async fn try_find_candidate_tids(
        &self,
        db: &DbName,
        branch: &BranchName,
        meta: &TableMeta,
        qual: &str,
        selection: Option<&ast::Expr>,
        base_lsn: Lsn,
        staged: &BTreeMap<PageId, Vec<u8>>,
    ) -> Result<Option<Vec<RowTid>>, SqlError> {
        let Some(sel_e) = selection else {
            return Ok(None);
        };
        let Some(plan) = plan_index_scan(meta, qual, sel_e) else {
            return Ok(None);
        };
        let has_table_overlay = staged.keys().any(|pid| pid.rel == meta.rel_id);
        if !has_table_overlay
            && let Some(warm) = self
                .try_get_warm_cached_table(db, branch, meta, base_lsn)
                .await
        {
            return Ok(Some(warm.exec_index_plan_tids(&plan)));
        }
        if let Some(tids) = self
            .try_exec_persisted_btree_plan_tids(db, branch, meta, &plan, base_lsn, Some(staged))
            .await?
        {
            return Ok(Some(tids));
        }
        Ok(None)
    }

    /// Incrementally write updated rows `(tid, old_row, new_row)` ONLY to their dirty 4 KiB
    /// `HeapPage`(s) (moving any row that grew past 4 KiB to the tail block) and apply HOT-optimized
    /// delta patches to all persisted 4 KiB B+Trees!
    async fn apply_dirty_row_updates_in_place(
        &self,
        db: &DbName,
        branch: &BranchName,
        base_lsn: Lsn,
        meta: &mut TableMeta,
        updates: Vec<(RowTid, StoredRow, StoredRow)>,
        staged: &mut BTreeMap<PageId, Vec<u8>>,
    ) -> Result<(), SqlError> {
        if updates.is_empty() {
            return Ok(());
        }
        self.ensure_table_btrees_synced(db, branch, base_lsn, meta, staged)
            .await?;

        let mut by_blk: BTreeMap<u32, Vec<(u16, StoredRow, StoredRow)>> = BTreeMap::new();
        for (tid, old_r, new_r) in updates {
            by_blk
                .entry(tid.blkno)
                .or_default()
                .push((tid.slot, old_r, new_r));
        }

        let mut in_place_changes: Vec<(RowTid, RowTid, StoredRow, StoredRow)> = Vec::new();
        let mut overflow_appends: Vec<StoredRow> = Vec::new();

        for (blkno, slot_updates) in by_blk {
            let mut hp = self
                .load_heap_page_overlay(db, branch, meta.rel_id, blkno, base_lsn, Some(staged))
                .await?;
            let orig_rows = hp.rows.clone();
            hp.btree_synced = true;

            for (slot, _, new_r) in &slot_updates {
                if let Some(target) = hp.rows.get_mut(*slot as usize) {
                    *target = new_r.clone();
                }
            }

            if encode_page(&hp).is_ok() {
                stage_page(staged, PageId::new(meta.rel_id, blkno), &hp)?;
                for (slot, old_r, new_r) in slot_updates {
                    let tid = RowTid::new(blkno, slot);
                    in_place_changes.push((tid, tid, old_r, new_r));
                }
            } else {
                // Row(s) on `blkno` outgrew 4 KiB: remove updated slots from `blkno` and append to tail!
                let mut shrunk = HeapPage {
                    rows: orig_rows.clone(),
                    btree_synced: true,
                };
                let mut slots_desc: Vec<(u16, StoredRow)> =
                    slot_updates.into_iter().map(|(s, _, nr)| (s, nr)).collect();
                slots_desc.sort_by_key(|a| std::cmp::Reverse(a.0));
                for (slot, new_r) in slots_desc {
                    if (slot as usize) < shrunk.rows.len() {
                        shrunk.rows.remove(slot as usize);
                    }
                    overflow_appends.push(new_r);
                }
                stage_page(staged, PageId::new(meta.rel_id, blkno), &shrunk)?;
                self.apply_btree_block_rewrite(
                    db,
                    branch,
                    base_lsn,
                    meta,
                    blkno,
                    &orig_rows,
                    &shrunk.rows,
                    staged,
                )
                .await?;
            }
        }

        if !overflow_appends.is_empty() {
            let new_tids = self
                .append_table_rows_to_staged(db, branch, base_lsn, meta, &overflow_appends, staged)
                .await?;
            self.apply_btree_inserts(
                db,
                branch,
                base_lsn,
                meta,
                &overflow_appends,
                &new_tids,
                staged,
            )
            .await?;
        }

        if !in_place_changes.is_empty() {
            self.apply_btree_updates(db, branch, base_lsn, meta, &in_place_changes, staged)
                .await?;
        }
        Ok(())
    }

    /// Incrementally delete rows by `RowTid` from ONLY their dirty 4 KiB `HeapPage`(s) and patch
    /// persisted 4 KiB B+Trees for only those dirty blocks!
    async fn apply_dirty_row_deletes_in_place(
        &self,
        db: &DbName,
        branch: &BranchName,
        base_lsn: Lsn,
        meta: &TableMeta,
        deleted_tids: Vec<RowTid>,
        staged: &mut BTreeMap<PageId, Vec<u8>>,
    ) -> Result<(), SqlError> {
        if deleted_tids.is_empty() {
            return Ok(());
        }
        self.ensure_table_btrees_synced(db, branch, base_lsn, meta, staged)
            .await?;

        let mut by_blk: BTreeMap<u32, Vec<u16>> = BTreeMap::new();
        for tid in deleted_tids {
            by_blk.entry(tid.blkno).or_default().push(tid.slot);
        }
        for (blkno, mut slots) in by_blk {
            slots.sort_unstable();
            slots.dedup();
            slots.reverse();
            let mut hp = self
                .load_heap_page_overlay(db, branch, meta.rel_id, blkno, base_lsn, Some(staged))
                .await?;
            let orig_rows = hp.rows.clone();
            hp.btree_synced = true;
            for slot in slots {
                if (slot as usize) < hp.rows.len() {
                    hp.rows.remove(slot as usize);
                }
            }
            stage_page(staged, PageId::new(meta.rel_id, blkno), &hp)?;
            self.apply_btree_block_rewrite(
                db, branch, base_lsn, meta, blkno, &orig_rows, &hp.rows, staged,
            )
            .await?;
        }
        Ok(())
    }

    /// Validate uniqueness for a batch of updated rows `(tid, old_row, new_row)` without scanning
    /// the whole table when no unique-indexed columns changed (or when `CachedTable` / paged B+Tree
    /// can verify modified keys in `O(batch * log N)`).
    #[allow(clippy::too_many_arguments)]
    async fn validate_incremental_update_uniqueness(
        &self,
        db: &DbName,
        branch: &BranchName,
        tbl_name: &str,
        meta: &TableMeta,
        base_lsn: Lsn,
        updates: &[(RowTid, StoredRow, StoredRow)],
        staged: &BTreeMap<PageId, Vec<u8>>,
    ) -> Result<(), SqlError> {
        if updates.is_empty() {
            return Ok(());
        }
        let unique_sets = meta.all_unique_key_sets();
        let partial_uniques: Vec<&IndexMeta> = meta
            .indexes
            .iter()
            .filter(|i| i.unique && i.predicate.is_some())
            .collect();
        if unique_sets.is_empty() && partial_uniques.is_empty() {
            return Ok(());
        }

        // Fast O(1) skip: check if ANY unique key or partial-unique predicate actually changed!
        let mut any_unique_changed = false;
        'check_any: for (_, old_r, new_r) in updates {
            for (_, cols) in &unique_sets {
                if row_key_tuple(meta, old_r, cols) != row_key_tuple(meta, new_r, cols) {
                    any_unique_changed = true;
                    break 'check_any;
                }
            }
            for pidx in &partial_uniques {
                if let Some(ps) = &pidx.predicate
                    && let Ok(pe) = parse_sql_expr(ps)
                {
                    let old_in = eval_row_predicate(meta, old_r, &pe);
                    let new_in = eval_row_predicate(meta, new_r, &pe);
                    if old_in != new_in
                        || (new_in
                            && row_key_tuple(meta, old_r, &pidx.columns)
                                != row_key_tuple(meta, new_r, &pidx.columns))
                    {
                        any_unique_changed = true;
                        break 'check_any;
                    }
                } else {
                    any_unique_changed = true;
                    break 'check_any;
                }
            }
        }
        if !any_unique_changed {
            return Ok(());
        }

        // 1. Check within-batch uniqueness across all updated rows first.
        let mut batch_idx = UniqueKeyIndex::build(tbl_name, meta, &[]);
        for (i, (_, _, new_r)) in updates.iter().enumerate() {
            if let Some((_, cname, _)) = batch_idx.find_conflict(meta, new_r, None) {
                return Err(SqlError::unique_violation(&cname));
            }
            batch_idx.insert_row(meta, i, new_r);
        }

        // 2. Check against unmodified rows in O(batch * log N) via CachedTable when no overlay/partial unique.
        let has_table_overlay = staged.keys().any(|pid| pid.rel == meta.rel_id);
        if !has_table_overlay && partial_uniques.is_empty() {
            let excluded: BTreeSet<RowTid> = updates.iter().map(|(t, _, _)| *t).collect();
            let cached = self.load_cached_table(db, branch, meta, base_lsn).await?;
            for (_, _, new_r) in updates {
                if let Some((_, cname, _)) =
                    cached.find_unique_conflict_excluding(tbl_name, meta, new_r, &excluded)
                {
                    return Err(SqlError::unique_violation(&cname));
                }
            }
            return Ok(());
        }

        // 3. General fallback (uncommitted tx overlay or partial unique index): validate exact table snapshot.
        let mut by_tid: BTreeMap<RowTid, &StoredRow> = BTreeMap::new();
        for (t, _, nr) in updates {
            by_tid.insert(*t, nr);
        }
        let mut all_rows = Vec::new();
        for blkno in 0..meta.nblocks {
            let hp = self
                .load_heap_page_overlay(db, branch, meta.rel_id, blkno, base_lsn, Some(staged))
                .await?;
            for (slot, r) in hp.rows.into_iter().enumerate() {
                let tid = RowTid::new(blkno, slot as u16);
                if let Some(&nr) = by_tid.get(&tid) {
                    all_rows.push(nr.clone());
                } else {
                    all_rows.push(r);
                }
            }
        }
        validate_table_uniqueness(tbl_name, meta, &all_rows)
    }

    async fn apply_update(
        &self,
        db: &DbName,
        branch: &BranchName,
        upd: &Update,
        with: Option<&ast::With>,
        base_lsn: Lsn,
        staged: &mut BTreeMap<PageId, Vec<u8>>,
    ) -> Result<QueryResult, SqlError> {
        let mut catalog = self
            .load_catalog_overlay(db, branch, base_lsn, Some(staged))
            .await?;
        let (tbl_name, tbl_alias) = extract_target_table(&upd.table)?;
        let mut meta = catalog
            .tables
            .get(&tbl_name)
            .cloned()
            .ok_or_else(|| SqlError::undefined_table(&tbl_name))?;
        let qual = tbl_alias.unwrap_or_else(|| tbl_name.clone());

        let mut needed = BTreeSet::new();
        needed.insert(tbl_name.clone());
        if let Some(w) = with {
            collect_with_tables(&catalog, w, &mut needed);
        }
        if let Some(UpdateTableFromKind::AfterSet(ts) | UpdateTableFromKind::BeforeSet(ts)) =
            &upd.from
        {
            for twj in ts {
                collect_twj_tables(&catalog, twj, &mut needed);
            }
        }
        if let Some(sel_e) = &upd.selection {
            collect_expr_tables(&catalog, sel_e, &mut needed);
        }
        for a in &upd.assignments {
            collect_expr_tables(&catalog, &a.value, &mut needed);
        }

        let target_schema: Vec<(Option<String>, String)> = meta
            .columns
            .iter()
            .map(|c| (Some(qual.clone()), c.clone()))
            .collect();

        // O(log N) Indexed fast path for single-table `UPDATE t SET ... WHERE <indexed>`:
        // reads ONLY the candidate 4 KiB heap block(s) and writes ONLY dirty block(s) + HOT delta index!
        if upd.from.is_none()
            && with.is_none()
            && needed.len() == 1
            && let Some(cand_tids) = self
                .try_find_candidate_tids(
                    db,
                    branch,
                    &meta,
                    &qual,
                    upd.selection.as_ref(),
                    base_lsn,
                    staged,
                )
                .await?
        {
            let query_ctx = QueryContext {
                db_name: &db.0,
                branch_name: &branch.0,
                lsn: base_lsn,
                catalog: &catalog,
                table_rows: BTreeMap::new(),
                alias_rows: BTreeMap::new(),
                ctes: BTreeMap::new(),
            };
            let mut loaded_blocks: BTreeMap<u32, HeapPage> = BTreeMap::new();
            let mut updates: Vec<(RowTid, StoredRow, StoredRow)> = Vec::new();
            let mut updated_rows: Vec<StoredRow> = Vec::new();
            let mut seen_tids: BTreeSet<RowTid> = BTreeSet::new();

            for tid in cand_tids {
                if !seen_tids.insert(tid) {
                    continue;
                }
                if let std::collections::btree_map::Entry::Vacant(e) =
                    loaded_blocks.entry(tid.blkno)
                {
                    let hp = self
                        .load_heap_page_overlay(
                            db,
                            branch,
                            meta.rel_id,
                            tid.blkno,
                            base_lsn,
                            Some(staged),
                        )
                        .await?;
                    e.insert(hp);
                }
                let Some(row) = loaded_blocks
                    .get(&tid.blkno)
                    .and_then(|hp| hp.rows.get(tid.slot as usize))
                else {
                    continue;
                };
                let cur_vals = row_to_sql_vals(&meta, row);
                let scope = RowScope::new(&target_schema, &cur_vals, None);
                let ok = match &upd.selection {
                    Some(w) => eval_expr(&query_ctx, w, &scope)?.as_bool().unwrap_or(false),
                    None => true,
                };
                if ok {
                    let mut new_row = row.clone();
                    for assign in &upd.assignments {
                        let col = assignment_col(&assign.target)?;
                        if !meta.columns.contains(&col) {
                            return Err(SqlError::undefined_column(&col));
                        }
                        let v = eval_expr(&query_ctx, &assign.value, &scope)?
                            .coerce(meta.col_type(&col))?;
                        new_row.insert(col, v.to_stored());
                    }
                    finalize_row(&query_ctx, &tbl_name, &meta, &mut new_row)?;
                    updated_rows.push(new_row.clone());
                    updates.push((tid, row.clone(), new_row));
                }
            }

            let count = updated_rows.len();
            let updated_with_xmax: Vec<_> = updated_rows.into_iter().map(|r| (r, 1i64)).collect();
            let (out_cols, out_rows) = project_returning_items(
                &query_ctx,
                &tbl_name,
                &meta,
                upd.returning.as_deref(),
                &updated_with_xmax,
            )?;
            drop(query_ctx);

            if !updates.is_empty() {
                self.validate_incremental_update_uniqueness(
                    db, branch, &tbl_name, &meta, base_lsn, &updates, staged,
                )
                .await?;
                let old_nblocks = meta.nblocks;
                self.apply_dirty_row_updates_in_place(
                    db, branch, base_lsn, &mut meta, updates, staged,
                )
                .await?;
                if meta.nblocks != old_nblocks {
                    catalog.tables.insert(tbl_name.clone(), meta.clone());
                    stage_catalog(staged, &catalog)?;
                }
            }

            let analyzed_ret =
                crate::neon_types::analyze_returning(&catalog, &tbl_name, upd.returning.as_deref());
            let out_oids: Vec<u32> = if analyzed_ret.len() == out_cols.len() {
                analyzed_ret.iter().map(|(_, t)| t.pg_oid()).collect()
            } else {
                out_cols.iter().map(|c| meta.col_type(c).pg_oid()).collect()
            };
            return Ok(QueryResult {
                columns: out_cols,
                col_oids: out_oids,
                rows: out_rows,
                command_tag: format!("UPDATE {count}"),
                lsn: base_lsn,
            });
        }

        // General UPDATE path (non-indexed WHERE, UPDATE ... FROM, CTEs, subqueries):
        // STILL writes ONLY dirty heap block(s) in-place + HOT delta B+Tree maintenance!
        let table_rows = self
            .load_tables_rows(db, branch, &catalog, &needed, base_lsn, Some(staged))
            .await?;
        let base_ctx = QueryContext {
            db_name: &db.0,
            branch_name: &branch.0,
            lsn: base_lsn,
            catalog: &catalog,
            table_rows: table_rows.clone(),
            alias_rows: BTreeMap::new(),
            ctes: BTreeMap::new(),
        };
        let query_ctx = if let Some(w) = with {
            eval_with_ctes(&base_ctx, w)?
        } else {
            base_ctx
        };

        // Optional `FROM` relation (PostgreSQL `UPDATE t SET ... FROM s WHERE ...`).
        let from_rel: Option<Relation> = match &upd.from {
            Some(UpdateTableFromKind::AfterSet(tables))
            | Some(UpdateTableFromKind::BeforeSet(tables)) => {
                Some(eval_table_list(&query_ctx, tables)?)
            }
            None => None,
        };

        let mut updates: Vec<(RowTid, StoredRow, StoredRow)> = Vec::new();
        let mut updated_rows = Vec::new();

        for blkno in 0..meta.nblocks {
            let hp = self
                .load_heap_page_overlay(db, branch, meta.rel_id, blkno, base_lsn, Some(staged))
                .await?;
            for (slot, row) in hp.rows.iter().enumerate() {
                let cur_vals = row_to_sql_vals(&meta, row);
                let mut matched_scope: Option<ScopePair> = None;

                if let Some(ref frel) = from_rel {
                    let mut combined_schema = target_schema.clone();
                    combined_schema.extend(frel.schema.clone());
                    for frow in &frel.rows {
                        let mut combined_vals = cur_vals.clone();
                        combined_vals.extend(frow.clone());
                        let scope = RowScope::new(&combined_schema, &combined_vals, None);
                        let ok = match &upd.selection {
                            Some(w) => eval_expr(&query_ctx, w, &scope)?.as_bool().unwrap_or(false),
                            None => true,
                        };
                        if ok {
                            matched_scope = Some((combined_schema, combined_vals));
                            break;
                        }
                    }
                } else {
                    let scope = RowScope::new(&target_schema, &cur_vals, None);
                    let ok = match &upd.selection {
                        Some(w) => eval_expr(&query_ctx, w, &scope)?.as_bool().unwrap_or(false),
                        None => true,
                    };
                    if ok {
                        matched_scope = Some((target_schema.clone(), cur_vals));
                    }
                }

                if let Some((ref sc_schema, ref sc_vals)) = matched_scope {
                    let scope = RowScope::new(sc_schema, sc_vals, None);
                    let mut new_row = row.clone();
                    for assign in &upd.assignments {
                        let col = assignment_col(&assign.target)?;
                        if !meta.columns.contains(&col) {
                            return Err(SqlError::undefined_column(&col));
                        }
                        let v = eval_expr(&query_ctx, &assign.value, &scope)?
                            .coerce(meta.col_type(&col))?;
                        new_row.insert(col, v.to_stored());
                    }
                    finalize_row(&query_ctx, &tbl_name, &meta, &mut new_row)?;
                    updated_rows.push(new_row.clone());
                    updates.push((RowTid::new(blkno, slot as u16), row.clone(), new_row));
                }
            }
        }

        let count = updated_rows.len();
        let updated_with_xmax: Vec<_> = updated_rows.into_iter().map(|r| (r, 1i64)).collect();
        let (out_cols, out_rows) = project_returning_items(
            &query_ctx,
            &tbl_name,
            &meta,
            upd.returning.as_deref(),
            &updated_with_xmax,
        )?;
        drop(query_ctx);

        if !updates.is_empty() {
            self.validate_incremental_update_uniqueness(
                db, branch, &tbl_name, &meta, base_lsn, &updates, staged,
            )
            .await?;
            let old_nblocks = meta.nblocks;
            self.apply_dirty_row_updates_in_place(db, branch, base_lsn, &mut meta, updates, staged)
                .await?;
            if meta.nblocks != old_nblocks {
                catalog.tables.insert(tbl_name.clone(), meta.clone());
                stage_catalog(staged, &catalog)?;
            }
        }

        let analyzed_ret =
            crate::neon_types::analyze_returning(&catalog, &tbl_name, upd.returning.as_deref());
        let out_oids: Vec<u32> = if analyzed_ret.len() == out_cols.len() {
            analyzed_ret.iter().map(|(_, t)| t.pg_oid()).collect()
        } else {
            out_cols.iter().map(|c| meta.col_type(c).pg_oid()).collect()
        };
        Ok(QueryResult {
            columns: out_cols,
            col_oids: out_oids,
            rows: out_rows,
            command_tag: format!("UPDATE {count}"),
            lsn: base_lsn,
        })
    }

    async fn apply_delete(
        &self,
        db: &DbName,
        branch: &BranchName,
        del: &Delete,
        base_lsn: Lsn,
        staged: &mut BTreeMap<PageId, Vec<u8>>,
    ) -> Result<QueryResult, SqlError> {
        let mut catalog = self
            .load_catalog_overlay(db, branch, base_lsn, Some(staged))
            .await?;
        let from_tables = match &del.from {
            FromTable::WithFromKeyword(t) | FromTable::WithoutKeyword(t) => t,
        };
        let first_tbl = from_tables
            .first()
            .ok_or_else(|| SqlError::syntax("DELETE missing target table"))?;
        let (tbl_name, tbl_alias) = extract_target_table(first_tbl)?;
        let meta = catalog
            .tables
            .get(&tbl_name)
            .cloned()
            .ok_or_else(|| SqlError::undefined_table(&tbl_name))?;
        let qual = tbl_alias.unwrap_or_else(|| tbl_name.clone());

        let mut needed = BTreeSet::new();
        needed.insert(tbl_name.clone());
        if let Some(using) = &del.using {
            for twj in using {
                collect_twj_tables(&catalog, twj, &mut needed);
            }
        }
        if let Some(sel_e) = &del.selection {
            collect_expr_tables(&catalog, sel_e, &mut needed);
        }

        let target_schema: Vec<(Option<String>, String)> = meta
            .columns
            .iter()
            .map(|c| (Some(qual.clone()), c.clone()))
            .collect();

        // O(log N) Indexed fast path for single-table `DELETE FROM t WHERE <indexed>`:
        // touches ONLY candidate heap block(s) and dirty B+Tree leaf pages!
        let has_using = del.using.as_ref().is_some_and(|u| !u.is_empty());
        if !has_using
            && needed.len() == 1
            && let Some(cand_tids) = self
                .try_find_candidate_tids(
                    db,
                    branch,
                    &meta,
                    &qual,
                    del.selection.as_ref(),
                    base_lsn,
                    staged,
                )
                .await?
        {
            let query_ctx = QueryContext {
                db_name: &db.0,
                branch_name: &branch.0,
                lsn: base_lsn,
                catalog: &catalog,
                table_rows: BTreeMap::new(),
                alias_rows: BTreeMap::new(),
                ctes: BTreeMap::new(),
            };
            let mut loaded_blocks: BTreeMap<u32, HeapPage> = BTreeMap::new();
            let mut deleted_rows: Vec<StoredRow> = Vec::new();
            let mut deleted_tids: Vec<RowTid> = Vec::new();
            let mut seen_tids: BTreeSet<RowTid> = BTreeSet::new();

            for tid in cand_tids {
                if !seen_tids.insert(tid) {
                    continue;
                }
                if let std::collections::btree_map::Entry::Vacant(e) =
                    loaded_blocks.entry(tid.blkno)
                {
                    let hp = self
                        .load_heap_page_overlay(
                            db,
                            branch,
                            meta.rel_id,
                            tid.blkno,
                            base_lsn,
                            Some(staged),
                        )
                        .await?;
                    e.insert(hp);
                }
                let Some(row) = loaded_blocks
                    .get(&tid.blkno)
                    .and_then(|hp| hp.rows.get(tid.slot as usize))
                else {
                    continue;
                };
                let vals = row_to_sql_vals(&meta, row);
                let scope = RowScope::new(&target_schema, &vals, None);
                let should_delete = match &del.selection {
                    Some(w) => eval_expr(&query_ctx, w, &scope)?.as_bool().unwrap_or(false),
                    None => true,
                };
                if should_delete {
                    deleted_rows.push(row.clone());
                    deleted_tids.push(tid);
                }
            }

            let count = deleted_rows.len();
            let deleted_with_xmax: Vec<_> =
                deleted_rows.iter().cloned().map(|r| (r, 1i64)).collect();
            let (out_cols, out_rows) = project_returning_items(
                &query_ctx,
                &tbl_name,
                &meta,
                del.returning.as_deref(),
                &deleted_with_xmax,
            )?;
            drop(query_ctx);

            if count > 0 {
                self.apply_dirty_row_deletes_in_place(
                    db,
                    branch,
                    base_lsn,
                    &meta,
                    deleted_tids,
                    staged,
                )
                .await?;
                self.apply_fk_on_delete(
                    db,
                    branch,
                    base_lsn,
                    &mut catalog,
                    &tbl_name,
                    &meta,
                    &deleted_rows,
                    staged,
                )
                .await?;
            }

            let analyzed_ret =
                crate::neon_types::analyze_returning(&catalog, &tbl_name, del.returning.as_deref());
            let out_oids: Vec<u32> = if analyzed_ret.len() == out_cols.len() {
                analyzed_ret.iter().map(|(_, t)| t.pg_oid()).collect()
            } else {
                out_cols.iter().map(|c| meta.col_type(c).pg_oid()).collect()
            };
            return Ok(QueryResult {
                columns: out_cols,
                col_oids: out_oids,
                rows: out_rows,
                command_tag: format!("DELETE {count}"),
                lsn: base_lsn,
            });
        }

        // General DELETE path (non-indexed WHERE, DELETE ... USING, subqueries):
        // STILL modifies ONLY dirty heap block(s) + incremental B+Tree block patches!
        let table_rows = self
            .load_tables_rows(db, branch, &catalog, &needed, base_lsn, Some(staged))
            .await?;
        let query_ctx = QueryContext {
            db_name: &db.0,
            branch_name: &branch.0,
            lsn: base_lsn,
            catalog: &catalog,
            table_rows: table_rows.clone(),
            alias_rows: BTreeMap::new(),
            ctes: BTreeMap::new(),
        };

        let using_rel: Option<Relation> = match &del.using {
            Some(u) if !u.is_empty() => Some(eval_table_list(&query_ctx, u)?),
            _ => None,
        };

        let mut deleted_rows = Vec::new();
        let mut deleted_tids = Vec::new();

        for blkno in 0..meta.nblocks {
            let hp = self
                .load_heap_page_overlay(db, branch, meta.rel_id, blkno, base_lsn, Some(staged))
                .await?;
            for (slot, row) in hp.rows.iter().enumerate() {
                let vals = row_to_sql_vals(&meta, row);
                let should_delete = if let Some(ref urel) = using_rel {
                    let mut combined_schema = target_schema.clone();
                    combined_schema.extend(urel.schema.clone());
                    let mut hit = false;
                    for urow in &urel.rows {
                        let mut combined_vals = vals.clone();
                        combined_vals.extend(urow.clone());
                        let scope = RowScope::new(&combined_schema, &combined_vals, None);
                        let ok = match &del.selection {
                            Some(w) => eval_expr(&query_ctx, w, &scope)?.as_bool().unwrap_or(false),
                            None => true,
                        };
                        if ok {
                            hit = true;
                            break;
                        }
                    }
                    hit
                } else {
                    let scope = RowScope::new(&target_schema, &vals, None);
                    match &del.selection {
                        Some(w) => eval_expr(&query_ctx, w, &scope)?.as_bool().unwrap_or(false),
                        None => true,
                    }
                };
                if should_delete {
                    deleted_rows.push(row.clone());
                    deleted_tids.push(RowTid::new(blkno, slot as u16));
                }
            }
        }

        let count = deleted_rows.len();
        let deleted_with_xmax: Vec<_> = deleted_rows.iter().cloned().map(|r| (r, 1i64)).collect();
        let (out_cols, out_rows) = project_returning_items(
            &query_ctx,
            &tbl_name,
            &meta,
            del.returning.as_deref(),
            &deleted_with_xmax,
        )?;
        drop(query_ctx);

        if count > 0 {
            self.apply_dirty_row_deletes_in_place(
                db,
                branch,
                base_lsn,
                &meta,
                deleted_tids,
                staged,
            )
            .await?;
            self.apply_fk_on_delete(
                db,
                branch,
                base_lsn,
                &mut catalog,
                &tbl_name,
                &meta,
                &deleted_rows,
                staged,
            )
            .await?;
        }

        let analyzed_ret =
            crate::neon_types::analyze_returning(&catalog, &tbl_name, del.returning.as_deref());
        let out_oids: Vec<u32> = if analyzed_ret.len() == out_cols.len() {
            analyzed_ret.iter().map(|(_, t)| t.pg_oid()).collect()
        } else {
            out_cols.iter().map(|c| meta.col_type(c).pg_oid()).collect()
        };
        Ok(QueryResult {
            columns: out_cols,
            col_oids: out_oids,
            rows: out_rows,
            command_tag: format!("DELETE {count}"),
            lsn: base_lsn,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn apply_fk_on_delete(
        &self,
        db: &DbName,
        branch: &BranchName,
        base_lsn: Lsn,
        catalog: &mut Catalog,
        root_tbl: &str,
        root_meta: &TableMeta,
        root_deleted: &[BTreeMap<String, Option<String>>],
        staged: &mut BTreeMap<PageId, Vec<u8>>,
    ) -> Result<(), SqlError> {
        let mut queue = std::collections::VecDeque::new();
        queue.push_back((
            root_tbl.to_string(),
            root_meta.clone(),
            root_deleted.to_vec(),
        ));

        while let Some((parent_tbl, parent_meta, deleted_parent_rows)) = queue.pop_front() {
            if deleted_parent_rows.is_empty() {
                continue;
            }
            let referencing: Vec<(String, TableMeta)> = catalog
                .tables
                .iter()
                .filter(|(_, cm)| {
                    cm.foreign_keys
                        .iter()
                        .any(|fk| fk.ref_table == parent_tbl && fk.on_delete != FkAction::NoAction)
                })
                .map(|(n, cm)| (n.clone(), cm.clone()))
                .collect();

            for (child_tbl, mut child_meta) in referencing {
                let mut child_rows = self
                    .load_table_rows_flat(db, branch, &child_meta, base_lsn, Some(staged))
                    .await?;
                let mut changed = false;
                let mut cascaded_all: Vec<BTreeMap<String, Option<String>>> = Vec::new();
                let fks = child_meta.foreign_keys.clone();
                for fk in &fks {
                    if fk.ref_table != parent_tbl || fk.on_delete == FkAction::NoAction {
                        continue;
                    }
                    let ref_cols = if fk.ref_cols.is_empty() {
                        parent_meta.effective_pk_cols()
                    } else {
                        fk.ref_cols.clone()
                    };
                    if ref_cols.is_empty() || ref_cols.len() != fk.cols.len() {
                        continue;
                    }
                    let deleted_keys: BTreeSet<Vec<SqlVal>> = deleted_parent_rows
                        .iter()
                        .filter_map(|prow| row_key_tuple(&parent_meta, prow, &ref_cols))
                        .collect();
                    if deleted_keys.is_empty() {
                        continue;
                    }
                    match fk.on_delete {
                        FkAction::SetNull => {
                            let empty_ctx = QueryContext {
                                db_name: &db.0,
                                branch_name: &branch.0,
                                lsn: base_lsn,
                                catalog,
                                table_rows: BTreeMap::new(),
                                alias_rows: BTreeMap::new(),
                                ctes: BTreeMap::new(),
                            };
                            for crow in &mut child_rows {
                                if let Some(ckey) = row_key_tuple(&child_meta, crow, &fk.cols)
                                    && deleted_keys.contains(&ckey)
                                {
                                    for c in &fk.cols {
                                        crow.insert(c.clone(), None);
                                    }
                                    materialize_generated_cols(
                                        &empty_ctx,
                                        &child_tbl,
                                        &child_meta,
                                        crow,
                                    )?;
                                    changed = true;
                                }
                            }
                        }
                        FkAction::Cascade => {
                            let mut kept_child = Vec::with_capacity(child_rows.len());
                            for crow in child_rows {
                                if let Some(ckey) = row_key_tuple(&child_meta, &crow, &fk.cols)
                                    && deleted_keys.contains(&ckey)
                                {
                                    cascaded_all.push(crow);
                                    changed = true;
                                } else {
                                    kept_child.push(crow);
                                }
                            }
                            child_rows = kept_child;
                        }
                        FkAction::NoAction => {}
                    }
                }
                if changed {
                    let old_nblocks = child_meta.nblocks;
                    write_table_rows_to_staged(&mut child_meta, &child_rows, staged)?;
                    if child_meta.nblocks != old_nblocks {
                        catalog.tables.insert(child_tbl.clone(), child_meta.clone());
                        stage_catalog(staged, catalog)?;
                    }
                    if !cascaded_all.is_empty() {
                        queue.push_back((child_tbl, child_meta, cascaded_all));
                    }
                }
            }
        }
        Ok(())
    }

    async fn load_table_rows_flat(
        &self,
        db: &DbName,
        branch: &BranchName,
        meta: &TableMeta,
        lsn: Lsn,
        overlay: Option<&BTreeMap<PageId, Vec<u8>>>,
    ) -> Result<Vec<BTreeMap<String, Option<String>>>, SqlError> {
        let mut out = Vec::new();
        for blkno in 0..meta.nblocks {
            let hp = self
                .load_heap_page_overlay(db, branch, meta.rel_id, blkno, lsn, overlay)
                .await?;
            out.extend(hp.rows);
        }
        Ok(out)
    }

    /// Incrementally append `new_rows` starting from the table's tail 4 KiB `HeapPage`
    /// (`meta.nblocks - 1`), emitting staged WAL page images ONLY for the dirty tail block
    /// and newly allocated overflow blocks (O(batch) instead of O(total_table_size)).
    /// Returns the exact physical `RowTid(blkno, slot)` assigned to each appended row.
    async fn append_table_rows_to_staged(
        &self,
        db: &DbName,
        branch: &BranchName,
        base_lsn: Lsn,
        meta: &mut TableMeta,
        new_rows: &[BTreeMap<String, Option<String>>],
        staged: &mut BTreeMap<PageId, Vec<u8>>,
    ) -> Result<Vec<RowTid>, SqlError> {
        if new_rows.is_empty() {
            return Ok(Vec::new());
        }
        let (mut blkno, mut cur) = if meta.nblocks == 0 {
            (
                0u32,
                HeapPage {
                    rows: Vec::new(),
                    btree_synced: true,
                },
            )
        } else {
            let tail_blk = meta.nblocks - 1;
            let mut hp = self
                .load_heap_page_overlay(db, branch, meta.rel_id, tail_blk, base_lsn, Some(staged))
                .await?;
            hp.btree_synced = true;
            (tail_blk, hp)
        };

        let mut tids = Vec::with_capacity(new_rows.len());
        for r in new_rows {
            let slot = cur.rows.len();
            cur.rows.push(r.clone());
            if encode_page(&cur).is_err() {
                let popped = cur.rows.pop().unwrap();
                if cur.rows.is_empty() {
                    return Err(SqlError::new(
                        "54000",
                        "row size exceeds 4 KiB heap page limit",
                    ));
                }
                stage_page(staged, PageId::new(meta.rel_id, blkno), &cur)?;
                blkno = blkno
                    .checked_add(1)
                    .ok_or_else(|| SqlError::new("54000", "table exceeded maximum block count"))?;
                cur = HeapPage {
                    rows: vec![popped],
                    btree_synced: true,
                };
                encode_page(&cur).map_err(|_| {
                    SqlError::new("54000", "row size exceeds 4 KiB heap page limit")
                })?;
                tids.push(RowTid::new(blkno, 0));
            } else {
                tids.push(RowTid::new(blkno, slot as u16));
            }
        }
        stage_page(staged, PageId::new(meta.rel_id, blkno), &cur)?;
        let new_nblocks = blkno + 1;
        if new_nblocks > meta.nblocks {
            meta.nblocks = new_nblocks;
        }
        Ok(tids)
    }

    /// Zero out every allocated 4 KiB page (`0..nblocks`) of a persisted B+Tree index relation
    /// so PageServer compaction reclaims dropped index storage cleanly.
    async fn zero_btree_rel_pages(
        &self,
        db: &DbName,
        branch: &BranchName,
        index_rel_id: u32,
        base_lsn: Lsn,
        staged: &mut BTreeMap<PageId, Vec<u8>>,
    ) {
        let mut ro = ComputeBTreeStoreRo {
            compute: self,
            db,
            branch,
            index_rel_id,
            lsn: base_lsn,
            overlay: Some(staged),
        };
        let nblocks = btree_read_meta(&mut ro)
            .await
            .ok()
            .flatten()
            .map_or(1, |m| m.nblocks.max(1));
        for blk in 0..nblocks {
            staged.insert(PageId::new(index_rel_id, blk), Vec::new());
        }
    }

    /// Zero out both heap pages and all persisted 4 KiB B+Tree index pages of a dropped table.
    async fn zero_table_and_index_pages(
        &self,
        db: &DbName,
        branch: &BranchName,
        meta: &TableMeta,
        base_lsn: Lsn,
        staged: &mut BTreeMap<PageId, Vec<u8>>,
    ) {
        zero_table_pages(staged, meta);
        if let Some(pk_rel) = meta.pk_index_rel_id {
            self.zero_btree_rel_pages(db, branch, pk_rel, base_lsn, staged)
                .await;
        }
        for idx in &meta.indexes {
            if let Some(idx_rel) = idx.index_rel_id {
                self.zero_btree_rel_pages(db, branch, idx_rel, base_lsn, staged)
                    .await;
            }
        }
    }

    /// Verify that a table's persisted 4 KiB B+Trees are synchronized with its heap pages.
    /// Returns `false` if an `N-1` (`526645c0`) primary wrote to the table during a mixed-version
    /// rollback (detected deterministically because `N-1` omits `HeapPage.btree_synced`).
    async fn is_table_btree_synced(
        &self,
        db: &DbName,
        branch: &BranchName,
        meta: &TableMeta,
        index_rel_id: u32,
        lsn: Lsn,
        overlay: Option<&BTreeMap<PageId, Vec<u8>>>,
    ) -> Result<bool, SqlError> {
        let mut ro = ComputeBTreeStoreRo {
            compute: self,
            db,
            branch,
            index_rel_id,
            lsn,
            overlay,
        };
        let Some(bt_meta) = btree_read_meta(&mut ro)
            .await
            .map_err(|e| SqlError::new("XX000", e.to_string()))?
        else {
            return Ok(false);
        };
        if meta.nblocks == 0 {
            return Ok(bt_meta.entry_count == 0);
        }
        if bt_meta.synced_nblocks != meta.nblocks {
            return Ok(false);
        }
        let tail = self
            .load_heap_page_overlay(db, branch, meta.rel_id, meta.nblocks - 1, lsn, overlay)
            .await?;
        Ok(tail.btree_synced)
    }

    /// Before performing incremental B+Tree DML on `meta`, verify the tail heap page wasn't
    /// rewritten by an `N-1` node; if it was, lazily rebuild all persisted 4 KiB B+Trees from
    /// heap blocks and stamp `btree_synced = true` so subsequent DML stays incremental!
    async fn ensure_table_btrees_synced(
        &self,
        db: &DbName,
        branch: &BranchName,
        base_lsn: Lsn,
        meta: &TableMeta,
        staged: &mut BTreeMap<PageId, Vec<u8>>,
    ) -> Result<(), SqlError> {
        let defs = table_persisted_btrees(meta);
        if defs.is_empty() {
            return Ok(());
        }
        let mut all_ok = true;
        for d in &defs {
            if !self
                .is_table_btree_synced(db, branch, meta, d.index_rel_id, base_lsn, Some(staged))
                .await?
            {
                all_ok = false;
                break;
            }
        }
        if all_ok {
            return Ok(());
        }
        let mut blocks = Vec::with_capacity(meta.nblocks as usize);
        for blkno in 0..meta.nblocks {
            let mut hp = self
                .load_heap_page_overlay(db, branch, meta.rel_id, blkno, base_lsn, Some(staged))
                .await?;
            if blkno + 1 == meta.nblocks && !hp.btree_synced {
                hp.btree_synced = true;
                stage_page(staged, PageId::new(meta.rel_id, blkno), &hp)?;
            }
            blocks.push(hp);
        }
        rebuild_all_table_btrees(meta, &blocks, staged)
    }

    /// Incrementally insert newly appended `(tid, row)` pairs into all persisted 4 KiB B+Trees.
    #[allow(clippy::too_many_arguments)]
    async fn apply_btree_inserts(
        &self,
        db: &DbName,
        branch: &BranchName,
        base_lsn: Lsn,
        meta: &TableMeta,
        rows: &[StoredRow],
        tids: &[RowTid],
        staged: &mut BTreeMap<PageId, Vec<u8>>,
    ) -> Result<(), SqlError> {
        let defs = table_persisted_btrees(meta);
        if defs.is_empty() || rows.is_empty() {
            return Ok(());
        }
        for def in &defs {
            let mut touched = false;
            let mut store = ComputeBTreeStoreMut {
                compute: self,
                db,
                branch,
                index_rel_id: def.index_rel_id,
                lsn: base_lsn,
                staged,
            };
            for (row, &tid) in rows.iter().zip(tids.iter()) {
                if let Some(key) = eval_btree_key(meta, row, def) {
                    btree_insert(&mut store, key, tid, meta.nblocks)
                        .await
                        .map_err(|e| SqlError::new("54000", e.to_string()))?;
                    touched = true;
                }
            }
            if !touched
                && let Ok(Some(mut m)) = btree_read_meta(&mut store).await
                && m.synced_nblocks != meta.nblocks
            {
                m.synced_nblocks = meta.nblocks;
                let bytes =
                    encode_btree_page(&m).map_err(|e| SqlError::new("54000", e.to_string()))?;
                store.write_page(0, bytes);
            }
        }
        Ok(())
    }

    /// Incrementally patch persisted 4 KiB B+Trees for a batch of updated rows with HOT-style
    /// optimization: if a row stayed at the same `RowTid` and its index key + partial predicate
    /// did not change, that index is completely skipped (0 B+Tree reads, 0 WAL pages)!
    async fn apply_btree_updates(
        &self,
        db: &DbName,
        branch: &BranchName,
        base_lsn: Lsn,
        meta: &TableMeta,
        changes: &[(RowTid, RowTid, StoredRow, StoredRow)],
        staged: &mut BTreeMap<PageId, Vec<u8>>,
    ) -> Result<(), SqlError> {
        let defs = table_persisted_btrees(meta);
        if defs.is_empty() || changes.is_empty() {
            return Ok(());
        }
        for def in &defs {
            let mut to_remove: Vec<(Vec<IndexVal>, RowTid)> = Vec::new();
            let mut to_insert: Vec<(Vec<IndexVal>, RowTid)> = Vec::new();
            for (old_tid, new_tid, old_row, new_row) in changes {
                let old_key = eval_btree_key(meta, old_row, def);
                let new_key = eval_btree_key(meta, new_row, def);
                if old_tid == new_tid && old_key == new_key {
                    self.btree_hot_skips.fetch_add(1, Ordering::Relaxed);
                    continue;
                }
                if let Some(ok) = old_key {
                    to_remove.push((ok, *old_tid));
                }
                if let Some(nk) = new_key {
                    to_insert.push((nk, *new_tid));
                }
            }
            if to_remove.is_empty() && to_insert.is_empty() {
                // Still sync `synced_nblocks` if an overflow update grew `meta.nblocks`.
                let mut ro = ComputeBTreeStoreRo {
                    compute: self,
                    db,
                    branch,
                    index_rel_id: def.index_rel_id,
                    lsn: base_lsn,
                    overlay: Some(staged),
                };
                if let Ok(Some(mut m)) = btree_read_meta(&mut ro).await
                    && m.synced_nblocks != meta.nblocks
                {
                    m.synced_nblocks = meta.nblocks;
                    let bytes =
                        encode_btree_page(&m).map_err(|e| SqlError::new("54000", e.to_string()))?;
                    staged.insert(PageId::new(def.index_rel_id, 0), bytes);
                }
                continue;
            }
            let mut store = ComputeBTreeStoreMut {
                compute: self,
                db,
                branch,
                index_rel_id: def.index_rel_id,
                lsn: base_lsn,
                staged,
            };
            // Remove all old keys first, then insert all new keys (supports cross-row key swaps!).
            for (k, tid) in to_remove {
                btree_remove(&mut store, &k, tid, meta.nblocks)
                    .await
                    .map_err(|e| SqlError::new("54000", e.to_string()))?;
            }
            for (k, tid) in to_insert {
                btree_insert(&mut store, k, tid, meta.nblocks)
                    .await
                    .map_err(|e| SqlError::new("54000", e.to_string()))?;
            }
        }
        Ok(())
    }

    /// Incrementally patch persisted 4 KiB B+Trees when a single heap block `blkno` was modified
    /// in-place (e.g. `DELETE` or overflow removal shifting surviving slots on that single block).
    #[allow(clippy::too_many_arguments)]
    async fn apply_btree_block_rewrite(
        &self,
        db: &DbName,
        branch: &BranchName,
        base_lsn: Lsn,
        meta: &TableMeta,
        blkno: u32,
        old_rows: &[StoredRow],
        new_rows: &[StoredRow],
        staged: &mut BTreeMap<PageId, Vec<u8>>,
    ) -> Result<(), SqlError> {
        let defs = table_persisted_btrees(meta);
        if defs.is_empty() {
            return Ok(());
        }
        // Skip leading prefix of unchanged slots on `blkno` so deleting slot 15 of 16 touches 1 slot!
        let common_prefix = old_rows
            .iter()
            .zip(new_rows.iter())
            .take_while(|(a, b)| a == b)
            .count();
        for def in &defs {
            let mut touched = false;
            let mut store = ComputeBTreeStoreMut {
                compute: self,
                db,
                branch,
                index_rel_id: def.index_rel_id,
                lsn: base_lsn,
                staged,
            };
            for (slot, old_r) in old_rows.iter().enumerate().skip(common_prefix) {
                if let Some(k) = eval_btree_key(meta, old_r, def) {
                    btree_remove(
                        &mut store,
                        &k,
                        RowTid::new(blkno, slot as u16),
                        meta.nblocks,
                    )
                    .await
                    .map_err(|e| SqlError::new("54000", e.to_string()))?;
                    touched = true;
                }
            }
            for (slot, new_r) in new_rows.iter().enumerate().skip(common_prefix) {
                if let Some(k) = eval_btree_key(meta, new_r, def) {
                    btree_insert(&mut store, k, RowTid::new(blkno, slot as u16), meta.nblocks)
                        .await
                        .map_err(|e| SqlError::new("54000", e.to_string()))?;
                    touched = true;
                }
            }
            if !touched
                && let Ok(Some(mut m)) = btree_read_meta(&mut store).await
                && m.synced_nblocks != meta.nblocks
            {
                m.synced_nblocks = meta.nblocks;
                let bytes =
                    encode_btree_page(&m).map_err(|e| SqlError::new("54000", e.to_string()))?;
                store.write_page(0, bytes);
            }
        }
        Ok(())
    }

    /// Resolve an `IndexScanPlan` directly from persisted 4 KiB B+Tree pages (`O(height + K)` reads)
    /// without scanning the heap table! Returns `Ok(None)` if this index has no synced persisted
    /// B+Tree (e.g. legacy `N-1` table/index without `index_rel_id`), letting caller fall back cleanly.
    async fn try_exec_persisted_btree_plan_tids(
        &self,
        db: &DbName,
        branch: &BranchName,
        meta: &TableMeta,
        plan: &IndexScanPlan,
        lsn: Lsn,
        overlay: Option<&BTreeMap<PageId, Vec<u8>>>,
    ) -> Result<Option<Vec<RowTid>>, SqlError> {
        let (index_rel_id, prefix, low, high) = match plan {
            IndexScanPlan::UniqueEq {
                key_cols,
                key_tuple,
                ..
            } => {
                let rel_opt = if *key_cols == meta.effective_pk_cols() {
                    meta.pk_index_rel_id
                } else {
                    meta.indexes
                        .iter()
                        .find(|i| i.unique && i.predicate.is_none() && i.columns == *key_cols)
                        .and_then(|i| i.index_rel_id)
                };
                let Some(rel_id) = rel_opt else {
                    return Ok(None);
                };
                (
                    rel_id,
                    sql_tuple_to_index_key(key_tuple),
                    IndexBound::Unbounded,
                    IndexBound::Unbounded,
                )
            }
            IndexScanPlan::SecondaryRange {
                index_name,
                eq_prefix,
                low,
                high,
                ..
            } => {
                let Some(rel_id) = meta
                    .indexes
                    .iter()
                    .find(|i| &i.name == index_name)
                    .and_then(|i| i.index_rel_id)
                else {
                    return Ok(None);
                };
                (
                    rel_id,
                    sql_tuple_to_index_key(eq_prefix),
                    low.clone(),
                    high.clone(),
                )
            }
        };

        if !self
            .is_table_btree_synced(db, branch, meta, index_rel_id, lsn, overlay)
            .await?
        {
            return Ok(None);
        }

        let mut ro = ComputeBTreeStoreRo {
            compute: self,
            db,
            branch,
            index_rel_id,
            lsn,
            overlay,
        };
        let tids = if matches!(low, IndexBound::Unbounded) && matches!(high, IndexBound::Unbounded)
        {
            btree_point_lookup(&mut ro, &prefix)
                .await
                .map_err(|e| SqlError::new("XX000", e.to_string()))?
        } else {
            btree_range_scan(&mut ro, &prefix, &low, &high)
                .await
                .map_err(|e| SqlError::new("XX000", e.to_string()))?
        };
        self.btree_cold_scans.fetch_add(1, Ordering::Relaxed);
        Ok(Some(tids))
    }

    /// Fetch ONLY the specific heap blocks referenced by `tids` (zero full-table scan!).
    async fn fetch_rows_by_tids(
        &self,
        db: &DbName,
        branch: &BranchName,
        meta: &TableMeta,
        tids: &[RowTid],
        lsn: Lsn,
        overlay: Option<&BTreeMap<PageId, Vec<u8>>>,
    ) -> Result<Vec<StoredRow>, SqlError> {
        if tids.is_empty() {
            return Ok(Vec::new());
        }
        let mut loaded_blocks: BTreeMap<u32, HeapPage> = BTreeMap::new();
        for tid in tids {
            if let std::collections::btree_map::Entry::Vacant(e) = loaded_blocks.entry(tid.blkno) {
                let hp = self
                    .load_heap_page_overlay(db, branch, meta.rel_id, tid.blkno, lsn, overlay)
                    .await?;
                e.insert(hp);
            }
        }
        let mut out = Vec::with_capacity(tids.len());
        for tid in tids {
            if let Some(hp) = loaded_blocks.get(&tid.blkno)
                && let Some(row) = hp.rows.get(tid.slot as usize)
            {
                out.push(row.clone());
            }
        }
        Ok(out)
    }

    /// Execute an `IndexScanPlan` using warm `CachedTable` when present, otherwise cold 4 KiB
    /// paged B+Tree (`O(height + K)` pages!), falling back to `load_cached_table` only for legacy
    /// un-persisted indexes.
    async fn exec_index_plan_fast(
        &self,
        db: &DbName,
        branch: &BranchName,
        meta: &TableMeta,
        plan: IndexScanPlan,
        lsn: Lsn,
        overlay: Option<&BTreeMap<PageId, Vec<u8>>>,
    ) -> Result<Vec<StoredRow>, SqlError> {
        let has_table_overlay = overlay.is_some_and(|o| o.keys().any(|pid| pid.rel == meta.rel_id));
        if !has_table_overlay
            && let Some(warm) = self.try_get_warm_cached_table(db, branch, meta, lsn).await
        {
            return Ok(warm.exec_index_plan(&plan));
        }
        if let Some(tids) = self
            .try_exec_persisted_btree_plan_tids(db, branch, meta, &plan, lsn, overlay)
            .await?
        {
            return self
                .fetch_rows_by_tids(db, branch, meta, &tids, lsn, overlay)
                .await;
        }
        if !has_table_overlay {
            let cached = self.load_cached_table(db, branch, meta, lsn).await?;
            return Ok(cached.exec_index_plan(&plan));
        }
        // Fallback inside uncommitted tx on a legacy index without `index_rel_id`: load overlay rows.
        let flat = self
            .load_table_rows_flat(db, branch, meta, lsn, overlay)
            .await?;
        Ok(flat)
    }
}

struct ComputeBTreeStoreRo<'a> {
    compute: &'a NeonCompute,
    db: &'a DbName,
    branch: &'a BranchName,
    index_rel_id: u32,
    lsn: Lsn,
    overlay: Option<&'a BTreeMap<PageId, Vec<u8>>>,
}

impl BTreePageStore for ComputeBTreeStoreRo<'_> {
    fn read_page<'a>(&'a mut self, blkno: u32) -> BoxFuture<'a, io::Result<Vec<u8>>> {
        let pid = PageId::new(self.index_rel_id, blkno);
        if let Some(ov) = self.overlay
            && let Some(bytes) = ov.get(&pid)
        {
            let cloned = bytes.clone();
            return Box::pin(async move { Ok(cloned) });
        }
        let compute = self.compute;
        let db = self.db;
        let branch = self.branch;
        let lsn = self.lsn;
        Box::pin(async move { compute.read_page_cached(db, branch, pid, lsn).await })
    }

    fn write_page(&mut self, _blkno: u32, _bytes: Vec<u8>) {}
}

struct ComputeBTreeStoreMut<'a> {
    compute: &'a NeonCompute,
    db: &'a DbName,
    branch: &'a BranchName,
    index_rel_id: u32,
    lsn: Lsn,
    staged: &'a mut BTreeMap<PageId, Vec<u8>>,
}

impl BTreePageStore for ComputeBTreeStoreMut<'_> {
    fn read_page<'a>(&'a mut self, blkno: u32) -> BoxFuture<'a, io::Result<Vec<u8>>> {
        let pid = PageId::new(self.index_rel_id, blkno);
        if let Some(bytes) = self.staged.get(&pid) {
            let cloned = bytes.clone();
            return Box::pin(async move { Ok(cloned) });
        }
        let compute = self.compute;
        let db = self.db;
        let branch = self.branch;
        let lsn = self.lsn;
        Box::pin(async move { compute.read_page_cached(db, branch, pid, lsn).await })
    }

    fn write_page(&mut self, blkno: u32, bytes: Vec<u8>) {
        self.staged
            .insert(PageId::new(self.index_rel_id, blkno), bytes);
    }
}

struct StagedOnlyBTreeStore<'a> {
    index_rel_id: u32,
    staged: &'a mut BTreeMap<PageId, Vec<u8>>,
}

impl BTreePageStore for StagedOnlyBTreeStore<'_> {
    fn read_page<'a>(&'a mut self, blkno: u32) -> BoxFuture<'a, io::Result<Vec<u8>>> {
        let bytes = self
            .staged
            .get(&PageId::new(self.index_rel_id, blkno))
            .cloned()
            .unwrap_or_else(|| vec![0u8; PAGE_SIZE]);
        Box::pin(async move { Ok(bytes) })
    }

    fn write_page(&mut self, blkno: u32, bytes: Vec<u8>) {
        self.staged
            .insert(PageId::new(self.index_rel_id, blkno), bytes);
    }
}

struct PersistedBTreeDef {
    index_rel_id: u32,
    cols: Vec<String>,
    is_pk: bool,
    predicate: Option<ast::Expr>,
}

fn table_persisted_btrees(meta: &TableMeta) -> Vec<PersistedBTreeDef> {
    let mut out = Vec::new();
    let pk_cols = meta.effective_pk_cols();
    if let Some(pk_rel) = meta.pk_index_rel_id
        && !pk_cols.is_empty()
    {
        out.push(PersistedBTreeDef {
            index_rel_id: pk_rel,
            cols: pk_cols,
            is_pk: true,
            predicate: None,
        });
    }
    for idx in &meta.indexes {
        if let Some(rel_id) = idx.index_rel_id {
            let pred = idx
                .predicate
                .as_deref()
                .and_then(|s| parse_sql_expr(s).ok());
            if idx.predicate.is_some() && pred.is_none() {
                continue;
            }
            out.push(PersistedBTreeDef {
                index_rel_id: rel_id,
                cols: idx.columns.clone(),
                is_pk: false,
                predicate: pred,
            });
        }
    }
    out
}

fn eval_btree_key(
    meta: &TableMeta,
    row: &StoredRow,
    def: &PersistedBTreeDef,
) -> Option<Vec<IndexVal>> {
    if let Some(pe) = &def.predicate
        && !eval_row_predicate(meta, row, pe)
    {
        return None;
    }
    if def.is_pk {
        row_key_tuple(meta, row, &def.cols).map(|t| sql_tuple_to_index_key(&t))
    } else {
        let t = row_index_tuple(meta, row, &def.cols);
        Some(sql_tuple_to_index_key(&t))
    }
}

fn rebuild_single_btree_from_blocks(
    meta: &TableMeta,
    def: &PersistedBTreeDef,
    blocks: &[HeapPage],
    staged: &mut BTreeMap<PageId, Vec<u8>>,
) -> Result<(), SqlError> {
    let mut entries: Vec<BTreeEntryKey> = Vec::new();
    for (bidx, hp) in blocks.iter().enumerate() {
        for (slot, row) in hp.rows.iter().enumerate() {
            if let Some(key) = eval_btree_key(meta, row, def) {
                entries.push((key, RowTid::new(bidx as u32, slot as u16)));
            }
        }
    }
    let mut store = StagedOnlyBTreeStore {
        index_rel_id: def.index_rel_id,
        staged,
    };
    btree_bulk_build(&mut store, entries, meta.nblocks)
        .map_err(|e| SqlError::new("54000", e.to_string()))?;
    Ok(())
}

fn rebuild_all_table_btrees(
    meta: &TableMeta,
    blocks: &[HeapPage],
    staged: &mut BTreeMap<PageId, Vec<u8>>,
) -> Result<(), SqlError> {
    for def in &table_persisted_btrees(meta) {
        rebuild_single_btree_from_blocks(meta, def, blocks, staged)?;
    }
    Ok(())
}

fn reset_all_table_btrees_empty(
    meta: &TableMeta,
    staged: &mut BTreeMap<PageId, Vec<u8>>,
) -> Result<(), SqlError> {
    for def in &table_persisted_btrees(meta) {
        let mut store = StagedOnlyBTreeStore {
            index_rel_id: def.index_rel_id,
            staged,
        };
        btree_bulk_build(&mut store, Vec::new(), meta.nblocks)
            .map_err(|e| SqlError::new("54000", e.to_string()))?;
    }
    Ok(())
}

// ============================================================================
// DDL / DML & Constraint Helpers
// ============================================================================

fn fk_action_from_ast(action: Option<ast::ReferentialAction>) -> FkAction {
    match action {
        Some(ast::ReferentialAction::Cascade) => FkAction::Cascade,
        Some(ast::ReferentialAction::SetNull) => FkAction::SetNull,
        _ => FkAction::NoAction,
    }
}

#[allow(clippy::too_many_arguments)]
fn parse_column_def(
    cdef: &ColumnDef,
    col_defaults: &mut BTreeMap<String, String>,
    col_generated: &mut BTreeMap<String, String>,
    not_null_cols: &mut BTreeSet<String>,
    primary_key_cols: &mut Vec<String>,
    unique_constraints: &mut Vec<Vec<String>>,
    check_constraints: &mut Vec<String>,
    foreign_keys: &mut Vec<ForeignKeyMeta>,
) -> (String, SqlType, bool) {
    let cname = ident_lower(&cdef.name);
    let dt_str = cdef.data_type.to_string().to_ascii_lowercase();
    let is_serial = matches!(
        dt_str.as_str(),
        "serial" | "bigserial" | "smallserial" | "serial4" | "serial8" | "serial2"
    );
    let ctype = SqlType::from_ast(&cdef.data_type);

    for opt_def in &cdef.options {
        match &opt_def.option {
            ColumnOption::NotNull => {
                not_null_cols.insert(cname.clone());
            }
            ColumnOption::Default(expr) => {
                col_defaults.insert(cname.clone(), expr.to_string());
            }
            ColumnOption::Generated {
                generation_expr: Some(expr),
                ..
            } => {
                col_generated.insert(cname.clone(), expr.to_string());
            }
            ColumnOption::PrimaryKey(_) => {
                not_null_cols.insert(cname.clone());
                if !primary_key_cols.contains(&cname) {
                    primary_key_cols.push(cname.clone());
                }
            }
            ColumnOption::Unique(_) => {
                unique_constraints.push(vec![cname.clone()]);
            }
            ColumnOption::Check(chk) => {
                check_constraints.push(chk.expr.to_string());
            }
            ColumnOption::ForeignKey(fk) => {
                let cols = if fk.columns.is_empty() {
                    vec![cname.clone()]
                } else {
                    fk.columns.iter().map(ident_lower).collect()
                };
                let ref_cols = fk.referred_columns.iter().map(ident_lower).collect();
                foreign_keys.push(ForeignKeyMeta {
                    cols,
                    ref_table: obj_name_last(&fk.foreign_table),
                    ref_cols,
                    on_delete: fk_action_from_ast(fk.on_delete),
                });
            }
            _ => {}
        }
    }
    (cname, ctype, is_serial)
}

fn apply_table_constraint(
    tc: &TableConstraint,
    not_null_cols: &mut BTreeSet<String>,
    primary_key_cols: &mut Vec<String>,
    unique_constraints: &mut Vec<Vec<String>>,
    check_constraints: &mut Vec<String>,
    foreign_keys: &mut Vec<ForeignKeyMeta>,
) {
    match tc {
        TableConstraint::PrimaryKey(pk) => {
            let cols: Vec<String> = pk
                .columns
                .iter()
                .map(|c| {
                    c.column
                        .expr
                        .to_string()
                        .trim_matches('"')
                        .to_ascii_lowercase()
                })
                .collect();
            for c in &cols {
                not_null_cols.insert(c.clone());
            }
            if !cols.is_empty() {
                *primary_key_cols = cols;
            }
        }
        TableConstraint::Unique(u) => {
            let cols: Vec<String> = u
                .columns
                .iter()
                .map(|c| {
                    c.column
                        .expr
                        .to_string()
                        .trim_matches('"')
                        .to_ascii_lowercase()
                })
                .collect();
            if !cols.is_empty() {
                unique_constraints.push(cols);
            }
        }
        TableConstraint::Check(chk) => {
            check_constraints.push(chk.expr.to_string());
        }
        TableConstraint::ForeignKey(fk) => {
            let cols: Vec<String> = fk.columns.iter().map(ident_lower).collect();
            let ref_cols: Vec<String> = fk.referred_columns.iter().map(ident_lower).collect();
            if !cols.is_empty() {
                foreign_keys.push(ForeignKeyMeta {
                    cols,
                    ref_table: obj_name_last(&fk.foreign_table),
                    ref_cols,
                    on_delete: fk_action_from_ast(fk.on_delete),
                });
            }
        }
        _ => {}
    }
}

fn materialize_generated_cols(
    ctx: &QueryContext<'_>,
    tbl_name: &str,
    meta: &TableMeta,
    row: &mut BTreeMap<String, Option<String>>,
) -> Result<(), SqlError> {
    if meta.col_generated.is_empty() {
        return Ok(());
    }
    let schema: Vec<(Option<String>, String)> = meta
        .columns
        .iter()
        .map(|c| (Some(tbl_name.to_string()), c.clone()))
        .collect();
    let vals = row_to_sql_vals(meta, row);
    let scope = RowScope::new(&schema, &vals, None);
    for (col, expr_sql) in &meta.col_generated {
        let stmts = parse_pg_sql(&format!("SELECT ({expr_sql})"))?;
        if let Some(Statement::Query(q)) = stmts.into_iter().next()
            && let ast::SetExpr::Select(sel) = q.body.as_ref()
            && let Some(SelectItem::UnnamedExpr(e)) = sel.projection.first()
        {
            let v = eval_expr(ctx, e, &scope)?.coerce(meta.col_type(col))?;
            row.insert(col.clone(), v.to_stored());
        }
    }
    Ok(())
}

fn finalize_row(
    ctx: &QueryContext<'_>,
    tbl_name: &str,
    meta: &TableMeta,
    row: &mut BTreeMap<String, Option<String>>,
) -> Result<(), SqlError> {
    materialize_generated_cols(ctx, tbl_name, meta, row)?;
    validate_row_constraints(ctx, tbl_name, meta, row)
}

fn eval_default_expr(ctx: &QueryContext<'_>, expr_sql: &str) -> Result<SqlVal, SqlError> {
    let stmts = parse_pg_sql(&format!("SELECT {expr_sql}"))?;
    if let Some(Statement::Query(q)) = stmts.into_iter().next() {
        let rel = eval_query(ctx, &q)?;
        return Ok(rel
            .rows
            .first()
            .and_then(|r| r.first())
            .cloned()
            .unwrap_or(SqlVal::Null));
    }
    Err(SqlError::syntax(format!(
        "invalid DEFAULT expression: {expr_sql}"
    )))
}

fn validate_row_constraints(
    ctx: &QueryContext<'_>,
    tbl_name: &str,
    meta: &TableMeta,
    row: &BTreeMap<String, Option<String>>,
) -> Result<(), SqlError> {
    // NOT NULL + PRIMARY KEY columns must not be NULL.
    for col in &meta.not_null_cols {
        if row.get(col).and_then(|v| v.as_ref()).is_none() {
            return Err(SqlError::not_null_violation(col));
        }
    }
    for col in meta.effective_pk_cols() {
        if row.get(&col).and_then(|v| v.as_ref()).is_none() {
            return Err(SqlError::not_null_violation(&col));
        }
    }
    // CHECK constraints (SQL semantics: NULL passes CHECK, only FALSE fails!).
    if !meta.check_constraints.is_empty() {
        let schema: Vec<(Option<String>, String)> = meta
            .columns
            .iter()
            .map(|c| (Some(tbl_name.to_string()), c.clone()))
            .collect();
        let vals = row_to_sql_vals(meta, row);
        let scope = RowScope::new(&schema, &vals, None);
        for chk_sql in &meta.check_constraints {
            let stmts = parse_pg_sql(&format!("SELECT ({chk_sql})"))?;
            if let Some(Statement::Query(q)) = stmts.into_iter().next()
                && let ast::SetExpr::Select(sel) = q.body.as_ref()
                && let Some(SelectItem::UnnamedExpr(e)) = sel.projection.first()
            {
                let v = eval_expr(ctx, e, &scope)?;
                if v.as_bool() == Some(false) {
                    return Err(SqlError::check_violation(tbl_name, chk_sql));
                }
            }
        }
    }
    Ok(())
}

fn row_index_tuple(
    meta: &TableMeta,
    row: &BTreeMap<String, Option<String>>,
    cols: &[String],
) -> Vec<SqlVal> {
    cols.iter()
        .map(|c| SqlVal::from_stored(row.get(c).and_then(|v| v.as_deref()), meta.col_type(c)))
        .collect()
}

fn row_key_tuple(
    meta: &TableMeta,
    row: &BTreeMap<String, Option<String>>,
    cols: &[String],
) -> Option<Vec<SqlVal>> {
    let mut tuple = Vec::with_capacity(cols.len());
    for c in cols {
        let val = SqlVal::from_stored(row.get(c).and_then(|v| v.as_deref()), meta.col_type(c));
        // Per SQL standard, NULLs are distinct in UNIQUE indexes (so any NULL skips conflict).
        if val.is_null() {
            return None;
        }
        tuple.push(val);
    }
    Some(tuple)
}

struct UniqueKeySet {
    name: String,
    cols: Vec<String>,
    predicate: Option<ast::Expr>,
    map: BTreeMap<Vec<SqlVal>, usize>,
}

/// In-memory O(log N) PK & UNIQUE (including partial UNIQUE) constraint index built once per
/// `INSERT` statement so bulk inserts & `ON CONFLICT` upserts run in O(N log N) instead of O(N^2).
struct UniqueKeyIndex {
    sets: Vec<UniqueKeySet>,
}

impl UniqueKeyIndex {
    fn build(tbl_name: &str, meta: &TableMeta, rows: &[BTreeMap<String, Option<String>>]) -> Self {
        let mut sets = Vec::new();
        for (suffix, cols) in meta.all_unique_key_sets() {
            let mut map = BTreeMap::new();
            for (idx, row) in rows.iter().enumerate() {
                if let Some(key) = row_key_tuple(meta, row, &cols) {
                    map.insert(key, idx);
                }
            }
            sets.push(UniqueKeySet {
                name: format!("{tbl_name}_{suffix}"),
                cols,
                predicate: None,
                map,
            });
        }
        for idx_meta in &meta.indexes {
            if !idx_meta.unique || idx_meta.predicate.is_none() {
                continue;
            }
            let Ok(pred) = parse_sql_expr(idx_meta.predicate.as_deref().unwrap()) else {
                continue;
            };
            let mut map = BTreeMap::new();
            for (idx, row) in rows.iter().enumerate() {
                if eval_row_predicate(meta, row, &pred)
                    && let Some(key) = row_key_tuple(meta, row, &idx_meta.columns)
                {
                    map.insert(key, idx);
                }
            }
            sets.push(UniqueKeySet {
                name: idx_meta.name.clone(),
                cols: idx_meta.columns.clone(),
                predicate: Some(pred),
                map,
            });
        }
        Self { sets }
    }

    fn find_conflict(
        &self,
        meta: &TableMeta,
        candidate: &BTreeMap<String, Option<String>>,
        skip_idx: Option<usize>,
    ) -> Option<(usize, String, Vec<String>)> {
        for s in &self.sets {
            if let Some(pred) = &s.predicate
                && !eval_row_predicate(meta, candidate, pred)
            {
                continue;
            }
            let Some(cand_key) = row_key_tuple(meta, candidate, &s.cols) else {
                continue;
            };
            if let Some(&idx) = s.map.get(&cand_key)
                && skip_idx != Some(idx)
            {
                return Some((idx, s.name.clone(), s.cols.clone()));
            }
        }
        None
    }

    fn insert_row(&mut self, meta: &TableMeta, idx: usize, row: &BTreeMap<String, Option<String>>) {
        for s in &mut self.sets {
            if let Some(pred) = &s.predicate
                && !eval_row_predicate(meta, row, pred)
            {
                continue;
            }
            if let Some(key) = row_key_tuple(meta, row, &s.cols) {
                s.map.insert(key, idx);
            }
        }
    }

    fn replace_row(
        &mut self,
        meta: &TableMeta,
        idx: usize,
        old_row: &BTreeMap<String, Option<String>>,
        new_row: &BTreeMap<String, Option<String>>,
    ) {
        for s in &mut self.sets {
            let old_in = s
                .predicate
                .as_ref()
                .is_none_or(|p| eval_row_predicate(meta, old_row, p));
            if old_in
                && let Some(old_k) = row_key_tuple(meta, old_row, &s.cols)
                && s.map.get(&old_k) == Some(&idx)
            {
                s.map.remove(&old_k);
            }
            let new_in = s
                .predicate
                .as_ref()
                .is_none_or(|p| eval_row_predicate(meta, new_row, p));
            if new_in && let Some(new_k) = row_key_tuple(meta, new_row, &s.cols) {
                s.map.insert(new_k, idx);
            }
        }
    }
}

fn validate_table_uniqueness(
    tbl_name: &str,
    meta: &TableMeta,
    rows: &[BTreeMap<String, Option<String>>],
) -> Result<(), SqlError> {
    for (suffix, cols) in meta.all_unique_key_sets() {
        let mut seen: BTreeSet<Vec<SqlVal>> = BTreeSet::new();
        for row in rows {
            if let Some(key) = row_key_tuple(meta, row, &cols)
                && !seen.insert(key)
            {
                return Err(SqlError::unique_violation(&format!("{tbl_name}_{suffix}")));
            }
        }
    }
    for idx_meta in &meta.indexes {
        if !idx_meta.unique || idx_meta.predicate.is_none() {
            continue;
        }
        let Ok(pred) = parse_sql_expr(idx_meta.predicate.as_deref().unwrap()) else {
            continue;
        };
        let mut seen: BTreeSet<Vec<SqlVal>> = BTreeSet::new();
        for row in rows {
            if eval_row_predicate(meta, row, &pred)
                && let Some(key) = row_key_tuple(meta, row, &idx_meta.columns)
                && !seen.insert(key)
            {
                return Err(SqlError::unique_violation(&idx_meta.name));
            }
        }
    }
    Ok(())
}

fn build_conflict_schema(tbl_name: &str, meta: &TableMeta) -> Vec<(Option<String>, String)> {
    let mut schema = Vec::with_capacity(meta.columns.len() * 2);
    for c in &meta.columns {
        schema.push((Some(tbl_name.to_string()), c.clone()));
    }
    for c in &meta.columns {
        schema.push((Some("excluded".to_string()), c.clone()));
    }
    schema
}

fn build_conflict_vals(
    meta: &TableMeta,
    existing: &BTreeMap<String, Option<String>>,
    excluded: &BTreeMap<String, Option<String>>,
) -> Vec<SqlVal> {
    let mut vals = row_to_sql_vals(meta, existing);
    vals.extend(row_to_sql_vals(meta, excluded));
    vals
}

fn row_to_sql_vals(meta: &TableMeta, row: &BTreeMap<String, Option<String>>) -> Vec<SqlVal> {
    meta.columns
        .iter()
        .enumerate()
        .map(|(i, c)| {
            let ty = meta.col_types.get(i).copied().unwrap_or(SqlType::Text);
            SqlVal::from_stored(row.get(c).and_then(|v| v.as_deref()), ty)
        })
        .collect()
}

fn assignment_col(target: &AssignmentTarget) -> Result<String, SqlError> {
    match target {
        AssignmentTarget::ColumnName(n) => Ok(obj_name_last(n)),
        AssignmentTarget::Tuple(_) => Err(SqlError::feature_not_supported(
            "tuple assignment target in SET",
        )),
    }
}

fn extract_target_table(twj: &TableWithJoins) -> Result<(String, Option<String>), SqlError> {
    match &twj.relation {
        TableFactor::Table { name, alias, .. } => Ok((
            obj_name_last(name),
            alias.as_ref().map(|a| ident_lower(&a.name)),
        )),
        other => Err(SqlError::feature_not_supported(format!(
            "unsupported DML target table: {other}"
        ))),
    }
}

fn eval_table_list(
    ctx: &QueryContext<'_>,
    tables: &[TableWithJoins],
) -> Result<Relation, SqlError> {
    let dummy_select = ast::Select {
        select_token: ast::helpers::attached_token::AttachedToken::empty(),
        optimizer_hints: Vec::new(),
        distinct: None,
        select_modifiers: None,
        top: None,
        top_before_distinct: false,
        projection: vec![SelectItem::Wildcard(
            ast::WildcardAdditionalOptions::default(),
        )],
        exclude: None,
        into: None,
        from: tables.to_vec(),
        lateral_views: Vec::new(),
        prewhere: None,
        selection: None,
        group_by: ast::GroupByExpr::Expressions(Vec::new(), Vec::new()),
        cluster_by: Vec::new(),
        distribute_by: Vec::new(),
        sort_by: Vec::new(),
        having: None,
        named_window: Vec::new(),
        qualify: None,
        window_before_qualify: false,
        value_table_mode: None,
        connect_by: Vec::new(),
        flavor: ast::SelectFlavor::Standard,
    };
    let q = Query {
        with: None,
        body: Box::new(ast::SetExpr::Select(Box::new(dummy_select))),
        order_by: None,
        limit_clause: None,
        fetch: None,
        locks: Vec::new(),
        for_clause: None,
        settings: None,
        format_clause: None,
        pipe_operators: Vec::new(),
    };
    eval_query(ctx, &q)
}

type ScopePair = (Vec<(Option<String>, String)>, Vec<SqlVal>);
type ReturningRows = (Vec<String>, Vec<Vec<Option<String>>>);

fn project_returning_items(
    ctx: &QueryContext<'_>,
    tbl_name: &str,
    meta: &TableMeta,
    returning: Option<&[SelectItem]>,
    rows: &[(BTreeMap<String, Option<String>>, i64)],
) -> Result<ReturningRows, SqlError> {
    let Some(items) = returning else {
        return Ok((Vec::new(), Vec::new()));
    };
    let mut schema: Vec<(Option<String>, String)> = meta
        .columns
        .iter()
        .map(|c| (Some(tbl_name.to_string()), c.clone()))
        .collect();
    schema.push((Some(tbl_name.to_string()), "xmax".to_string()));
    schema.push((Some(tbl_name.to_string()), "xmin".to_string()));

    let mut out_cols = Vec::new();
    enum RetItem<'a> {
        ColIdx(usize),
        Expr(&'a ast::Expr),
    }
    let mut plan = Vec::new();
    for item in items {
        match item {
            SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _) => {
                for (i, c) in meta.columns.iter().enumerate() {
                    out_cols.push(c.clone());
                    plan.push(RetItem::ColIdx(i));
                }
            }
            SelectItem::UnnamedExpr(e) => {
                out_cols.push(default_expr_name(e));
                plan.push(RetItem::Expr(e));
            }
            SelectItem::ExprWithAlias { expr, alias } => {
                out_cols.push(ident_lower(alias));
                plan.push(RetItem::Expr(expr));
            }
            SelectItem::ExprWithAliases { expr, aliases } => {
                let cname = aliases
                    .first()
                    .map(ident_lower)
                    .unwrap_or_else(|| default_expr_name(expr));
                out_cols.push(cname);
                plan.push(RetItem::Expr(expr));
            }
        }
    }

    let mut out_rows = Vec::with_capacity(rows.len());
    for (r, xmax) in rows {
        let mut vals = row_to_sql_vals(meta, r);
        vals.push(SqlVal::Int(*xmax));
        vals.push(SqlVal::Int(1));
        let scope = RowScope::new(&schema, &vals, None);
        let mut out_row = Vec::with_capacity(plan.len());
        for p in &plan {
            match p {
                RetItem::ColIdx(i) => out_row.push(vals[*i].to_pg_text()),
                RetItem::Expr(e) => out_row.push(eval_expr(ctx, e, &scope)?.to_pg_text()),
            }
        }
        out_rows.push(out_row);
    }
    Ok((out_cols, out_rows))
}

fn infer_col_type(rows: &[Vec<SqlVal>], col_idx: usize) -> SqlType {
    for r in rows {
        match r.get(col_idx) {
            Some(SqlVal::Int(_)) => return SqlType::BigInt,
            Some(SqlVal::Float(_)) => return SqlType::Float,
            Some(SqlVal::Bool(_)) => return SqlType::Bool,
            Some(SqlVal::Text(_)) => return SqlType::Text,
            _ => continue,
        }
    }
    SqlType::Text
}

/// Pack `rows` into 4 KiB `HeapPage`s starting at block 0, clearing any trailing old blocks,
/// and rebuild all persisted 4 KiB B+Trees for `meta` from the written blocks.
fn write_table_rows_to_staged(
    meta: &mut TableMeta,
    rows: &[BTreeMap<String, Option<String>>],
    staged: &mut BTreeMap<PageId, Vec<u8>>,
) -> Result<(), SqlError> {
    let old_nblocks = meta.nblocks;
    let mut blocks: Vec<HeapPage> = Vec::new();
    let mut cur = HeapPage {
        rows: Vec::new(),
        btree_synced: true,
    };

    for r in rows {
        cur.rows.push(r.clone());
        if encode_page(&cur).is_err() {
            let popped = cur.rows.pop().unwrap();
            if cur.rows.is_empty() {
                return Err(SqlError::new(
                    "54000",
                    "row size exceeds 4 KiB heap page limit",
                ));
            }
            blocks.push(cur);
            cur = HeapPage {
                rows: vec![popped],
                btree_synced: true,
            };
            encode_page(&cur)
                .map_err(|_| SqlError::new("54000", "row size exceeds 4 KiB heap page limit"))?;
        }
    }
    blocks.push(cur);

    let new_nblocks = blocks.len() as u32;
    meta.nblocks = new_nblocks;
    for (blkno, hp) in blocks.iter().enumerate() {
        stage_page(staged, PageId::new(meta.rel_id, blkno as u32), hp)?;
    }
    // Zero out any freed trailing blocks so old rows never reappear.
    for blkno in new_nblocks..old_nblocks {
        stage_page(
            staged,
            PageId::new(meta.rel_id, blkno),
            &HeapPage::default(),
        )?;
    }
    rebuild_all_table_btrees(meta, &blocks, staged)?;
    Ok(())
}

fn stage_page<T: Serialize>(
    staged: &mut BTreeMap<PageId, Vec<u8>>,
    page_id: PageId,
    val: &T,
) -> Result<(), SqlError> {
    let bytes = encode_page(val).map_err(|e| SqlError::new("54000", e.to_string()))?;
    staged.insert(page_id, bytes);
    Ok(())
}

/// Serialize `Catalog` across `PageId(0, 0..N)` so schemas with 30+ tables never hit the 4 KiB
/// single-page limit, while remaining 100% wire-compatible with single-page catalogs (`<= 4092` bytes).
fn extract_search_path_set(set_stmt: &ast::Set) -> Option<String> {
    if let ast::Set::SingleAssignment {
        variable, values, ..
    } = set_stmt
    {
        let vname = obj_name_last(variable);
        if vname == "search_path" {
            for expr in values {
                let raw = match expr {
                    ast::Expr::Identifier(id) => id.value.clone(),
                    ast::Expr::Value(v) => match &v.value {
                        ast::Value::SingleQuotedString(s) | ast::Value::DoubleQuotedString(s) => {
                            s.clone()
                        }
                        _ => continue,
                    },
                    _ => continue,
                };
                for part in raw.split(',') {
                    let clean = part
                        .trim()
                        .trim_matches('"')
                        .trim_matches('\'')
                        .to_ascii_lowercase();
                    if !clean.is_empty() && clean != "$user" {
                        return Some(clean);
                    }
                }
            }
        }
    }
    None
}

fn scope_catalog_view(raw: &Catalog, schema: &str) -> Catalog {
    let mut out = Catalog {
        next_rel_id: raw.next_rel_id,
        ..Catalog::default()
    };
    if schema.is_empty() || schema == "public" {
        for (k, v) in &raw.tables {
            if !k.contains('.') {
                out.tables.insert(k.clone(), v.clone());
            }
        }
        for (k, v) in &raw.views {
            if !k.contains('.') {
                out.views.insert(k.clone(), v.clone());
            }
        }
    } else {
        let prefix = format!("{schema}.");
        for (k, v) in &raw.tables {
            if let Some(rest) = k.strip_prefix(&prefix) {
                out.tables.insert(rest.to_string(), v.clone());
            }
        }
        for (k, v) in &raw.views {
            if let Some(rest) = k.strip_prefix(&prefix) {
                out.views.insert(rest.to_string(), v.clone());
            }
        }
    }
    out
}

fn merge_catalog_back(raw: &mut Catalog, scoped: &Catalog, schema: &str) {
    raw.next_rel_id = raw.next_rel_id.max(scoped.next_rel_id);
    if schema.is_empty() || schema == "public" {
        raw.tables.retain(|k, _| k.contains('.'));
        raw.views.retain(|k, _| k.contains('.'));
        for (k, v) in &scoped.tables {
            raw.tables.insert(k.clone(), v.clone());
        }
        for (k, v) in &scoped.views {
            raw.views.insert(k.clone(), v.clone());
        }
    } else {
        let prefix = format!("{schema}.");
        raw.tables.retain(|k, _| !k.starts_with(&prefix));
        raw.views.retain(|k, _| !k.starts_with(&prefix));
        for (k, v) in &scoped.tables {
            raw.tables.insert(format!("{prefix}{k}"), v.clone());
        }
        for (k, v) in &scoped.views {
            raw.views.insert(format!("{prefix}{k}"), v.clone());
        }
    }
}

fn stage_catalog(
    staged: &mut BTreeMap<PageId, Vec<u8>>,
    catalog: &Catalog,
) -> Result<(), SqlError> {
    let payload = serde_json::to_vec(catalog).map_err(|e| SqlError::new("XX000", e.to_string()))?;
    let total_len = u32::try_from(payload.len())
        .map_err(|_| SqlError::new("54000", "catalog exceeds maximum size"))?;

    let mut page0 = vec![0u8; PAGE_SIZE];
    page0[..4].copy_from_slice(&total_len.to_le_bytes());
    let first_take = payload.len().min(MAX_PAGE_PAYLOAD);
    page0[4..4 + first_take].copy_from_slice(&payload[..first_take]);
    staged.insert(CATALOG_PAGE, page0);

    let mut offset = first_take;
    let mut blkno = 1u32;
    while offset < payload.len() {
        let take = (payload.len() - offset).min(PAGE_SIZE);
        let mut page = vec![0u8; PAGE_SIZE];
        page[..take].copy_from_slice(&payload[offset..offset + take]);
        staged.insert(PageId::new(0, blkno), page);
        offset += take;
        blkno += 1;
    }
    Ok(())
}

// ============================================================================
// Page Serialization & Wire Framing Helpers
// ============================================================================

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
        col_oids: Vec::new(),
        rows: Vec::new(),
        command_tag: tag.to_string(),
        lsn,
    }
}

pub(crate) fn split_statements(s: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut in_single = false;
    let mut in_double = false;
    let mut in_line_comment = false;
    let mut chars = s.chars().peekable();
    while let Some(c) = chars.next() {
        if in_line_comment {
            cur.push(c);
            if c == '\n' {
                in_line_comment = false;
            }
            continue;
        }
        if !in_single && !in_double && c == '-' && chars.peek() == Some(&'-') {
            cur.push(c);
            cur.push(chars.next().unwrap());
            in_line_comment = true;
            continue;
        }
        match c {
            '\'' if !in_double => {
                cur.push(c);
                if in_single && chars.peek() == Some(&'\'') {
                    cur.push(chars.next().unwrap());
                } else {
                    in_single = !in_single;
                }
            }
            '"' if !in_single => {
                cur.push(c);
                in_double = !in_double;
            }
            ';' if !in_single && !in_double => {
                if !cur.trim().is_empty() {
                    out.push(cur.trim().to_string());
                }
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

fn zero_table_pages(staged: &mut BTreeMap<PageId, Vec<u8>>, meta: &TableMeta) {
    for blk in 0..meta.nblocks {
        staged.insert(PageId::new(meta.rel_id, blk), Vec::new());
    }
}

fn staged_to_wal_records(staged: BTreeMap<PageId, Vec<u8>>) -> Vec<WalRecord> {
    staged
        .into_iter()
        .map(|(page_id, mut data)| {
            // Trim trailing zero padding before WAL persistence (`PageServerCore` zero-pads
            // back to `PAGE_SIZE = 4096` on ingest, cutting Safekeeper WAL size ~10x!).
            let end = data.iter().rposition(|&b| b != 0).map_or(0, |i| i + 1);
            data.truncate(end);
            WalRecord::PageImage { page_id, data }
        })
        .collect()
}

/// Safely substitute `$1`, `$2`, ... placeholders outside single/double quoted strings using
/// typed `alakir_sdk::SqlParam` literals (prevents SQL injection on `Cmd::QueryDb`).
pub fn substitute_typed_sql_params(sql: &str, params: &[alakir_sdk::SqlParam]) -> String {
    if params.is_empty() {
        return sql.to_string();
    }
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len() + params.len() * 8);
    let mut i = 0;
    let mut in_single = false;
    let mut in_double = false;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\'' && !in_double {
            in_single = !in_single;
            out.push('\'');
            i += 1;
            continue;
        }
        if b == b'"' && !in_single {
            in_double = !in_double;
            out.push('"');
            i += 1;
            continue;
        }
        if !in_single
            && !in_double
            && b == b'$'
            && i + 1 < bytes.len()
            && bytes[i + 1].is_ascii_digit()
        {
            let start = i + 1;
            let mut end = start;
            while end < bytes.len() && bytes[end].is_ascii_digit() {
                end += 1;
            }
            if let Ok(idx) = sql[start..end].parse::<usize>()
                && idx >= 1
                && idx <= params.len()
            {
                match &params[idx - 1] {
                    alakir_sdk::SqlParam::Null => out.push_str("NULL"),
                    alakir_sdk::SqlParam::Bool(v) => {
                        out.push_str(if *v { "TRUE" } else { "FALSE" })
                    }
                    alakir_sdk::SqlParam::Int(n) => out.push_str(&n.to_string()),
                    alakir_sdk::SqlParam::Float(f) => {
                        if f.is_finite() {
                            let s = f.to_string();
                            out.push_str(&s);
                            if !s.contains('.') && !s.contains('e') && !s.contains('E') {
                                out.push_str(".0");
                            }
                        } else {
                            out.push_str("NULL");
                        }
                    }
                    alakir_sdk::SqlParam::Text(s) => {
                        out.push('\'');
                        out.push_str(&s.replace('\'', "''"));
                        out.push('\'');
                    }
                    alakir_sdk::SqlParam::Bytes(raw) => {
                        out.push_str("'\\x");
                        for byte in raw {
                            out.push_str(&format!("{byte:02x}"));
                        }
                        out.push('\'');
                    }
                }
                i = end;
                continue;
            }
        }
        let ch = sql[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

pub use crate::neon_pgwire::spawn_pgwire_server;
