//! Stateless page-cached Compute Engine + PostgreSQL v3 Wire Protocol (`pgwire`) server
//! for Managed Postgres Level 2 (Mini-Neon).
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
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use alakir_core::safekeeper::{CommittedWalEntry, Lsn, PAGE_SIZE, PageId, WalEntry, WalRecord};
use alakir_core::types::{BranchName, DbName};
use serde::{Deserialize, Serialize};
use sqlparser::ast::{
    self, AlterTableOperation, AssignmentTarget, ColumnDef, ColumnOption, ConflictTarget,
    CreateTable, Delete, FromTable, Insert, ObjectName, ObjectType, OnConflictAction, OnInsert,
    Query, RenameTableNameKind, SelectItem, Statement, TableConstraint, TableFactor, TableObject,
    TableWithJoins, Update, UpdateTableFromKind,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, watch};

use crate::neon_sql::{
    Catalog, HeapPage, QueryContext, Relation, RowScope, SqlError, SqlType, SqlVal, TableMeta,
    default_expr_name, eval_expr, eval_query, eval_with_ctes, extract_at_lsn, ident_lower,
    obj_name_last, parse_pg_sql,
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

/// Stateless page-cached SQL compute engine backed strictly by `GetPage@LSN` + `AppendWal`.
pub struct NeonCompute {
    backend: Arc<dyn NeonComputeBackend>,
    next_tx_id: AtomicU64,
    /// Per-compute write serialization lock so concurrent commits serialize cleanly.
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
            .map_err(|e| SqlError::new("XX000", e.to_string()))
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

    async fn load_all_table_rows(
        &self,
        db: &DbName,
        branch: &BranchName,
        catalog: &Catalog,
        lsn: Lsn,
        overlay: Option<&BTreeMap<PageId, Vec<u8>>>,
    ) -> Result<BTreeMap<String, Vec<BTreeMap<String, Option<String>>>>, SqlError> {
        let mut all = BTreeMap::new();
        for (name, meta) in &catalog.tables {
            let mut rows = Vec::new();
            for blkno in 0..meta.nblocks {
                let hp = self
                    .load_heap_page_overlay(db, branch, meta.rel_id, blkno, lsn, overlay)
                    .await?;
                rows.extend(hp.rows);
            }
            all.insert(name.clone(), rows);
        }
        Ok(all)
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

    /// Infer PostgreSQL parameter type OIDs (`ParameterDescription`) for `$1..$N` placeholders
    /// from the parsed SQL AST + `Catalog` so strongly-typed drivers like Go `pgx/v5` encode
    /// `int64`, `bool`, `float64`, `time.Time`, `[]string`, `[]int64`, and `jsonb` natively.
    pub async fn infer_param_oids(
        &self,
        db: &DbName,
        branch: &BranchName,
        raw_sql: &str,
        nparams: usize,
        session: &NeonSession,
    ) -> Vec<u32> {
        let mut oids = vec![0u32; nparams];
        if nparams == 0 {
            return oids;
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
            infer_stmt_param_oids(&catalog, stmt, &mut oids);
        }
        for oid in &mut oids {
            if *oid == 0 {
                *oid = 25; // fallback TEXTOID
            }
        }
        oids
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

        match stmt {
            Statement::ShowVariable { variable } => {
                let var = variable.iter().map(ident_lower).collect::<Vec<_>>().join("_");
                Some((vec![if var.is_empty() { "show".into() } else { var }], vec![25]))
            }
            Statement::ShowTables { .. } => Some((vec!["table_name".into()], vec![25])),
            Statement::Explain { .. } => Some((vec!["QUERY PLAN".into()], vec![25])),
            Statement::Query(q) => {
                if let ast::SetExpr::Update(Statement::Update(u)) = q.body.as_ref() {
                    return describe_returning(&catalog, &u.table, u.returning.as_deref());
                }
                if let ast::SetExpr::Insert(Statement::Insert(ins)) = q.body.as_ref() {
                    if let TableObject::TableName(n) = &ins.table {
                        return describe_returning_tbl(
                            &catalog,
                            &obj_name_last(n),
                            ins.returning.as_deref(),
                        );
                    }
                    return None;
                }
                if let ast::SetExpr::Delete(Statement::Delete(del)) = q.body.as_ref() {
                    let from_tables = match &del.from {
                        FromTable::WithFromKeyword(t) | FromTable::WithoutKeyword(t) => t,
                    };
                    if let Some(ft) = from_tables.first() {
                        return describe_returning(&catalog, ft, del.returning.as_deref());
                    }
                    return None;
                }
                describe_query(&catalog, q)
            }
            Statement::Insert(ins) => {
                if let TableObject::TableName(n) = &ins.table {
                    describe_returning_tbl(&catalog, &obj_name_last(n), ins.returning.as_deref())
                } else {
                    None
                }
            }
            Statement::Update(u) => describe_returning(&catalog, &u.table, u.returning.as_deref()),
            Statement::Delete(del) => {
                let from_tables = match &del.from {
                    FromTable::WithFromKeyword(t) | FromTable::WithoutKeyword(t) => t,
                };
                from_tables
                    .first()
                    .and_then(|ft| describe_returning(&catalog, ft, del.returning.as_deref()))
            }
            _ => None,
        }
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
        if upper_clean == "ABORT" || upper_clean == "ABORT TRANSACTION" || upper_clean == "ABORT WORK"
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
            Statement::LockTables { .. } => {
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
                    "server_version" => "15.0 (Alakir Mini-Neon Level 2)",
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
                let (lsn, overlay) = self.read_snapshot(db, branch, explicit_lsn, session).await?;
                let raw_catalog = self
                    .load_catalog_overlay(db, branch, lsn, overlay)
                    .await?;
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
                let lsn = match &session.tx {
                    Some(tx) => tx.snapshot_lsn,
                    None => self.backend.committed_lsn(db, branch).await.unwrap_or(0),
                };
                Ok(QueryResult {
                    columns: vec!["QUERY PLAN".into()],
                    col_oids: vec![25],
                    rows: vec![vec![Some(format!("NeonPageScan ({statement})"))]],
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
        let records: Vec<WalRecord> = tx
            .dirty_pages
            .into_iter()
            .map(|(page_id, data)| WalRecord::PageImage { page_id, data })
            .collect();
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
        let (read_lsn, overlay) = self.read_snapshot(db, branch, explicit_lsn, session).await?;
        let raw_catalog = self
            .load_catalog_overlay(db, branch, read_lsn, overlay)
            .await?;
        let catalog = scope_catalog_view(&raw_catalog, &session.search_path);
        let table_rows = self
            .load_all_table_rows(db, branch, &catalog, read_lsn, overlay)
            .await?;
        let ctx = QueryContext {
            db_name: &db.0,
            branch_name: &branch.0,
            lsn: read_lsn,
            catalog: &catalog,
            table_rows,
            ctes: BTreeMap::new(),
        };
        let rel = eval_query(&ctx, query)?;
        let cols = rel.column_names();
        let col_oids = rel.infer_pg_oids(&catalog);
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
                .apply_write_scoped(db, branch, &stmt, &search_path, tx.snapshot_lsn, &mut staged)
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
                let mut res = self
                    .apply_write_scoped(db, branch, &stmt, &search_path, base_lsn, &mut staged)
                    .await?;
                if staged.is_empty() {
                    res.lsn = base_lsn;
                    return Ok(res);
                }
                let records: Vec<WalRecord> = staged
                    .into_iter()
                    .map(|(page_id, data)| WalRecord::PageImage { page_id, data })
                    .collect();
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
                self.apply_drop(db, branch, *object_type, *if_exists, names, base_lsn, staged)
                    .await
            }
            Statement::Truncate(tr) => {
                self.apply_truncate(db, branch, tr, base_lsn, staged).await
            }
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
            Statement::CreateIndex(_) => Ok(ok_tag("CREATE INDEX", base_lsn)),
            Statement::Insert(ins) => {
                self.apply_insert(db, branch, ins, base_lsn, staged).await
            }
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
            Statement::Delete(del) => {
                self.apply_delete(db, branch, del, base_lsn, staged).await
            }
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
            let table_rows = self
                .load_all_table_rows(db, branch, &catalog, base_lsn, Some(staged))
                .await?;
            let ctx = QueryContext {
                db_name: &db.0,
                branch_name: &branch.0,
                lsn: base_lsn,
                catalog: &catalog,
                table_rows,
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
                unique_constraints: Vec::new(),
                check_constraints: Vec::new(),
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

        for cdef in &ct.columns {
            let (cname, ctype, is_serial) = parse_column_def(
                cdef,
                &mut col_defaults,
                &mut col_generated,
                &mut not_null_cols,
                &mut primary_key_cols,
                &mut unique_constraints,
                &mut check_constraints,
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
            );
        }

        let primary_key = if primary_key_cols.len() == 1 {
            Some(primary_key_cols[0].clone())
        } else {
            None
        };

        let rel_id = catalog.next_rel_id;
        catalog.next_rel_id += 1;
        catalog.tables.insert(
            tbl_name,
            TableMeta {
                rel_id,
                columns,
                col_types,
                col_defaults,
                col_generated,
                not_null_cols,
                serial_col,
                primary_key,
                primary_key_cols,
                unique_constraints,
                check_constraints,
                next_rowid: 1,
                nblocks: 1,
            },
        );
        stage_catalog(staged, &catalog)?;
        stage_page(staged, PageId::new(rel_id, 0), &HeapPage::default())?;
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
                    if catalog.tables.remove(&tname).is_some() {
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
            ObjectType::Index => "DROP INDEX",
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
                stage_page(staged, PageId::new(meta.rel_id, b), &HeapPage::default())?;
            }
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

                    // Backfill default value on existing rows if a DEFAULT was specified.
                    let default_val = if let Some(def_sql) = meta.col_defaults.get(&cname).cloned()
                    {
                        let empty_ctx = QueryContext {
                            db_name: &db.0,
                            branch_name: &branch.0,
                            lsn: base_lsn,
                            catalog: &catalog,
                            table_rows: BTreeMap::new(),
                            ctes: BTreeMap::new(),
                        };
                        let v = eval_default_expr(&empty_ctx, &def_sql)?.coerce(ctype)?;
                        v.to_stored()
                    } else {
                        None
                    };
                    if let Some(meta_ref) = catalog.tables.get(&tname).cloned() {
                        let mut rows = self
                            .load_table_rows_flat(db, branch, &meta_ref, base_lsn, Some(staged))
                            .await?;
                        for r in &mut rows {
                            r.insert(cname.clone(), default_val.clone());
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

        let single_table_only = match &ins.source {
            None => true,
            Some(q) => {
                q.with.is_none()
                    && matches!(q.body.as_ref(), ast::SetExpr::Values(v) if !v.rows.iter().any(|r| r.content.iter().any(expr_has_subquery)))
            }
        };
        let table_rows = if single_table_only {
            let mut m = BTreeMap::new();
            m.insert(
                tbl_name.clone(),
                self.load_table_rows_flat(db, branch, &meta_initial, base_lsn, Some(staged))
                    .await?,
            );
            m
        } else {
            self.load_all_table_rows(db, branch, &catalog, base_lsn, Some(staged))
                .await?
        };
        let query_ctx = QueryContext {
            db_name: &db.0,
            branch_name: &branch.0,
            lsn: base_lsn,
            catalog: &catalog,
            table_rows: table_rows.clone(),
            ctes: BTreeMap::new(),
        };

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

        let mut existing_rows = table_rows.get(&tbl_name).cloned().unwrap_or_default();
        let mut meta = meta_initial;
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

            // Check NOT NULL and CHECK constraints on candidate row.
            validate_row_constraints(&query_ctx, &tbl_name, &meta, &row)?;

            // Check PRIMARY KEY and UNIQUE constraints against `existing_rows`.
            let conflict = find_unique_conflict(&tbl_name, &meta, &existing_rows, &row, None);
            match conflict {
                None => {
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
                            let merged_scope_schema =
                                build_conflict_schema(&tbl_name, &meta);
                            let merged_scope_vals =
                                build_conflict_vals(&meta, &existing_row, &row);
                            let scope = RowScope {
                                schema: &merged_scope_schema,
                                row: &merged_scope_vals,
                                outer: None,
                            };
                            // Optional `WHERE` predicate on `DO UPDATE`.
                            if let Some(where_e) = &do_upd.selection {
                                let keep = eval_expr(&query_ctx, where_e, &scope)?
                                    .as_bool()
                                    .unwrap_or(false);
                                if !keep {
                                    continue;
                                }
                            }
                            let mut updated = existing_row;
                            for assign in &do_upd.assignments {
                                let col = assignment_col(&assign.target)?;
                                if !meta.columns.contains(&col) {
                                    return Err(SqlError::undefined_column(&col));
                                }
                                let v = eval_expr(&query_ctx, &assign.value, &scope)?
                                    .coerce(meta.col_type(&col))?;
                                updated.insert(col, v.to_stored());
                            }
                            validate_row_constraints(&query_ctx, &tbl_name, &meta, &updated)?;
                            if let Some((_, cname, _)) = find_unique_conflict(
                                &tbl_name,
                                &meta,
                                &existing_rows,
                                &updated,
                                Some(conflict_idx),
                            ) {
                                return Err(SqlError::unique_violation(&cname));
                            }
                            existing_rows[conflict_idx] = updated.clone();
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
            write_table_rows_to_staged(&mut meta, &existing_rows, staged)?;
            if meta.nblocks != old_nblocks {
                catalog_changed = true;
            }
            if catalog_changed {
                catalog.tables.insert(tbl_name.clone(), meta.clone());
                stage_catalog(staged, &catalog)?;
            }
        }

        let out_oids: Vec<u32> = describe_returning_tbl(&catalog, &tbl_name, ins.returning.as_deref())
            .map(|(_, oids)| oids)
            .unwrap_or_else(|| out_cols.iter().map(|c| meta.col_type(c).pg_oid()).collect());
        Ok(QueryResult {
            columns: out_cols,
            col_oids: out_oids,
            rows: out_rows,
            command_tag: format!("INSERT 0 {inserted_or_updated}"),
            lsn: base_lsn,
        })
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

        let single_table_only = upd.from.is_none()
            && with.is_none()
            && !upd.selection.as_ref().is_some_and(expr_has_subquery)
            && !upd.assignments.iter().any(|a| expr_has_subquery(&a.value));
        let table_rows = if single_table_only {
            let mut m = BTreeMap::new();
            m.insert(
                tbl_name.clone(),
                self.load_table_rows_flat(db, branch, &meta, base_lsn, Some(staged))
                    .await?,
            );
            m
        } else {
            self.load_all_table_rows(db, branch, &catalog, base_lsn, Some(staged))
                .await?
        };
        let base_ctx = QueryContext {
            db_name: &db.0,
            branch_name: &branch.0,
            lsn: base_lsn,
            catalog: &catalog,
            table_rows: table_rows.clone(),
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

        let mut rows = table_rows.get(&tbl_name).cloned().unwrap_or_default();
        let mut updated_rows = Vec::new();
        let mut any_changed = false;

        let target_schema: Vec<(Option<String>, String)> = meta
            .columns
            .iter()
            .map(|c| (Some(qual.clone()), c.clone()))
            .collect();

        for row in &mut rows {
            let cur_vals = row_to_sql_vals(&meta, row);
            let mut matched_scope: Option<ScopePair> = None;

            if let Some(ref frel) = from_rel {
                let mut combined_schema = target_schema.clone();
                combined_schema.extend(frel.schema.clone());
                for frow in &frel.rows {
                    let mut combined_vals = cur_vals.clone();
                    combined_vals.extend(frow.clone());
                    let scope = RowScope {
                        schema: &combined_schema,
                        row: &combined_vals,
                        outer: None,
                    };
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
                let scope = RowScope {
                    schema: &target_schema,
                    row: &cur_vals,
                    outer: None,
                };
                let ok = match &upd.selection {
                    Some(w) => eval_expr(&query_ctx, w, &scope)?.as_bool().unwrap_or(false),
                    None => true,
                };
                if ok {
                    matched_scope = Some((target_schema.clone(), cur_vals));
                }
            }

            if let Some((ref sc_schema, ref sc_vals)) = matched_scope {
                let scope = RowScope {
                    schema: sc_schema,
                    row: sc_vals,
                    outer: None,
                };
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
                validate_row_constraints(&query_ctx, &tbl_name, &meta, &new_row)?;
                *row = new_row.clone();
                updated_rows.push(new_row);
                any_changed = true;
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

        // Validate PK / UNIQUE constraints across the whole table after all row updates
        // (supports swapping keys like `UPDATE t SET id = 3 - id` cleanly!).
        if any_changed {
            validate_table_uniqueness(&tbl_name, &meta, &rows)?;
            let old_nblocks = meta.nblocks;
            write_table_rows_to_staged(&mut meta, &rows, staged)?;
            if meta.nblocks != old_nblocks {
                catalog.tables.insert(tbl_name.clone(), meta.clone());
                stage_catalog(staged, &catalog)?;
            }
        }

        let out_oids: Vec<u32> = describe_returning_tbl(&catalog, &tbl_name, upd.returning.as_deref())
            .map(|(_, oids)| oids)
            .unwrap_or_else(|| out_cols.iter().map(|c| meta.col_type(c).pg_oid()).collect());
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
        let mut meta = catalog
            .tables
            .get(&tbl_name)
            .cloned()
            .ok_or_else(|| SqlError::undefined_table(&tbl_name))?;
        let qual = tbl_alias.unwrap_or_else(|| tbl_name.clone());

        let single_table_only = del.using.as_ref().is_none_or(Vec::is_empty)
            && !del.selection.as_ref().is_some_and(expr_has_subquery);
        let table_rows = if single_table_only {
            let mut m = BTreeMap::new();
            m.insert(
                tbl_name.clone(),
                self.load_table_rows_flat(db, branch, &meta, base_lsn, Some(staged))
                    .await?,
            );
            m
        } else {
            self.load_all_table_rows(db, branch, &catalog, base_lsn, Some(staged))
                .await?
        };
        let query_ctx = QueryContext {
            db_name: &db.0,
            branch_name: &branch.0,
            lsn: base_lsn,
            catalog: &catalog,
            table_rows: table_rows.clone(),
            ctes: BTreeMap::new(),
        };

        let using_rel: Option<Relation> = match &del.using {
            Some(u) if !u.is_empty() => Some(eval_table_list(&query_ctx, u)?),
            _ => None,
        };

        let target_schema: Vec<(Option<String>, String)> = meta
            .columns
            .iter()
            .map(|c| (Some(qual.clone()), c.clone()))
            .collect();

        let existing = table_rows.get(&tbl_name).cloned().unwrap_or_default();
        let mut kept = Vec::with_capacity(existing.len());
        let mut deleted_rows = Vec::new();

        for row in existing {
            let vals = row_to_sql_vals(&meta, &row);
            let should_delete = if let Some(ref urel) = using_rel {
                let mut combined_schema = target_schema.clone();
                combined_schema.extend(urel.schema.clone());
                let mut hit = false;
                for urow in &urel.rows {
                    let mut combined_vals = vals.clone();
                    combined_vals.extend(urow.clone());
                    let scope = RowScope {
                        schema: &combined_schema,
                        row: &combined_vals,
                        outer: None,
                    };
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
                let scope = RowScope {
                    schema: &target_schema,
                    row: &vals,
                    outer: None,
                };
                match &del.selection {
                    Some(w) => eval_expr(&query_ctx, w, &scope)?.as_bool().unwrap_or(false),
                    None => true,
                }
            };
            if should_delete {
                deleted_rows.push(row);
            } else {
                kept.push(row);
            }
        }

        let count = deleted_rows.len();
        let deleted_with_xmax: Vec<_> = deleted_rows.into_iter().map(|r| (r, 1i64)).collect();
        let (out_cols, out_rows) = project_returning_items(
            &query_ctx,
            &tbl_name,
            &meta,
            del.returning.as_deref(),
            &deleted_with_xmax,
        )?;
        drop(query_ctx);

        if count > 0 {
            let old_nblocks = meta.nblocks;
            write_table_rows_to_staged(&mut meta, &kept, staged)?;
            if meta.nblocks != old_nblocks {
                catalog.tables.insert(tbl_name.clone(), meta.clone());
                stage_catalog(staged, &catalog)?;
            }
        }

        let out_oids: Vec<u32> = describe_returning_tbl(&catalog, &tbl_name, del.returning.as_deref())
            .map(|(_, oids)| oids)
            .unwrap_or_else(|| out_cols.iter().map(|c| meta.col_type(c).pg_oid()).collect());
        Ok(QueryResult {
            columns: out_cols,
            col_oids: out_oids,
            rows: out_rows,
            command_tag: format!("DELETE {count}"),
            lsn: base_lsn,
        })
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
}

// ============================================================================
// DDL / DML & Constraint Helpers
// ============================================================================

fn expr_has_subquery(expr: &ast::Expr) -> bool {
    match expr {
        ast::Expr::Subquery(_) | ast::Expr::Exists { .. } => true,
        ast::Expr::In { expr, target, .. } => {
            expr_has_subquery(expr) || matches!(target, ast::InTarget::Subquery(_) | ast::InTarget::Table { .. })
        }
        ast::Expr::BinaryOp { left, right, .. } => {
            expr_has_subquery(left) || expr_has_subquery(right)
        }
        ast::Expr::UnaryOp { expr, .. }
        | ast::Expr::Nested(expr)
        | ast::Expr::Cast { expr, .. }
        | ast::Expr::IsNull(expr)
        | ast::Expr::IsNotNull(expr)
        | ast::Expr::Floor { expr, .. }
        | ast::Expr::Ceil { expr, .. } => expr_has_subquery(expr),
        ast::Expr::Between { expr, low, high, .. } => {
            expr_has_subquery(expr) || expr_has_subquery(low) || expr_has_subquery(high)
        }
        ast::Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            operand.as_deref().is_some_and(expr_has_subquery)
                || conditions
                    .iter()
                    .any(|c| expr_has_subquery(&c.condition) || expr_has_subquery(&c.result))
                || else_result.as_deref().is_some_and(expr_has_subquery)
        }
        ast::Expr::Function(f) => match &f.args {
            ast::FunctionArguments::List(l) => l.args.iter().any(|a| match a {
                ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e))
                | ast::FunctionArg::Named {
                    arg: ast::FunctionArgExpr::Expr(e),
                    ..
                } => expr_has_subquery(e),
                _ => false,
            }),
            _ => false,
        },
        _ => false,
    }
}

fn parse_column_def(
    cdef: &ColumnDef,
    col_defaults: &mut BTreeMap<String, String>,
    col_generated: &mut BTreeMap<String, String>,
    not_null_cols: &mut BTreeSet<String>,
    primary_key_cols: &mut Vec<String>,
    unique_constraints: &mut Vec<Vec<String>>,
    check_constraints: &mut Vec<String>,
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
) {
    match tc {
        TableConstraint::PrimaryKey(pk) => {
            let cols: Vec<String> = pk
                .columns
                .iter()
                .map(|c| c.column.expr.to_string().trim_matches('"').to_ascii_lowercase())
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
                .map(|c| c.column.expr.to_string().trim_matches('"').to_ascii_lowercase())
                .collect();
            if !cols.is_empty() {
                unique_constraints.push(cols);
            }
        }
        TableConstraint::Check(chk) => {
            check_constraints.push(chk.expr.to_string());
        }
        _ => {}
    }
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
        let scope = RowScope {
            schema: &schema,
            row: &vals,
            outer: None,
        };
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

fn find_unique_conflict(
    tbl_name: &str,
    meta: &TableMeta,
    existing: &[BTreeMap<String, Option<String>>],
    candidate: &BTreeMap<String, Option<String>>,
    skip_idx: Option<usize>,
) -> Option<(usize, String, Vec<String>)> {
    for (suffix, cols) in meta.all_unique_key_sets() {
        let Some(cand_key) = row_key_tuple(meta, candidate, &cols) else {
            continue;
        };
        for (idx, row) in existing.iter().enumerate() {
            if skip_idx == Some(idx) {
                continue;
            }
            if let Some(ex_key) = row_key_tuple(meta, row, &cols)
                && ex_key == cand_key
            {
                return Some((idx, format!("{tbl_name}_{suffix}"), cols));
            }
        }
    }
    None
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
        TableFactor::Table { name, alias, .. } => {
            Ok((obj_name_last(name), alias.as_ref().map(|a| ident_lower(&a.name))))
        }
        other => Err(SqlError::feature_not_supported(format!(
            "unsupported DML target table: {other}"
        ))),
    }
}

fn eval_table_list(ctx: &QueryContext<'_>, tables: &[TableWithJoins]) -> Result<Relation, SqlError> {
    let dummy_select = ast::Select {
        select_token: ast::helpers::attached_token::AttachedToken::empty(),
        optimizer_hints: Vec::new(),
        distinct: None,
        select_modifiers: None,
        top: None,
        top_before_distinct: false,
        projection: vec![SelectItem::Wildcard(ast::WildcardAdditionalOptions::default())],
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
        let scope = RowScope {
            schema: &schema,
            row: &vals,
            outer: None,
        };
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

/// Pack `rows` into 4 KiB `HeapPage`s starting at block 0, clearing any trailing old blocks.
fn write_table_rows_to_staged(
    meta: &mut TableMeta,
    rows: &[BTreeMap<String, Option<String>>],
    staged: &mut BTreeMap<PageId, Vec<u8>>,
) -> Result<(), SqlError> {
    let old_nblocks = meta.nblocks;
    let mut blocks: Vec<HeapPage> = Vec::new();
    let mut cur = HeapPage::default();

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
            cur = HeapPage { rows: vec![popped] };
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
        stage_page(staged, PageId::new(meta.rel_id, blkno), &HeapPage::default())?;
    }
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
                        ast::Value::SingleQuotedString(s)
                        | ast::Value::DoubleQuotedString(s) => s.clone(),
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
// PostgreSQL v3 Wire Protocol (`pgwire`) Server
// ============================================================================

/// Bind and serve a real PostgreSQL v3 Wire Protocol (`pgwire`) listener backed by `NeonCompute`.
///
/// Clients can connect with standard `psql`, `psycopg2`, or `tokio-postgres` using:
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
    let _ = stream.set_nodelay(true);
    // 1. Handshake: handle optional SSLRequest (80877103) followed by StartupMessage (196608).
    let params = loop {
        let mut hdr = [0u8; 8];
        if stream.read_exact(&mut hdr).await.is_err() {
            return Ok(());
        }
        let len = u32::from_be_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]) as usize;
        let code = u32::from_be_bytes([hdr[4], hdr[5], hdr[6], hdr[7]]);
        if code == 80877103 {
            // SSLRequest -> decline SSL cleanly so psql/psycopg2 fall back to plain TCP.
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
        write_error_response(&mut stream, "08006", &format!("wake failed: {e}")).await?;
        return Ok(());
    }

    // Send AuthenticationOk + standard ParameterStatus + BackendKeyData + ReadyForQuery in ONE TCP write.
    let mut startup_buf = Vec::with_capacity(256);
    push_pg_msg(&mut startup_buf, b'R', &0u32.to_be_bytes());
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
        push_pg_msg(&mut startup_buf, b'S', &p);
    }
    let mut bkd = Vec::with_capacity(8);
    bkd.extend_from_slice(&1u32.to_be_bytes());
    bkd.extend_from_slice(&1u32.to_be_bytes());
    push_pg_msg(&mut startup_buf, b'K', &bkd);
    push_pg_msg(&mut startup_buf, b'Z', b"I");
    stream.write_all(&startup_buf).await?;
    stream.flush().await?;

    // 2. Main query loop with per-connection ACID `NeonSession`!
    // Dropping this connection automatically drops any uncommitted `session.tx` (clean rollback).
    #[derive(Clone)]
    struct PreparedStmt {
        sql: String,
        param_oids: Vec<u32>,
        col_oids: Vec<u32>,
    }
    #[derive(Clone)]
    struct PortalState {
        sql: String,
        result_formats: Vec<i16>,
        col_oids: Vec<u32>,
    }
    let mut session = NeonSession::new();
    let mut prepared: BTreeMap<String, PreparedStmt> = BTreeMap::new();
    let mut portals: BTreeMap<String, PortalState> = BTreeMap::new();
    let mut out_buf: Vec<u8> = Vec::with_capacity(1024);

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
                out_buf.clear();
                let query = cstr_prefix(&payload);
                let stmts = split_statements(&query);
                if stmts.is_empty() {
                    push_pg_msg(&mut out_buf, b'I', &[]); // EmptyQueryResponse
                } else {
                    for stmt in stmts {
                        match compute
                            .execute_sql_in_session(&db_name, &branch_name, &stmt, &mut session)
                            .await
                        {
                            Ok(res) => push_query_result(&mut out_buf, &res, true, &[], &[]),
                            Err(e) => {
                                push_error_response(&mut out_buf, e.code, &e.message);
                                break;
                            }
                        }
                    }
                }
                push_pg_msg(&mut out_buf, b'Z', &[session.tx_status_byte()]);
                stream.write_all(&out_buf).await?;
                stream.flush().await?;
                out_buf.clear();
            }
            b'P' => {
                // Parse: stmt_name\0 query\0 int16 num_params (uint32 oid)...
                let (stmt_name, rest) = split_cstr(&payload);
                let (query, mut cur) = split_cstr(rest);
                let mut param_oids = Vec::new();
                if cur.len() >= 2 {
                    let n = u16::from_be_bytes([cur[0], cur[1]]) as usize;
                    cur = &cur[2..];
                    for _ in 0..n {
                        if cur.len() < 4 {
                            break;
                        }
                        param_oids.push(u32::from_be_bytes([cur[0], cur[1], cur[2], cur[3]]));
                        cur = &cur[4..];
                    }
                }
                prepared.insert(
                    stmt_name,
                    PreparedStmt {
                        sql: query,
                        param_oids,
                        col_oids: Vec::new(),
                    },
                );
                push_pg_msg(&mut out_buf, b'1', &[]); // ParseComplete
            }
            b'B' => {
                // Bind: portal\0 stmt\0 int16 nfmt (int16)... int16 nparams (int32 len + bytes)... int16 nrfmt (int16)...
                let (portal, rest) = split_cstr(&payload);
                let (stmt_name, mut cur) = split_cstr(rest);
                let prep = prepared.get(&stmt_name).cloned().unwrap_or(PreparedStmt {
                    sql: String::new(),
                    param_oids: Vec::new(),
                    col_oids: Vec::new(),
                });
                let mut param_fmts: Vec<i16> = Vec::new();
                let mut bound_params: Vec<Option<String>> = Vec::new();
                let mut result_formats: Vec<i16> = Vec::new();
                if cur.len() >= 2 {
                    let nfmt = u16::from_be_bytes([cur[0], cur[1]]) as usize;
                    cur = &cur[2..];
                    for _ in 0..nfmt {
                        if cur.len() < 2 {
                            break;
                        }
                        param_fmts.push(i16::from_be_bytes([cur[0], cur[1]]));
                        cur = &cur[2..];
                    }
                    if cur.len() >= 2 {
                        let nparams = u16::from_be_bytes([cur[0], cur[1]]) as usize;
                        cur = &cur[2..];
                        for i in 0..nparams {
                            if cur.len() < 4 {
                                break;
                            }
                            let plen = i32::from_be_bytes([cur[0], cur[1], cur[2], cur[3]]);
                            cur = &cur[4..];
                            if plen < 0 {
                                bound_params.push(None);
                            } else {
                                let n = (plen as usize).min(cur.len());
                                let raw = &cur[..n];
                                cur = &cur[n..];
                                let fmt = if param_fmts.len() == 1 {
                                    param_fmts[0]
                                } else {
                                    param_fmts.get(i).copied().unwrap_or(0)
                                };
                                let oid = prep.param_oids.get(i).copied().unwrap_or(0);
                                let decoded = if fmt == 1 {
                                    decode_pg_binary_param(raw, oid)
                                } else {
                                    String::from_utf8_lossy(raw).to_string()
                                };
                                bound_params.push(Some(decoded));
                            }
                        }
                    }
                    if cur.len() >= 2 {
                        let nrfmt = u16::from_be_bytes([cur[0], cur[1]]) as usize;
                        cur = &cur[2..];
                        for _ in 0..nrfmt {
                            if cur.len() < 2 {
                                break;
                            }
                            result_formats.push(i16::from_be_bytes([cur[0], cur[1]]));
                            cur = &cur[2..];
                        }
                    }
                }
                let substituted = substitute_pg_params(&prep.sql, &bound_params);
                portals.insert(
                    portal,
                    PortalState {
                        sql: substituted,
                        result_formats,
                        col_oids: prep.col_oids,
                    },
                );
                push_pg_msg(&mut out_buf, b'2', &[]); // BindComplete
            }
            b'D' => {
                // Describe: ('S' | 'P') + name\0
                let kind = payload.first().copied().unwrap_or(b'S');
                let name = if payload.len() > 1 {
                    cstr_prefix(&payload[1..])
                } else {
                    String::new()
                };
                if kind == b'S' {
                    let prep = prepared.get(&name).cloned().unwrap_or(PreparedStmt {
                        sql: String::new(),
                        param_oids: Vec::new(),
                        col_oids: Vec::new(),
                    });
                    let max_ph = max_pg_placeholder(&prep.sql);
                    let nparams = prep.param_oids.len().max(max_ph);
                    let inferred = compute
                        .infer_param_oids(&db_name, &branch_name, &prep.sql, nparams, &session)
                        .await;
                    let mut final_oids = Vec::with_capacity(nparams);
                    let mut pd = Vec::with_capacity(2 + nparams * 4);
                    pd.extend_from_slice(&(nparams as u16).to_be_bytes());
                    for i in 0..nparams {
                        let oid = prep
                            .param_oids
                            .get(i)
                            .copied()
                            .filter(|&o| o != 0)
                            .unwrap_or_else(|| inferred.get(i).copied().unwrap_or(25));
                        final_oids.push(oid);
                        pd.extend_from_slice(&oid.to_be_bytes());
                    }
                    // Store inferred param OIDs back on the prepared statement so `Bind` decodes
                    // binary-encoded parameters with the exact OIDs we advertised!
                    if let Some(entry) = prepared.get_mut(&name) {
                        entry.param_oids = final_oids;
                    }
                    push_pg_msg(&mut out_buf, b't', &pd);
                    if let Some((cols, oids)) = compute
                        .describe_sql(&db_name, &branch_name, &prep.sql, &session)
                        .await
                    {
                        if let Some(entry) = prepared.get_mut(&name) {
                            entry.col_oids = oids.clone();
                        }
                        push_row_description(&mut out_buf, &cols, &oids, &[]);
                    } else {
                        push_pg_msg(&mut out_buf, b'n', &[]);
                    }
                } else {
                    let portal = portals.get(&name).cloned().unwrap_or(PortalState {
                        sql: String::new(),
                        result_formats: Vec::new(),
                        col_oids: Vec::new(),
                    });
                    if let Some((cols, oids)) = compute
                        .describe_sql(&db_name, &branch_name, &portal.sql, &session)
                        .await
                    {
                        if let Some(entry) = portals.get_mut(&name) {
                            entry.col_oids = oids.clone();
                        }
                        push_row_description(&mut out_buf, &cols, &oids, &portal.result_formats);
                    } else {
                        push_pg_msg(&mut out_buf, b'n', &[]);
                    }
                }
            }
            b'E' => {
                let (portal_name, _) = split_cstr(&payload);
                let portal = portals.get(&portal_name).cloned().unwrap_or(PortalState {
                    sql: String::new(),
                    result_formats: Vec::new(),
                    col_oids: Vec::new(),
                });
                let stmts = split_statements(&portal.sql);
                if stmts.is_empty() {
                    push_pg_msg(&mut out_buf, b'I', &[]);
                } else {
                    for stmt in stmts {
                        match compute
                            .execute_sql_in_session(&db_name, &branch_name, &stmt, &mut session)
                            .await
                        {
                            // Extended Query Execute NEVER emits RowDescription ('T') — Describe already did!
                            Ok(res) => push_query_result(
                                &mut out_buf,
                                &res,
                                false,
                                &portal.result_formats,
                                &portal.col_oids,
                            ),
                            Err(e) => {
                                push_error_response(&mut out_buf, e.code, &e.message);
                                break;
                            }
                        }
                    }
                }
            }
            b'S' => {
                // Sync
                push_pg_msg(&mut out_buf, b'Z', &[session.tx_status_byte()]);
                stream.write_all(&out_buf).await?;
                stream.flush().await?;
                out_buf.clear();
            }
            b'H' => {
                // Flush
                if !out_buf.is_empty() {
                    stream.write_all(&out_buf).await?;
                    stream.flush().await?;
                    out_buf.clear();
                }
            }
            b'C' => {
                // Close
                push_pg_msg(&mut out_buf, b'3', &[]);
            }
            _ => {}
        }
    }
    Ok(())
}

fn push_pg_msg(out: &mut Vec<u8>, tag: u8, payload: &[u8]) {
    let len = (payload.len() + 4) as u32;
    out.push(tag);
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(payload);
}

fn col_result_format(result_formats: &[i16], idx: usize) -> i16 {
    if result_formats.len() == 1 {
        result_formats[0]
    } else {
        result_formats.get(idx).copied().unwrap_or(0)
    }
}

fn push_row_description(out: &mut Vec<u8>, columns: &[String], col_oids: &[u32], result_formats: &[i16]) {
    let mut rd = Vec::new();
    rd.extend_from_slice(&(columns.len() as u16).to_be_bytes());
    for (idx, col) in columns.iter().enumerate() {
        let oid = col_oids.get(idx).copied().unwrap_or(25);
        let fmt = col_result_format(result_formats, idx) as u16;
        rd.extend_from_slice(col.as_bytes());
        rd.push(0);
        rd.extend_from_slice(&0u32.to_be_bytes()); // table OID
        rd.extend_from_slice(&0u16.to_be_bytes()); // attr num
        rd.extend_from_slice(&oid.to_be_bytes()); // PG type OID
        rd.extend_from_slice(&(-1i16).to_be_bytes()); // typlen
        rd.extend_from_slice(&(-1i32).to_be_bytes()); // typmod
        rd.extend_from_slice(&fmt.to_be_bytes()); // 0 = text, 1 = binary
    }
    push_pg_msg(out, b'T', &rd);
}

fn push_query_result(
    out: &mut Vec<u8>,
    res: &QueryResult,
    include_row_desc: bool,
    result_formats: &[i16],
    described_oids: &[u32],
) {
    let eff_oids = if !described_oids.is_empty() {
        described_oids
    } else {
        &res.col_oids
    };
    if !res.columns.is_empty() {
        if include_row_desc {
            push_row_description(out, &res.columns, eff_oids, result_formats);
        }
        for row in &res.rows {
            let mut dr = Vec::new();
            dr.extend_from_slice(&(row.len() as u16).to_be_bytes());
            for (idx, cell) in row.iter().enumerate() {
                match cell {
                    None => dr.extend_from_slice(&(-1i32).to_be_bytes()),
                    Some(v) => {
                        let fmt = col_result_format(result_formats, idx);
                        let oid = eff_oids.get(idx).copied().unwrap_or(25);
                        if fmt == 1
                            && let Some(bin) = encode_pg_binary_val(v, oid)
                        {
                            dr.extend_from_slice(&(bin.len() as i32).to_be_bytes());
                            dr.extend_from_slice(&bin);
                        } else {
                            let b = v.as_bytes();
                            dr.extend_from_slice(&(b.len() as i32).to_be_bytes());
                            dr.extend_from_slice(b);
                        }
                    }
                }
            }
            push_pg_msg(out, b'D', &dr);
        }
    }
    let mut cc = res.command_tag.as_bytes().to_vec();
    cc.push(0);
    push_pg_msg(out, b'C', &cc);
}

fn push_error_response(out: &mut Vec<u8>, sqlstate: &str, msg: &str) {
    let mut body = Vec::new();
    body.push(b'S');
    body.extend_from_slice(b"ERROR\0");
    body.push(b'C');
    body.extend_from_slice(sqlstate.as_bytes());
    body.push(0);
    body.push(b'M');
    body.extend_from_slice(msg.as_bytes());
    body.push(0);
    body.push(0);
    push_pg_msg(out, b'E', &body);
}

async fn write_error_response(
    stream: &mut TcpStream,
    sqlstate: &str,
    msg: &str,
) -> io::Result<()> {
    let mut buf = Vec::new();
    push_error_response(&mut buf, sqlstate, msg);
    stream.write_all(&buf).await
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

fn split_statements(s: &str) -> Vec<String> {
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

/// Replace `$1`, `$2`, ... placeholders outside single/double quoted literals.
fn substitute_pg_params(sql: &str, params: &[Option<String>]) -> String {
    if params.is_empty() {
        return sql.to_string();
    }
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len() + 32);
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
        if !in_single && !in_double && b == b'$' && i + 1 < bytes.len() && bytes[i + 1].is_ascii_digit()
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
                    None => out.push_str("NULL"),
                    Some(v) => {
                        out.push('\'');
                        out.push_str(&v.replace('\'', "''"));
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

fn max_pg_placeholder(sql: &str) -> usize {
    let bytes = sql.as_bytes();
    let mut i = 0;
    let mut in_single = false;
    let mut in_double = false;
    let mut in_line_comment = false;
    let mut max_n = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if in_line_comment {
            if b == b'\n' {
                in_line_comment = false;
            }
            i += 1;
            continue;
        }
        if !in_single && !in_double && b == b'-' && i + 1 < bytes.len() && bytes[i + 1] == b'-' {
            in_line_comment = true;
            i += 2;
            continue;
        }
        if b == b'\'' && !in_double {
            in_single = !in_single;
            i += 1;
            continue;
        }
        if b == b'"' && !in_single {
            in_double = !in_double;
            i += 1;
            continue;
        }
        if !in_single && !in_double && b == b'$' && i + 1 < bytes.len() && bytes[i + 1].is_ascii_digit()
        {
            let start = i + 1;
            let mut end = start;
            while end < bytes.len() && bytes[end].is_ascii_digit() {
                end += 1;
            }
            if let Ok(idx) = sql[start..end].parse::<usize>() {
                max_n = max_n.max(idx);
            }
            i = end;
            continue;
        }
        i += 1;
    }
    max_n
}

fn collect_from_aliases(twj: &TableWithJoins, out: &mut BTreeMap<String, String>) {
    fn rec_tf(tf: &TableFactor, out: &mut BTreeMap<String, String>) {
        match tf {
            TableFactor::Table { name, alias, .. } => {
                let tbl = obj_name_last(name);
                out.insert(tbl.clone(), tbl.clone());
                if let Some(a) = alias {
                    out.insert(ident_lower(&a.name), tbl);
                }
            }
            TableFactor::NestedJoin {
                table_with_joins, ..
            } => collect_from_aliases(table_with_joins, out),
            _ => {}
        }
    }
    rec_tf(&twj.relation, out);
    for j in &twj.joins {
        rec_tf(&j.relation, out);
    }
}

fn infer_expr_oid(
    catalog: &Catalog,
    aliases: &BTreeMap<String, String>,
    expr: &ast::Expr,
) -> u32 {
    match expr {
        ast::Expr::Identifier(id) => {
            let col = ident_lower(id);
            if matches!(col.as_str(), "xmax" | "xmin" | "tableoid") {
                return 23;
            }
            for tbl in aliases.values() {
                if let Some(m) = catalog.tables.get(tbl)
                    && m.columns.contains(&col)
                {
                    return m.col_type(&col).pg_oid();
                }
            }
            25
        }
        ast::Expr::CompoundIdentifier(parts) if parts.len() >= 2 => {
            let qual = ident_lower(&parts[parts.len() - 2]);
            let col = ident_lower(&parts[parts.len() - 1]);
            let tbl = aliases.get(&qual).map(String::as_str).unwrap_or(&qual);
            if let Some(m) = catalog.tables.get(tbl)
                && m.columns.contains(&col)
            {
                return m.col_type(&col).pg_oid();
            }
            25
        }
        ast::Expr::Cast { data_type, .. } => SqlType::from_ast(data_type).pg_oid(),
        ast::Expr::Value(v) => match &v.value {
            ast::Value::Boolean(_) => 16,
            ast::Value::Number(s, _) => {
                if s.contains('.') {
                    701
                } else {
                    20
                }
            }
            _ => 25,
        },
        ast::Expr::Function(f) => match obj_name_last(&f.name).as_str() {
            "count" | "row_number" | "rank" | "dense_rank" | "current_lsn" | "length"
            | "char_length" | "character_length" | "strpos" | "array_length" | "cardinality" => 20,
            "sum" => 20,
            "avg" | "sqrt" | "power" | "pow" => 701,
            "now" | "current_timestamp" | "clock_timestamp" | "statement_timestamp" => 1184,
            "jsonb_build_object" | "json_build_object" => 3802,
            "coalesce" | "nullif" | "min" | "max" | "lag" => {
                if let ast::FunctionArguments::List(l) = &f.args
                    && let Some(ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e))) =
                        l.args.first()
                {
                    return infer_expr_oid(catalog, aliases, e);
                }
                25
            }
            "pg_is_in_recovery" => 16,
            "array_agg" => {
                if let ast::FunctionArguments::List(l) = &f.args
                    && let Some(ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e))) =
                        l.args.first()
                {
                    return match infer_expr_oid(catalog, aliases, e) {
                        20 => 1016,
                        23 => 1007,
                        _ => 1009,
                    };
                }
                1009
            }
            _ => 25,
        },
        ast::Expr::CompoundFieldAccess { root, .. } => {
            let mut inner = root.as_ref();
            while let ast::Expr::Nested(n) = inner {
                inner = n.as_ref();
            }
            if let ast::Expr::Function(f) = inner
                && obj_name_last(&f.name) == "array_agg"
                && let ast::FunctionArguments::List(l) = &f.args
                && let Some(ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e))) =
                    l.args.first()
            {
                return infer_expr_oid(catalog, aliases, e);
            }
            match infer_expr_oid(catalog, aliases, inner) {
                1016 => 20,
                1007 => 23,
                _ => 25,
            }
        }
        ast::Expr::Subquery(subq) => describe_query(catalog, subq)
            .and_then(|(_, oids)| oids.first().copied())
            .unwrap_or(25),
        ast::Expr::UnaryOp { expr, .. } => infer_expr_oid(catalog, aliases, expr),
        ast::Expr::BinaryOp { op, left, right } => match op {
            ast::BinaryOperator::Eq
            | ast::BinaryOperator::NotEq
            | ast::BinaryOperator::Lt
            | ast::BinaryOperator::LtEq
            | ast::BinaryOperator::Gt
            | ast::BinaryOperator::GtEq
            | ast::BinaryOperator::And
            | ast::BinaryOperator::Or
            | ast::BinaryOperator::AtArrow => 16,
            ast::BinaryOperator::StringConcat => 25,
            _ => {
                let l = infer_expr_oid(catalog, aliases, left);
                if l != 25 {
                    l
                } else {
                    infer_expr_oid(catalog, aliases, right)
                }
            }
        },
        ast::Expr::IsNull(_)
        | ast::Expr::IsNotNull(_)
        | ast::Expr::IsTrue(_)
        | ast::Expr::IsFalse(_)
        | ast::Expr::Exists { .. }
        | ast::Expr::In { .. }
        | ast::Expr::Like { .. }
        | ast::Expr::ILike { .. }
        | ast::Expr::Between { .. }
        | ast::Expr::AnyOp { .. } => 16,
        ast::Expr::Nested(e) => infer_expr_oid(catalog, aliases, e),
        ast::Expr::Case {
            conditions,
            else_result,
            ..
        } => {
            if let Some(c) = conditions.first() {
                let oid = infer_expr_oid(catalog, aliases, &c.result);
                if oid != 25 {
                    return oid;
                }
            }
            if let Some(el) = else_result {
                return infer_expr_oid(catalog, aliases, el);
            }
            25
        }
        _ => 25,
    }
}

fn describe_query(catalog: &Catalog, q: &Query) -> Option<(Vec<String>, Vec<u32>)> {
    let sel = match q.body.as_ref() {
        ast::SetExpr::Select(s) => s.as_ref(),
        ast::SetExpr::SetOperation { left, .. } => match left.as_ref() {
            ast::SetExpr::Select(s) => s.as_ref(),
            _ => return None,
        },
        _ => return None,
    };
    let mut aliases = BTreeMap::new();
    if let Some(with) = &q.with {
        for cte in &with.cte_tables {
            if let ast::SetExpr::Select(csel) = cte.query.body.as_ref() {
                for twj in &csel.from {
                    collect_from_aliases(twj, &mut aliases);
                }
            }
        }
    }
    for twj in &sel.from {
        collect_from_aliases(twj, &mut aliases);
    }
    let mut cols = Vec::new();
    let mut oids = Vec::new();
    for item in &sel.projection {
        match item {
            SelectItem::Wildcard(_) => {
                for twj in &sel.from {
                    if let TableFactor::Table { name, .. } = &twj.relation
                        && let Some(m) = catalog.tables.get(&obj_name_last(name))
                    {
                        for (i, c) in m.columns.iter().enumerate() {
                            cols.push(c.clone());
                            oids.push(m.col_types.get(i).copied().unwrap_or(SqlType::Text).pg_oid());
                        }
                    }
                }
            }
            SelectItem::QualifiedWildcard(kind, _) => {
                let target = match kind {
                    ast::SelectItemQualifiedWildcardKind::ObjectName(n) => obj_name_last(n),
                    ast::SelectItemQualifiedWildcardKind::Expr(e) => {
                        e.to_string().trim_matches('"').to_ascii_lowercase()
                    }
                };
                let tbl = aliases.get(&target).map(String::as_str).unwrap_or(&target);
                if let Some(m) = catalog.tables.get(tbl) {
                    for (i, c) in m.columns.iter().enumerate() {
                        cols.push(c.clone());
                        oids.push(m.col_types.get(i).copied().unwrap_or(SqlType::Text).pg_oid());
                    }
                }
            }
            SelectItem::UnnamedExpr(e) => {
                cols.push(default_expr_name(e));
                oids.push(infer_expr_oid(catalog, &aliases, e));
            }
            SelectItem::ExprWithAlias { expr, alias } => {
                cols.push(ident_lower(alias));
                oids.push(infer_expr_oid(catalog, &aliases, expr));
            }
            SelectItem::ExprWithAliases { expr, aliases: als } => {
                cols.push(
                    als.first()
                        .map(ident_lower)
                        .unwrap_or_else(|| default_expr_name(expr)),
                );
                oids.push(infer_expr_oid(catalog, &aliases, expr));
            }
        }
    }
    if cols.is_empty() {
        None
    } else {
        Some((cols, oids))
    }
}

fn describe_returning(
    catalog: &Catalog,
    twj: &TableWithJoins,
    returning: Option<&[SelectItem]>,
) -> Option<(Vec<String>, Vec<u32>)> {
    let (tbl, _) = extract_target_table(twj).ok()?;
    describe_returning_tbl(catalog, &tbl, returning)
}

fn describe_returning_tbl(
    catalog: &Catalog,
    tbl: &str,
    returning: Option<&[SelectItem]>,
) -> Option<(Vec<String>, Vec<u32>)> {
    let items = returning?;
    if items.is_empty() {
        return None;
    }
    let mut aliases = BTreeMap::new();
    aliases.insert(tbl.to_string(), tbl.to_string());
    let meta = catalog.tables.get(tbl);
    let mut cols = Vec::new();
    let mut oids = Vec::new();
    for item in items {
        match item {
            SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _) => {
                if let Some(m) = meta {
                    for (i, c) in m.columns.iter().enumerate() {
                        cols.push(c.clone());
                        oids.push(m.col_types.get(i).copied().unwrap_or(SqlType::Text).pg_oid());
                    }
                }
            }
            SelectItem::UnnamedExpr(e) => {
                cols.push(default_expr_name(e));
                oids.push(infer_expr_oid(catalog, &aliases, e));
            }
            SelectItem::ExprWithAlias { expr, alias } => {
                cols.push(ident_lower(alias));
                oids.push(infer_expr_oid(catalog, &aliases, expr));
            }
            SelectItem::ExprWithAliases { expr, aliases: als } => {
                cols.push(
                    als.first()
                        .map(ident_lower)
                        .unwrap_or_else(|| default_expr_name(expr)),
                );
                oids.push(infer_expr_oid(catalog, &aliases, expr));
            }
        }
    }
    if cols.is_empty() {
        None
    } else {
        Some((cols, oids))
    }
}

/// PostgreSQL epoch (`2000-01-01 00:00:00 UTC`) minus Unix epoch (`1970-01-01 00:00:00 UTC`) in seconds.
const PG_EPOCH_UNIX_SECS: i64 = 946_684_800;

fn decode_pg_binary_param(raw: &[u8], oid: u32) -> String {
    match oid {
        16 if raw.len() == 1 => if raw[0] != 0 { "true" } else { "false" }.to_string(),
        21 if raw.len() == 2 => i16::from_be_bytes([raw[0], raw[1]]).to_string(),
        23 if raw.len() == 4 => i32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]).to_string(),
        20 if raw.len() == 8 => {
            i64::from_be_bytes(raw.try_into().unwrap_or([0; 8])).to_string()
        }
        700 if raw.len() == 4 => f32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]).to_string(),
        701 if raw.len() == 8 => {
            f64::from_be_bytes(raw.try_into().unwrap_or([0; 8])).to_string()
        }
        1184 | 1114 if raw.len() == 8 => {
            let pg_us = i64::from_be_bytes(raw.try_into().unwrap_or([0; 8]));
            format_pg_micros_timestamptz(pg_us)
        }
        3802 if !raw.is_empty() && raw[0] == 1 => {
            String::from_utf8_lossy(&raw[1..]).to_string()
        }
        1009 if raw.len() >= 12 => decode_pg_binary_text_array(raw),
        1016 if raw.len() >= 12 => decode_pg_binary_int8_array(raw),
        1007 if raw.len() >= 12 => decode_pg_binary_int4_array(raw),
        _ => String::from_utf8_lossy(raw).to_string(),
    }
}

fn encode_pg_binary_val(val: &str, oid: u32) -> Option<Vec<u8>> {
    match oid {
        16 => {
            let b = matches!(val.trim().to_ascii_lowercase().as_str(), "t" | "true" | "1");
            Some(vec![u8::from(b)])
        }
        23 => val.trim().parse::<i32>().ok().map(|n| n.to_be_bytes().to_vec()),
        20 => val.trim().parse::<i64>().ok().map(|n| n.to_be_bytes().to_vec()),
        701 => val.trim().parse::<f64>().ok().map(|f| f.to_be_bytes().to_vec()),
        3802 => {
            let mut out = Vec::with_capacity(1 + val.len());
            out.push(1u8); // JSONB wire format version 1
            out.extend_from_slice(val.as_bytes());
            Some(out)
        }
        1184 | 1114 => parse_pg_timestamptz_to_pg_micros(val).map(|us| us.to_be_bytes().to_vec()),
        1009 => Some(encode_pg_binary_text_array(val)),
        _ => None, // Text (25) and others: UTF-8 bytes work identically
    }
}

fn decode_pg_binary_text_array(raw: &[u8]) -> String {
    // Header: ndim(i32), has_null(i32), elem_oid(u32), [dim(i32), lbound(i32)]*ndim
    if raw.len() < 12 {
        return "{}".into();
    }
    let ndim = i32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]);
    if ndim <= 0 {
        return "{}".into();
    }
    let mut pos = 12 + (ndim as usize) * 8;
    let mut elems = Vec::new();
    while pos + 4 <= raw.len() {
        let len = i32::from_be_bytes([raw[pos], raw[pos + 1], raw[pos + 2], raw[pos + 3]]);
        pos += 4;
        if len < 0 {
            elems.push("NULL".to_string());
        } else {
            let n = (len as usize).min(raw.len().saturating_sub(pos));
            elems.push(String::from_utf8_lossy(&raw[pos..pos + n]).to_string());
            pos += n;
        }
    }
    let mut out = String::from("{");
    for (i, e) in elems.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        if e.is_empty() || e.contains([',', '"', '\\', '{', '}', ' ']) {
            out.push('"');
            out.push_str(&e.replace('\\', "\\\\").replace('"', "\\\""));
            out.push('"');
        } else {
            out.push_str(e);
        }
    }
    out.push('}');
    out
}

fn encode_pg_binary_text_array(text_arr: &str) -> Vec<u8> {
    let trimmed = text_arr.trim();
    let inner = trimmed
        .strip_prefix('{')
        .and_then(|s| s.strip_suffix('}'))
        .unwrap_or(trimmed);
    let elems: Vec<&str> = if inner.is_empty() {
        Vec::new()
    } else {
        inner.split(',').map(|s| s.trim().trim_matches('"')).collect()
    };
    if elems.is_empty() {
        let mut out = Vec::with_capacity(12);
        out.extend_from_slice(&0i32.to_be_bytes()); // ndim = 0
        out.extend_from_slice(&0i32.to_be_bytes()); // has_null = 0
        out.extend_from_slice(&25u32.to_be_bytes()); // TEXTOID
        return out;
    }
    let mut out = Vec::with_capacity(20 + elems.len() * 8);
    out.extend_from_slice(&1i32.to_be_bytes()); // ndim = 1
    out.extend_from_slice(&0i32.to_be_bytes()); // has_null = 0
    out.extend_from_slice(&25u32.to_be_bytes()); // TEXTOID
    out.extend_from_slice(&(elems.len() as i32).to_be_bytes());
    out.extend_from_slice(&1i32.to_be_bytes()); // lbound = 1
    for e in elems {
        let b = e.as_bytes();
        out.extend_from_slice(&(b.len() as i32).to_be_bytes());
        out.extend_from_slice(b);
    }
    out
}

fn format_pg_micros_timestamptz(pg_us: i64) -> String {
    let unix_secs = pg_us.div_euclid(1_000_000) + PG_EPOCH_UNIX_SECS;
    let micros = pg_us.rem_euclid(1_000_000);
    let days = unix_secs.div_euclid(86_400);
    let rem = unix_secs.rem_euclid(86_400);
    let hour = rem / 3600;
    let min = (rem % 3600) / 60;
    let sec = rem % 60;
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };
    format!("{year:04}-{m:02}-{d:02} {hour:02}:{min:02}:{sec:02}.{micros:06}+00")
}

fn parse_pg_timestamptz_to_pg_micros(s: &str) -> Option<i64> {
    // Parses `YYYY-MM-DD HH:MM:SS[.ffffff][+00|Z]` into PG microseconds since 2000-01-01 UTC.
    let s = s.trim();
    if s.len() < 19 {
        return None;
    }
    let y: i64 = s.get(0..4)?.parse().ok()?;
    let m: i64 = s.get(5..7)?.parse().ok()?;
    let d: i64 = s.get(8..10)?.parse().ok()?;
    let hh: i64 = s.get(11..13)?.parse().ok()?;
    let mm: i64 = s.get(14..16)?.parse().ok()?;
    let ss: i64 = s.get(17..19)?.parse().ok()?;
    let mut micros: i64 = 0;
    if let Some(rest) = s.get(19..)
        && let Some(frac_rest) = rest.strip_prefix('.')
    {
        let digits: String = frac_rest.chars().take_while(|c| c.is_ascii_digit()).collect();
        if !digits.is_empty() {
            let padded = format!("{digits:0<6}");
            micros = padded[..6].parse().unwrap_or(0);
        }
    }
    // Howard Hinnant days-from-civil
    let y_adj = if m <= 2 { y - 1 } else { y };
    let era = if y_adj >= 0 { y_adj } else { y_adj - 399 } / 400;
    let yoe = (y_adj - era * 400) as u64;
    let mp = (if m > 2 { m - 3 } else { m + 9 }) as u64;
    let doy = (153 * mp + 2) / 5 + (d as u64) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let unix_days = era * 146_097 + (doe as i64) - 719_468;
    let unix_secs = unix_days * 86_400 + hh * 3600 + mm * 60 + ss;
    Some((unix_secs - PG_EPOCH_UNIX_SECS) * 1_000_000 + micros)
}

fn placeholder_index(expr: &ast::Expr) -> Option<usize> {
    match expr {
        ast::Expr::Value(v) => match &v.value {
            ast::Value::Placeholder(s) => s
                .strip_prefix('$')
                .and_then(|n| n.parse::<usize>().ok())
                .filter(|&i| i >= 1),
            _ => None,
        },
        ast::Expr::Nested(inner) => placeholder_index(inner),
        _ => None,
    }
}

fn set_param_oid(oids: &mut [u32], idx_1: usize, oid: u32) {
    if idx_1 >= 1 && idx_1 <= oids.len() && oids[idx_1 - 1] == 0 && oid != 0 {
        oids[idx_1 - 1] = oid;
    }
}

fn bind_expr_to_oid(
    catalog: &Catalog,
    aliases: &BTreeMap<String, String>,
    expr: &ast::Expr,
    expected_oid: u32,
    oids: &mut [u32],
) {
    if let Some(idx) = placeholder_index(expr) {
        set_param_oid(oids, idx, expected_oid);
        return;
    }
    match expr {
        ast::Expr::Cast {
            expr: inner,
            data_type,
            ..
        } => {
            let cast_oid = pg_oid_for_data_type(data_type);
            bind_expr_to_oid(catalog, aliases, inner, cast_oid, oids);
        }
        ast::Expr::Nested(inner) => bind_expr_to_oid(catalog, aliases, inner, expected_oid, oids),
        ast::Expr::Function(f) => {
            let fname = obj_name_last(&f.name);
            if let ast::FunctionArguments::List(l) = &f.args {
                for a in &l.args {
                    if let ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e))
                    | ast::FunctionArg::Named {
                        arg: ast::FunctionArgExpr::Expr(e),
                        ..
                    } = a
                    {
                        if matches!(fname.as_str(), "coalesce" | "nullif") {
                            bind_expr_to_oid(catalog, aliases, e, expected_oid, oids);
                        } else {
                            walk_expr_params(catalog, aliases, e, oids);
                        }
                    }
                }
            }
        }
        _ => walk_expr_params(catalog, aliases, expr, oids),
    }
}

fn walk_expr_params(
    catalog: &Catalog,
    aliases: &BTreeMap<String, String>,
    expr: &ast::Expr,
    oids: &mut [u32],
) {
    match expr {
        ast::Expr::BinaryOp { left, op, right } => {
            if let Some(idx) = placeholder_index(left) {
                let roid = infer_expr_oid(catalog, aliases, right);
                set_param_oid(oids, idx, roid);
            } else if let Some(idx) = placeholder_index(right) {
                let loid = infer_expr_oid(catalog, aliases, left);
                set_param_oid(oids, idx, loid);
            } else {
                walk_expr_params(catalog, aliases, left, oids);
                walk_expr_params(catalog, aliases, right, oids);
            }
            let _ = op;
        }
        ast::Expr::AnyOp { left, right, .. } => {
            if let Some(idx) = placeholder_index(right) {
                let arr_oid = match infer_expr_oid(catalog, aliases, left) {
                    20 => 1016, // _int8
                    23 => 1007, // _int4
                    _ => 1009,  // _text
                };
                set_param_oid(oids, idx, arr_oid);
            } else {
                walk_expr_params(catalog, aliases, left, oids);
                walk_expr_params(catalog, aliases, right, oids);
            }
        }
        ast::Expr::Cast {
            expr: inner,
            data_type,
            ..
        } => {
            let cast_oid = pg_oid_for_data_type(data_type);
            bind_expr_to_oid(catalog, aliases, inner, cast_oid, oids);
        }
        ast::Expr::Nested(e)
        | ast::Expr::UnaryOp { expr: e, .. }
        | ast::Expr::IsNull(e)
        | ast::Expr::IsNotNull(e)
        | ast::Expr::IsTrue(e)
        | ast::Expr::IsFalse(e) => walk_expr_params(catalog, aliases, e, oids),
        ast::Expr::Between {
            expr: e, low, high, ..
        } => {
            let eoid = infer_expr_oid(catalog, aliases, e);
            bind_expr_to_oid(catalog, aliases, low, eoid, oids);
            bind_expr_to_oid(catalog, aliases, high, eoid, oids);
        }
        ast::Expr::In { expr: e, target, .. } => {
            let eoid = infer_expr_oid(catalog, aliases, e);
            match target {
                ast::InTarget::List(list) => {
                    for it in list {
                        bind_expr_to_oid(catalog, aliases, it, eoid, oids);
                    }
                }
                ast::InTarget::Subquery(q) => walk_query_params(catalog, q, oids),
                _ => {}
            }
        }
        ast::Expr::Like { expr: e, pattern, .. } | ast::Expr::ILike { expr: e, pattern, .. } => {
            walk_expr_params(catalog, aliases, e, oids);
            bind_expr_to_oid(catalog, aliases, pattern, 25, oids);
        }
        ast::Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            if let Some(o) = operand {
                walk_expr_params(catalog, aliases, o, oids);
            }
            for c in conditions {
                walk_expr_params(catalog, aliases, &c.condition, oids);
                walk_expr_params(catalog, aliases, &c.result, oids);
            }
            if let Some(el) = else_result {
                walk_expr_params(catalog, aliases, el, oids);
            }
        }
        ast::Expr::Exists { subquery, .. } | ast::Expr::Subquery(subquery) => {
            walk_query_params(catalog, subquery, oids);
        }
        ast::Expr::Function(f) => {
            if let ast::FunctionArguments::List(l) = &f.args {
                for a in &l.args {
                    if let ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e))
                    | ast::FunctionArg::Named {
                        arg: ast::FunctionArgExpr::Expr(e),
                        ..
                    } = a
                    {
                        walk_expr_params(catalog, aliases, e, oids);
                    }
                }
            }
        }
        _ => {}
    }
}

fn pg_oid_for_data_type(dt: &ast::DataType) -> u32 {
    if let ast::DataType::Array(elem_def) = dt {
        let inner = match elem_def {
            ast::ArrayElemTypeDef::AngleBracket(t)
            | ast::ArrayElemTypeDef::SquareBracket(t, _)
            | ast::ArrayElemTypeDef::Parenthesis(t)
            | ast::ArrayElemTypeDef::ParenthesisNotNull(t)
            | ast::ArrayElemTypeDef::Qualified(t, _) => Some(t.as_ref()),
            ast::ArrayElemTypeDef::None => None,
        };
        if let Some(t) = inner {
            return match SqlType::from_ast(t) {
                SqlType::BigInt => 1016,
                SqlType::Int => 1007,
                _ => 1009,
            };
        }
        return 1009;
    }
    SqlType::from_ast(dt).pg_oid()
}

fn walk_table_factor_params(catalog: &Catalog, factor: &TableFactor, oids: &mut [u32]) {
    let empty_aliases = BTreeMap::new();
    match factor {
        TableFactor::Derived { subquery, .. } => walk_query_params(catalog, subquery, oids),
        TableFactor::UNNEST { array_exprs, .. } => {
            for e in array_exprs {
                walk_expr_params(catalog, &empty_aliases, e, oids);
            }
        }
        TableFactor::Table {
            args: Some(targs), ..
        } => {
            for a in &targs.args {
                if let ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e))
                | ast::FunctionArg::Named {
                    arg: ast::FunctionArgExpr::Expr(e),
                    ..
                } = a
                {
                    walk_expr_params(catalog, &empty_aliases, e, oids);
                }
            }
        }
        TableFactor::NestedJoin {
            table_with_joins, ..
        } => {
            walk_table_factor_params(catalog, &table_with_joins.relation, oids);
            for j in &table_with_joins.joins {
                walk_table_factor_params(catalog, &j.relation, oids);
            }
        }
        _ => {}
    }
}

fn walk_query_params(catalog: &Catalog, q: &Query, oids: &mut [u32]) {
    if let Some(with) = &q.with {
        for cte in &with.cte_tables {
            walk_query_params(catalog, &cte.query, oids);
        }
    }
    match q.body.as_ref() {
        ast::SetExpr::Select(sel) => {
            let mut aliases = BTreeMap::new();
            for twj in &sel.from {
                collect_from_aliases(twj, &mut aliases);
                walk_table_factor_params(catalog, &twj.relation, oids);
                for j in &twj.joins {
                    walk_table_factor_params(catalog, &j.relation, oids);
                    if let ast::JoinOperator::Join(ast::JoinConstraint::On(e))
                    | ast::JoinOperator::Inner(ast::JoinConstraint::On(e))
                    | ast::JoinOperator::Left(ast::JoinConstraint::On(e))
                    | ast::JoinOperator::LeftOuter(ast::JoinConstraint::On(e))
                    | ast::JoinOperator::Right(ast::JoinConstraint::On(e))
                    | ast::JoinOperator::RightOuter(ast::JoinConstraint::On(e))
                    | ast::JoinOperator::FullOuter(ast::JoinConstraint::On(e)) = &j.join_operator
                    {
                        walk_expr_params(catalog, &aliases, e, oids);
                    }
                }
            }
            for item in &sel.projection {
                match item {
                    SelectItem::UnnamedExpr(e)
                    | SelectItem::ExprWithAlias { expr: e, .. }
                    | SelectItem::ExprWithAliases { expr: e, .. } => {
                        walk_expr_params(catalog, &aliases, e, oids);
                    }
                    _ => {}
                }
            }
            if let Some(w) = &sel.selection {
                walk_expr_params(catalog, &aliases, w, oids);
            }
            if let Some(h) = &sel.having {
                walk_expr_params(catalog, &aliases, h, oids);
            }
        }
        ast::SetExpr::SetOperation { left, right, .. } => {
            if let ast::SetExpr::Select(s) = left.as_ref() {
                let mut aliases = BTreeMap::new();
                for twj in &s.from {
                    collect_from_aliases(twj, &mut aliases);
                }
                if let Some(w) = &s.selection {
                    walk_expr_params(catalog, &aliases, w, oids);
                }
            }
            if let ast::SetExpr::Select(s) = right.as_ref() {
                let mut aliases = BTreeMap::new();
                for twj in &s.from {
                    collect_from_aliases(twj, &mut aliases);
                }
                if let Some(w) = &s.selection {
                    walk_expr_params(catalog, &aliases, w, oids);
                }
            }
        }
        ast::SetExpr::Update(stmt) | ast::SetExpr::Insert(stmt) | ast::SetExpr::Delete(stmt) => {
            infer_stmt_param_oids(catalog, stmt, oids);
        }
        _ => {}
    }
    if let Some(ast::LimitClause::LimitOffset { limit, offset, .. }) = &q.limit_clause {
        if let Some(l) = limit
            && let Some(idx) = placeholder_index(l)
        {
            set_param_oid(oids, idx, 20);
        }
        if let Some(o) = offset
            && let Some(idx) = placeholder_index(&o.value)
        {
            set_param_oid(oids, idx, 20);
        }
    }
}

fn infer_stmt_param_oids(catalog: &Catalog, stmt: &Statement, oids: &mut [u32]) {
    match stmt {
        Statement::Query(q) => walk_query_params(catalog, q, oids),
        Statement::Insert(ins) => {
            let tbl = match &ins.table {
                TableObject::TableName(n) => obj_name_last(n),
                _ => return,
            };
            let Some(meta) = catalog.tables.get(&tbl) else {
                return;
            };
            let mut aliases = BTreeMap::new();
            aliases.insert(tbl.clone(), tbl);
            let target_cols: Vec<String> = if ins.columns.is_empty() {
                meta.columns.clone()
            } else {
                ins.columns.iter().map(obj_name_last).collect()
            };
            if let Some(src) = &ins.source {
                match src.body.as_ref() {
                    ast::SetExpr::Values(v) => {
                        for row in &v.rows {
                            for (i, expr) in row.content.iter().enumerate() {
                                if let Some(col) = target_cols.get(i) {
                                    let expected = meta.col_type(col).pg_oid();
                                    bind_expr_to_oid(catalog, &aliases, expr, expected, oids);
                                }
                            }
                        }
                    }
                    ast::SetExpr::Select(sel) => {
                        let mut sel_aliases = aliases.clone();
                        for twj in &sel.from {
                            collect_from_aliases(twj, &mut sel_aliases);
                        }
                        for (i, item) in sel.projection.iter().enumerate() {
                            if let Some(col) = target_cols.get(i)
                                && let SelectItem::UnnamedExpr(e)
                                | SelectItem::ExprWithAlias { expr: e, .. }
                                | SelectItem::ExprWithAliases { expr: e, .. } = item
                            {
                                let expected = meta.col_type(col).pg_oid();
                                bind_expr_to_oid(catalog, &sel_aliases, e, expected, oids);
                            }
                        }
                        walk_query_params(catalog, src, oids);
                    }
                    _ => walk_query_params(catalog, src, oids),
                }
            }
            if let Some(OnInsert::OnConflict(oc)) = &ins.on
                && let OnConflictAction::DoUpdate(du) = &oc.action
            {
                for assign in &du.assignments {
                    if let Ok(col) = assignment_col(&assign.target) {
                        let expected = meta.col_type(&col).pg_oid();
                        bind_expr_to_oid(catalog, &aliases, &assign.value, expected, oids);
                    }
                }
                if let Some(w) = &du.selection {
                    walk_expr_params(catalog, &aliases, w, oids);
                }
            }
        }
        Statement::Update(upd) => {
            let Ok((tbl, alias)) = extract_target_table(&upd.table) else {
                return;
            };
            let Some(meta) = catalog.tables.get(&tbl) else {
                return;
            };
            let mut aliases = BTreeMap::new();
            aliases.insert(tbl.clone(), tbl.clone());
            if let Some(a) = alias {
                aliases.insert(a, tbl);
            }
            if let Some(UpdateTableFromKind::AfterSet(ts) | UpdateTableFromKind::BeforeSet(ts)) =
                &upd.from
            {
                for twj in ts {
                    collect_from_aliases(twj, &mut aliases);
                }
            }
            for assign in &upd.assignments {
                if let Ok(col) = assignment_col(&assign.target) {
                    let expected = meta.col_type(&col).pg_oid();
                    bind_expr_to_oid(catalog, &aliases, &assign.value, expected, oids);
                }
            }
            if let Some(w) = &upd.selection {
                walk_expr_params(catalog, &aliases, w, oids);
            }
        }
        Statement::Delete(del) => {
            let from_tables = match &del.from {
                FromTable::WithFromKeyword(t) | FromTable::WithoutKeyword(t) => t,
            };
            let mut aliases = BTreeMap::new();
            for twj in from_tables {
                collect_from_aliases(twj, &mut aliases);
            }
            if let Some(w) = &del.selection {
                walk_expr_params(catalog, &aliases, w, oids);
            }
        }
        _ => {}
    }
}

fn decode_pg_binary_int8_array(raw: &[u8]) -> String {
    if raw.len() < 12 {
        return "{}".into();
    }
    let ndim = i32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]);
    if ndim <= 0 {
        return "{}".into();
    }
    let mut pos = 12 + (ndim as usize) * 8;
    let mut elems = Vec::new();
    while pos + 4 <= raw.len() {
        let len = i32::from_be_bytes([raw[pos], raw[pos + 1], raw[pos + 2], raw[pos + 3]]);
        pos += 4;
        if len == 8 && pos + 8 <= raw.len() {
            let v = i64::from_be_bytes(raw[pos..pos + 8].try_into().unwrap_or([0; 8]));
            elems.push(v.to_string());
            pos += 8;
        } else if len > 0 {
            pos = (pos + len as usize).min(raw.len());
        }
    }
    format!("{{{}}}", elems.join(","))
}

fn decode_pg_binary_int4_array(raw: &[u8]) -> String {
    if raw.len() < 12 {
        return "{}".into();
    }
    let ndim = i32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]);
    if ndim <= 0 {
        return "{}".into();
    }
    let mut pos = 12 + (ndim as usize) * 8;
    let mut elems = Vec::new();
    while pos + 4 <= raw.len() {
        let len = i32::from_be_bytes([raw[pos], raw[pos + 1], raw[pos + 2], raw[pos + 3]]);
        pos += 4;
        if len == 4 && pos + 4 <= raw.len() {
            let v = i32::from_be_bytes(raw[pos..pos + 4].try_into().unwrap_or([0; 4]));
            elems.push(v.to_string());
            pos += 4;
        } else if len > 0 {
            pos = (pos + len as usize).min(raw.len());
        }
    }
    format!("{{{}}}", elems.join(","))
}
