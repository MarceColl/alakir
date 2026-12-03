# Alakir TODO

## Mini-Neon Storage & Indexing Improvements

0. **Incremental HeapPage append on `INSERT` & binary CBOR peer frames (HIGH PRIORITY)**
   - Currently `write_table_rows_to_staged` re-packs all rows of a table starting from block 0 on every `INSERT`, and `peer.rs` serializes `PeerFrame` (including Safekeeper `AppendEntries` carrying 4 KiB page images) as JSON (~3.5× bloat + 32 MiB `MAX_FRAME_BYTES` + 500ms write timeout).
   - Append newly inserted rows only to the tail `HeapPage` (emitting WAL `PageImage` records strictly for dirty pages), and switch `PeerFrame` wire encoding from JSON to CBOR (with magic-byte backwards-compat fallback) so tables with 500k+ rows (like full 211k-entry JMdict) replicate smoothly in small WAL frames.

1. **Incremental index maintenance on DML (HIGH PRIORITY)**
   - Today, `INSERT` / `UPDATE` / `DELETE` on an indexed table rebuilds the table's secondary indexes from all rows in the table (`O(N)` per write), making single-row writes on large indexed tables significantly slower than PostgreSQL even though indexed point lookups (`IndexScan`) are fast.
   - Replace full rebuilds with delta patching:
     - `INSERT`: insert `(key, row_id)` into each affected index (enforcing `UNIQUE` before mutating heap/other indexes).
     - `DELETE`: remove `(old_key, row_id)` from each affected index.
     - `UPDATE`: skip indexes whose indexed columns did not change (HOT-style optimization); otherwise remove `(old_key, row_id)` and insert `(new_key, row_id)`.
   - Keep transactional rollback / savepoint atomicity and validate with the existing `neon_index_pbt` + `kinoko/postgres` DDL/index chaos suite.

2. **Paged B+Tree index storage on 4 KiB Mini-Neon pages**
   - Store index nodes as 4 KiB Mini-Neon pages (`PageId(index_rel, blkno)`) instead of a single monolithic serialized index structure so mutations only emit `WalRecord::PageImage` for dirty leaf/split pages.
   - Bounds memory usage via the existing PageServer LRU cache and reduces WAL amplification on large tables.

3. **Index-only scans & `ORDER BY` / range optimizations**
   - Support index-only scans (and `CREATE INDEX ... INCLUDE (...)` covering columns) to avoid heap page lookups when all referenced columns are present in the index.
   - Support composite prefix + trailing range predicates (`WHERE a = $1 AND b >= $2 AND b < $3`) and `ORDER BY ... [ASC|DESC] LIMIT k` directly from index order without sorting the full result set.
   - Support `IS NULL` / `IS NOT NULL` and `IN (...)` multi-probe index scans.

4. **Partial & expression indexes**
   - Support `CREATE [UNIQUE] INDEX ... ON tbl (expr) WHERE predicate` and planner predicate-implication matching.

5. **Statistics & cost-based planner (`ANALYZE`)**
   - Track per-table row counts, per-column MCVs / distinct estimates, and choose between `IndexScan` and `SeqScan` by estimated page cost rather than pure heuristics.
