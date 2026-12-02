# Mini-Neon (Managed Postgres & Shared Page Engine)

Mini-Neon is Alakir's pure-Rust separated-storage engine built directly on **Layer 0 (S3)** and **Layer 1 (Multi-Raft + Chubby Fencing)**. It powers **Managed Postgres** and also serves as the underlying page/LSM engine for **Durable Objects**.

---

## 1. Architecture & Write/Read Path

```
Client (`psql` / `pgwire` v3 / `Cmd::QueryDb`)
        │
        ▼
Stateless SQL Compute (`neon_compute.rs` / `neon_sql.rs` / `neon_pgwire.rs`)
   • Holds Chubby `Lease("pg/<db>/<branch>")` with monotonic `fence_token`
   • Local LRU buffer pool + LSN-versioned PK/UNIQUE `IndexScan` cache
   • Scale-to-zero suspend on idle (`idle_suspend_ms`) + wake-on-connect
        │                                    ▲
        │ Fenced WAL (`WalEntry` + token)    │ `GetPage(rel, blkno, read_lsn)`
        ▼                                    │
Multi-Raft Safekeeper (`safekeeper.rs`) ──► LSM PageServer (`pageserver.rs`)
   • 40 B `WalHorizon` Raft snapshot         • Compact `ALKR\x01` binary Delta/Image layers
   • Rejects `fence_token < max_fence_token` • O(1) CoW branching (`fork_lsn` parent chain)
   • Compacts Raft log past S3 horizon       • Branch-safe auto-GC + fail-closed `gc_cutoff_lsn`
                                             │
                                             ▼
                                   S3 Immutable Layer Store
```

---

## 2. Storage Engine Invariants

### Compact Binary Layer Codec (`ALKR\x01`)
- Immutable `DeltaLayer` and `ImageLayer` objects use a compact binary format (`ALKR\x01` magic + version) with zero-trimmed 4 KiB page images, while retaining backward-compatible decoding for legacy JSON layers.
- Zero-trimmed WAL `PageImage`s and `DROP TABLE` / `DROP SCHEMA` page reclamation (`TruncateRel` + zeroed-page omission on compaction) keep S3 storage strictly proportional to `O(live_data)`.

### O(1) Copy-on-Write Branching & Time Travel
- Creating a branch commits only a metadata record (`PgBranch { parent, fork_lsn }`) in Core Raft — zero page copies.
- `GetPage(rel, blkno, read_lsn)` walks the branch's local layers, then falls back to `parent` at `min(read_lsn, fork_lsn)` recursively.
- `AT LSN <n>` reads reconstruct exact historical pages as long as `n >= gc_cutoff_lsn`.

### Branch-Safe Auto-GC & Fail-Closed `gc_cutoff_lsn`
- Background compaction in `sync_s3_and_compact` computes the safe GC horizon strictly below:
  1. Every active child branch's `fork_lsn`, and
  2. The retained PITR window (2 `ImageLayer`s).
- **Publish-before-delete:** The updated timeline index carrying the new `gc_cutoff_lsn` is durably written to S3 *before* deleting unreachable layer objects.
- **Fail-closed reads:** Any `GetPage@LSN` request with `lsn < gc_cutoff_lsn` returns `PageServerError::LsnGarbageCollected` — it **never** silently falls through to all-zero pages. Autocommit compute reads transparently catch `LsnGarbageCollected` and retry on the latest snapshot.

---

## 3. Stateless SQL Engine (`neon_sql.rs` & `neon_pgwire.rs`)

- **Protocol:** `pgwire` v3 (`Simple` + `Extended` query protocols, `psql`, `pgx`, `tokio-postgres`, `libpq`), database/branch routing via `<db>` or `<db>/<branch>`.
- **Transactions:** Full ACID `BEGIN` / `COMMIT` / `ROLLBACK` / `SAVEPOINT` with optimistic concurrency (`expected_lsn`) and SQLSTATE `40001` serialization conflict detection.
- **Targeted Loading & Indexing:**
  - Queries load only referenced tables (never full-database scans).
  - `UniqueKeyIndex` enforces PK/UNIQUE constraints on writes.
  - **LSN-versioned PK/UNIQUE `IndexScan` cache:** Keyed by `(db, branch, rel_id, read_lsn)` for committed snapshots (automatically bypassed inside dirty transactions and invalidated on `wipe_buffer_pool`), verified equivalent to `SeqScan` in PBTs and Kinoko DST.
- **Join & Filter Execution:**
  - `O(N + M)` Hash Join supporting `INNER`, `LEFT`, `RIGHT`, `FULL`, `NATURAL`, and `USING` equi-joins.
  - Single-table `WHERE` predicate pushdown before joins.
  - Greedy connected comma-join ordering to avoid accidental Cartesian blowups.
  - Real `EXPLAIN` output showing `IndexScan`, `SeqScan`, `HashJoin`, and pushed-down filters.

---

## 4. Planned Extensions (Next Slice)

- **Secondary & Partial Indexes (`CREATE INDEX`):** Persist secondary index definitions in catalog + LSN-versioned secondary/partial `IndexScan` (required for read-heavy dictionary/lookup workloads like JMdict's `lexical_forms_expression_lookup`).
- **Parameterized `Cmd::QueryDb`:** Accept bound parameters alongside SQL strings in the Wasm SDK so actors never interpolate untrusted input into SQL.
- **Binary Raft WAL:** Switch `GenericWalStore` (`raft.wal`) from JSON to binary framing so Safekeeper WAL drops ~3.5× on disk and over the peer mesh.
