# Alakir TODO

## Deploy & Operations

- **Fix `deploy-aws` delayed self-switch `PATH` on NixOS (`flake.nix`)**
  - In `flake.nix` (`deployAwsPkg`), the delayed self-switch runs `systemd-run --on-active=3 ... /bin/sh -c '... /run/current-system/sw/bin/nixos-rebuild switch --flake /etc/nixos#alakir ...'` without `/run/current-system/sw/bin` in `PATH`, causing `nixos-rebuild switch` to fail on the node that hosted the `deploy-aws` job (peers switch cleanly over login SSH).
  - Fix by setting `PATH=/run/current-system/sw/bin:/nix/var/nix/profiles/default/bin:/usr/bin:/bin` inside the `systemd-run` command (or `-E PATH=...`) and logging output to journald.

## Mini-Neon Storage & Indexing Improvements

0. **Flip `PeerFrame` sender from JSON to CBOR (follow-up after rolling deploy)**
   - `neon_compute.rs` now performs incremental `HeapPage` tail append on `INSERT` (`append_table_rows_to_staged`), `peer.rs` already decodes both `0x01 || CBOR` and JSON with `128 MiB` max frames & size-scaled write timeouts, and `neon_backend.rs` scales Safekeeper commit deadlines.
   - Once all cluster nodes are running this release, flip `PeerMesh::send` in `peer.rs` from `serde_json::to_vec` to `encode_peer_frame_cbor` for ~3.5× smaller Raft WAL frames with zero downtime.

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
