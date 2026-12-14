# knn_review: known issues

Each issue has an id. A test that fails because of an issue starts with

    --let $knn_issue = KNN-n <short title>
    --source suite/knn_review/include/known_issue.inc

so a run reports it as skipped with the id. To check whether an issue is
fixed, run its tests with `KNN_REVIEW_ALL=1` in the environment; when they
pass, remove the two lines (and the entry in the generator's KNOWN_ISSUES) and
mark the issue fixed here.

🟢 fixed, 🔴 open, 🟡 known behaviour or moved to NYI, ⚪ obsolete.

The ids say KNN because the suite tests with KNN indexes, but many issues are
not specific to them. Scope says where an issue is:

- Custom index: any custom index type (the server's custom index code).
- Column store: custom columns stored in a column store, with or without an
  index.
- KNN scan: the KNN scan and its optimizer path.
- HNSW: vsql-vector's HNSW index.
- Upstream InnoDB: stock InnoDB code, found while testing custom indexes.

| Id | Title | Scope | Status | Tests |
|---|---|---|---|---|
| KNN-1 | Locking KNN read at REPEATABLE READ fails with ER 3219 (range lock) | KNN scan | 🟢 fixed by #1649 | locking/insert_select, locking/lock_wait_rr, locking/repeatable_read, select_plan/locking_repeatable_read |
| KNN-2 | UPDATE of the primary key crashes: old index entry built with a new column reference | Custom index | 🟢 fixed by the DML PRs #1640 to #1647 | update/pk_update |
| KNN-3 | A KNN scan that stops early never ends its extension cursor | KNN scan | 🟢 fixed by #1650 | select_correctness/cursor_leak |
| KNN-4 | A KNN scan skips NULL vectors the plain query fails on (result depends on the plan) | KNN scan | 🔴 open | select_correctness/null_vectors_knn_scan |
| KNN-5 | A profile can bind more than one ORDER function; a KNN scan then ranks by the first, not the query's | KNN scan | 🔴 open | select_correctness/order_function |
| KNN-6 | A RANGE_SCAN custom index rejects an equality read with ER 3219 (end range) | Custom index | 🟡 avoided by #1649: no range read is planned; range reads still unsupported | select_correctness/range_read |
| KNN-7 | A window function under a KNN ORDER BY ... LIMIT sees only LIMIT rows (wrong result) | KNN scan | 🔴 open | select_correctness/window_under_knn_limit, hnsw_window_under_knn_limit |
| KNN-8 | A HAVING clause stops the KNN scan (plan only, rows correct) | KNN scan | 🔴 open | select_plan/having |
| KNN-9 | Unlocking a row rejected by WHERE in a READ COMMITTED locking KNN read crashes | KNN scan | 🟢 fixed by #1646 | locking/unlock_row |
| KNN-10 | CHECK TABLE reports a custom index corrupt (0 entries) and marks it corrupted | Custom index | 🔴 open | ddl/check_table |
| KNN-11 | Building a custom index from existing rows crashes (custom_column.cc old_index != nullptr) | Custom index | 🟡 moved to NYI-4, #1391 | ddl/create_index_populated, ddl/recreate_index, ddl/table_rebuild, ddl/primary_key_change |
| KNN-12 | After RENAME TABLE a KNN query fails (index_init() called for a KNN scan) | KNN scan | 🟢 fixed by #1544 (main #1541) | ddl/rename_table, ddl/alter_rename_table, ddl/rename_drop_uninstall |
| KNN-13 | Entries invisible to the reader use up the KNN LIMIT (too few rows) | KNN scan | 🟢 fixed by #1646 | rollback/other_session_insert, rollback/snapshot_insert |
| KNN-14 | An MVCC_VISIBILITY index shows a row committed after the reader's snapshot (phantom) | Custom index | ⚪ obsolete | (tests removed) |
| KNN-15 | A READ COMMITTED locking KNN read drops rows whose entry is current | KNN scan | 🟢 fixed by #1645 and #1646 | locking/current_entry_pk, locking/current_entry_btree, locking/read_committed |
| KNN-16 | VEF_INDEX_CAP_APPROXIMATE has the same bit as VEF_INDEX_CAP_KNN | Custom index | 🟢 fixed by #1481 | unit test index_capability_bits-t |
| KNN-17 | UPDATE of a column-store column in an intrinsic temporary table crashes (write_trx_id of trx 0) | Column store | 🟢 fixed | villagesql/extension/vsql-storage-test/storage_intrinsic_table (not skipped) |
| KNN-18 | INSERT of a vsql-vector SVECTOR into an intrinsic temporary table crashes (write_trx_id of trx 0) | Column store | 🟢 fixed | villagesql/extension/vsql-storage-test/storage_intrinsic_table (not skipped) |
| KNN-19 | A column store created in the temporary tablespace gets a root page with stale bytes (vsql-vector asserts) | Column store | 🟢 fixed | villagesql/extension/vsql-storage-test/storage_intrinsic_table, storage_temp_table (not skipped) |
| KNN-20 | DROP TABLE and TRUNCATE TABLE do not call the custom index drop callback (file-per-table) | Custom index | 🔴 open | ddl/drop_table_entries, ddl/truncate_entries |
| KNN-21 | CREATE INDEX ... USING EXTENDED on a temporary table is refused with a misleading message | Custom index | 🔴 open, #1392 | ddl/temporary_table (records the current message) |
| KNN-22 | A REPEATABLE READ locking KNN read takes no gap locks, so another session can insert a phantom | KNN scan | 🔴 open | locking/phantom_for_update, locking/phantom_for_share |
| KNN-23 | EXPLAIN of a KNN-ordered DELETE or UPDATE shows a plain index scan | KNN scan | 🔴 open, #1382 | select_plan/dml_explain |
| KNN-24 | With an HNSW index, entries a READ COMMITTED locking KNN read rejects use up the LIMIT (too few rows) | HNSW | 🔴 open, #1398 | locking/hnsw_current_entry_after_change, locking/hnsw_lock_wait_then_delete, locking/hnsw_lock_wait_then_vector_update |
| KNN-25 | Restart after a crash asserts in redo recovery on a PK mapping B-tree record | Custom index | 🟢 fixed by #1654 and #1655 | rollback/hnsw_crash_recovery |
| KNN-26 | With an HNSW index and most rows deleted, a KNN query returns too few rows | HNSW | 🟢 fixed by vsql-vector #101 | delete/hnsw_many_deleted |
| KNN-27 | With an HNSW index, after purge a KNN query can return wrong rows or too few rows | HNSW | 🟡 known purge behaviour, tuning planned | delete/hnsw_purge_scattered, hnsw_purge_locking, hnsw_purge_locking_stress, hnsw_purge_then_restart |
| KNN-28 | Rollback at recovery of a prepared transaction that changed an HNSW index fails | Custom index | 🟢 fixed by #1656 | rollback/hnsw_recovery_prepared_rollback, hnsw_recovery_prepared_rollback_insert, hnsw_recovery_prepared_rollback_delete |
| KNN-29 | Purge of an HNSW node that links parts of the graph makes other rows unreachable | HNSW | 🔴 open (reopened; the restart part is fixed by #1693) | delete/hnsw_purge_restart (fails about 1 run in 20) |
| KNN-30 | A KNN scan crashes on a prepared statement parameter that is not a valid SVECTOR | KNN scan | 🔴 open, fix in #1675 | select_correctness/hnsw_bad_query_param |
| KNN-31 | Purge run again after a restart asserts on the custom index entry of a row that reused the slot | Custom index | 🔴 open, fix in #1781 (indexes with an entry reference; the rest is KNN-45) | delete/hnsw_purge_again_after_restart |
| KNN-32 | A primary key UPDATE that waits for a lock delete-marks the old row's column store values twice | Column store | 🔴 open | locking/hnsw_pk_update_lock_wait_rollback, hnsw_pk_update_lock_wait_commit |
| KNN-33 | A READ UNCOMMITTED read of a row being inserted fetches its column store value from an unset reference | Column store | 🔴 open | select_correctness/svector_read_uncommitted_insert |
| KNN-34 | With an HNSW index, DISTINCT under a KNN ORDER BY ... LIMIT returns too few rows | HNSW | 🔴 open | select_correctness/hnsw_distinct_under_knn_limit |
| KNN-35 | Purge of a deleted row removes a new row that reused its primary key | Column store | 🔴 open, fix in #1696 | delete/purge_reuse_primary_key (the test of #1696) |
| KNN-36 | A KNN scan at READ UNCOMMITTED does not see uncommitted changes | KNN scan | 🔴 open, #1697 | locking/read_uncommitted |
| KNN-37 | An insert that waits for a lock on the mapping B-tree adds the entry to the custom index twice | Custom index | 🔴 open | (villagesql/extension/vsql-knn-index-test knn_insert_lock_wait, on tomas/stress-knn-20261125) |
| KNN-38 | An UPDATE of the indexed column that waits for a lock delete-marks the old custom index entry twice | Custom index | 🔴 open | (villagesql/extension/vsql-knn-index-test knn_update_lock_wait, on tomas/stress-knn-20261125) |
| KNN-39 | Rollback frees the vector of a deleted row whose delete purge has not processed | Custom index | 🔴 open | delete/hnsw_purge_after_rollback_reuse (needs a debug point from tomas/stress-knn-20261125) |
| KNN-40 | A locking read of a record delete-marked by a committing transaction asserts in row_vers_find_matching (debug only) | Upstream InnoDB | 🔴 open | (villagesql/extension/vsql-knn-index-test innodb_commit_missing_history, on tomas/knn40-repro) |
| KNN-41 | Recovery cannot roll back an insert killed before its column store write (row0undo.cc:437) | Custom index | 🔴 open | (villagesql/extension/vsql-knn-index-test knn_recovery_rollback_empty_ref, on tomas/knn-review-on-deb23-main) |
| KNN-42 | A READ UNCOMMITTED scan into the record buffer asserts on a row whose column store value is not written yet | Column store | 🔴 open | (villagesql/extension/vsql-knn-index-test knn_read_uncommitted_record_buffer, on tomas/knn-review-on-deb23-main) |
| KNN-44 | An insert that reuses a delete-marked record never frees the old column store value | Column store | 🔴 open, fix on tomas/knn-review-on-deb23-main | (villagesql/extension/vsql-storage-test storage_reuse_old_value, on tomas/knn-review-on-deb23-main) |
| KNN-45 | Purge run again after a restart asserts on the mapping B-tree record of a row that reused the column reference (index without an entry reference) | Custom index | 🔴 open, fix on tomas/knn-review-on-deb23-main | (delete/purge_again_after_restart, on tomas/knn-review-on-deb23-main) |
| KNN-46 | A crash between the custom index insert and its mapping B-tree insert leaves an entry whose value rollback frees | Custom index | 🔴 open | rollback/hnsw_crash_before_mapping_insert (needs the debug point villagesql_crash_after_custom_index_insert, uncommitted on tomas/knn-review-on-deb23-main) |

## Not implemented yet

On deb/custom-index/26 only INSERT and UPDATE of non-indexed columns worked on
a table with a KNN index, and tests of the rest were skipped with an NYI id.
deb/custom-index/40 implements DML, so these tests run again; a failure in
them is now a bug and gets a KNN id. On 25df4f5 all of them pass. NYI-4 is
still not implemented on /40.

| Id | Not implemented on /26 | Tests |
|---|---|---|
| NYI-1 | DELETE, including the index-entry removal when an INSERT is rolled back | delete/* (5), rollback/rollback_insert, rollback_delete, other_session_delete, snapshot_delete |
| NYI-2 | UPDATE of the indexed vector | update/vector_update, rollback/rollback_vector_update, other_session_vector_update |
| NYI-3 | UPDATE of the primary key (see KNN-2 for the crash it gave) | update/pk_update, rollback/rollback_pk_update |
| NYI-4 | Building a custom index over existing rows (CREATE INDEX on a populated table, table rebuild). Still not implemented on /40: Deb's own knn_create_index_populated is disabled (4c3da82). See KNN-11 for the crash. Tracked by #1391 | ddl/create_index_populated, ddl/recreate_index, ddl/table_rebuild, ddl/primary_key_change |

## KNN-1: Locking KNN read at REPEATABLE READ fails with ER 3219 (range lock)

- Fixed by #1649 (Custom Index: Optimizer KNN for DML), which removes the
  range-lock rejection that #1480 added: its tests pass. A locking KNN read at
  REPEATABLE READ now takes no gap locks (KNN-22).
- Seen on: deb/custom-index/26 (0094de4), with 528c6ad.
- Earlier name: D6′.
- Symptom: `ERROR 3219 (HY000): InnoDB: Custom type operation failed`; server
  log: `Custom index doesn't support Secondary index range lock.`
- Cause: try_knn_order plans the KNN scan for a locking read at REPEATABLE
  READ. row_search_mvcc passes `set_also_gap_locks` (true for every locking
  read above READ COMMITTED) as `range_lock` to `Custom_index::row_search`, and
  `check_row_search_conditions` rejects it before the scan begins.
- Reached by: `SELECT ... FOR SHARE / FOR UPDATE`, and `INSERT ... SELECT`
  (its SELECT reads with shared locks at REPEATABLE READ).
- Repro: `INSERT INTO t_out SELECT id FROM t ORDER BY kvec_l2_distance(v,
  '[1,0,0,0]') LIMIT 2;` at the default isolation level.
- Expected: the nearest rows, locked with record locks (no gap locks).
- EXPLAIN shows the KNN scan (plan_uses_knn 1) while the query fails before
  any scan runs (knn_scan_ran 0, error 3219).

## KNN-2: UPDATE of the primary key crashes: old index entry built with a new column reference

- Moved to NYI-3: UPDATE of the primary key is not implemented yet. Kept as
  a finding for when it is.

- Seen on: deb/custom-index/26 (0094de4), with 528c6ad. Debug build.
- Symptom: assertion at `row0upd.cc:2337` in `row_upd_sec_index_entry_low`;
  server log: `Record in index idx_v of table test.t was not found on update`.
- Repro: `UPDATE t SET id = 100 WHERE id = 1;` on the standard 8-row table.
- What the log shows: the entry searched is `{col_ref 0x10, pk 1}`; row 1's
  entry is `{col_ref 0x08, pk 1}` (the 8 rows hold 0x08 to 0x0f). 0x10 is the
  next unused column reference, so the old entry appears to be built from the
  new copy of the vector rather than the old row.
- Related: the DELETE crash (earlier D1) asserts at the same place, but there
  the rebuilt entry equals the stored one and the search compares only one
  field. This one would fail even with that fixed. Not yet confirmed in code.

## KNN-3: A KNN scan that stops early never ends its extension cursor

- Fixed by #1650 (Custom Index: InnoDB fixes), which ends the cursor at the
  end of the scan and before a new one opens: the test passes (no cursor left
  open).
- Seen on: deb/custom-index/26 (0094de4), with 528c6ad.
- Symptom: after three `... LIMIT 1` KNN queries on a 3-row table,
  `kvec_open_cursors()` is 3 higher than before (expected 0). A scan that
  reads to the end (LIMIT 10) leaves none.
- Cause: `Custom_index::close_cursor()` (the extension's scan_end) runs only
  when row_search reaches the end of the index or fails. A LIMIT smaller than
  the table stops early, and nothing in index_end, reset, close or
  row_prebuilt_free ends the cursor; the next open_cursor overwrites
  `pcur->custom_cursor`.
- Effect: every early-stopped KNN query leaks the extension's cursor state.
- Expected: every cursor a scan opens is ended when the scan ends, however it
  ends.

## KNN-4: A KNN scan skips NULL vectors the plain query fails on (result depends on the plan)

- Still seen on deb/custom-index/40 (25df4f5): same result.
- Seen on: deb/custom-index/26 (0094de4), with 528c6ad.
- Repro: table with rows (1, '[1,0,0,0]'), (2, NULL), (3, '[2,0,0,0]') and a
  kvec_l2 index on v.
  - `SELECT id FROM nv IGNORE INDEX (idx_v) ORDER BY kvec_l2_distance(v,
    '[1,0,0,0]') LIMIT 3` fails: `VDF error in function 'kvec_l2_distance':
    kvec_l2_distance: operand must not be NULL`.
  - The same query through the index returns 1 3.
- Cause: the KNN scan never returns the NULL row, so the distance function is
  never called on it. The plain plan calls it for every row.
- Expected: the same result whichever plan runs. Either the KNN scan is not
  used when the column can hold NULL and the function rejects NULL, or NULL
  handling is defined once (for example, the function returns NULL and NULL
  rows are excluded or ordered consistently).
- Note: pgvector's index scan also leaves out NULL rows, but its distance
  operator returns NULL rather than an error, so a sequential scan does not
  fail there.
- Not a crash or wrong rows among non-NULL vectors; a semantics decision.

## KNN-5: A profile can bind more than one ORDER function; a KNN scan then ranks by the first, not the query's

- Still seen on deb/custom-index/40 (25df4f5): same result.
- Seen on: deb/custom-index/26 (0094de4), with 528c6ad.
- Repro: kvec_multi index (profile kvec_profile_multi binds kvec_l2_distance
  as fn_id 1 and kvec_cos_distance as fn_id 2) on rows
  (1, '[10,1,0,0]'), (2, '[0.5,0.5,0,0]'), (3, '[0,1,0,0]'), (4, '[2,0,0,0]').
  `SELECT id FROM t ORDER BY kvec_cos_distance(v, '[1,0,0,0]') LIMIT 2`
  returns 2 4 (the L2 order) instead of 4 1 (the cosine order, as with the
  index ignored).
- Cause: the optimizer matches the query's function to its binding
  (find_profile_function), but `Custom_index::fill_profile()` sends the fn_id
  of the profile's first ORDER binding whatever the query used. No sort
  follows the KNN scan, so the wrong order is returned.
- Expected: an index ranks by one metric, so a profile binds at most one
  ORDER function (any number of RESTRICT functions). The SDK builder rejects a
  second `with_function<...>(..., FunctionKind::Order)` at compile time, and
  the server rejects a profile with two ORDER bindings when the extension
  registers it (an extension can use the C ABI without the builder). A query
  ordered by another metric uses an index whose profile binds that metric
  (select_plan/two_indexes, select_correctness/two_indexes), or a table scan
  and sort if there is none. With this, the server needs no fn_id from the
  query: the one ORDER binding is the one that matched.
- Wrong results, silently.
- Tests to change with the fix: the test extension's kvec_profile_multi goes,
  and select_correctness/order_function and select_plan/order_function check
  that such a profile is refused.

## KNN-6: A RANGE_SCAN custom index rejects an equality read with ER 3219 (end range)

- Avoided, not fixed: the test passes since #1649 (Custom Index: Optimizer KNN
  for DML), which stops advertising `HA_READ_RANGE` for RANGE_SCAN, so the
  optimizer no longer uses the index for the equality read
  (`disable_custom_keys_for_query`). `check_row_search_conditions` still
  refuses a read with an end range (added in #1482). A RANGE_SCAN index does
  not yet serve keyed reads.
- Seen on: deb/custom-index/26 (0094de4), with 528c6ad, and the test
  extension's kvec_range index type (uncommitted in the deb26 worktree).
- Repro: kvec_range index (capability RANGE_SCAN) on v;
  `SELECT id FROM t FORCE INDEX (idx_v) WHERE v = '[0,1,0,0]'` fails with
  `ERROR 3219 (HY000): InnoDB: Custom type operation failed`; server log:
  `Custom index doesn't support End range condition.`
- Cause: the range optimizer plans a range read on the index, which sets the
  handler's `end_range`; `check_row_search_conditions` in
  storage/innobase/villagesql/custom_index.cc rejects any read with an
  end_range (`TODO(villagesql-indexing): Support end range condition check`).
  An equality is a range with an end key, so every keyed read is refused.
- Expected: an index that advertises RANGE_SCAN serves equality and range
  reads (here: row 2), or the optimizer does not plan a range read the index
  cannot run.
- Note: this is "Custom Index: Range scan capability" (0094de4, the top of
  /26), so range reads look unfinished rather than broken.

## KNN-7: A window function under a KNN ORDER BY ... LIMIT sees only LIMIT rows (wrong result)

- Still seen on deb/custom-index/40 (25df4f5): same result.
- Seen on: deb/custom-index/26 (0094de4), with 528c6ad.
- Repro: standard 8-row table.
  `SELECT id, COUNT(*) OVER () AS total FROM t ORDER BY kvec_l2_distance(v,
  '[1,0,0,0]') LIMIT 2` returns `1 2` / `4 2`; expected `1 8` / `4 8`, which
  is what the same query returns with the index ignored.
- Cause (likely): the KNN scan gets the query's LIMIT, so it stops after 2
  rows, but window functions are computed over all rows before ORDER BY and
  LIMIT apply. A KNN scan may take the LIMIT only when nothing between the
  scan and the LIMIT needs more rows (window functions, and likely also
  aggregation, DISTINCT, GROUP BY, HAVING; those return correct results in
  this suite).
- Now also seen on main 589e7e43088: the KNN scan returns `1 2` / `4 2`,
  IGNORE INDEX `1 8` / `4 8`. The bug was on main before, but hidden: the
  test extension returned every hit and ignored the exact limit. #1651 made it
  stop at an exact limit, which shows the bug. `knn_limit_is_exact()` in
  villagesql/sql/optimizer.cc checks DISTINCT (added by #1651) but not window
  functions.
- With HNSW (vsql-vector main eed4503): `COUNT(*) OVER ()` under `LIMIT 2`
  gives 2, under `LIMIT 2 OFFSET 1` gives 3; expected 8
  (select_correctness/hnsw_window_under_knn_limit).
- Adding `!query_block->has_windows()` to `knn_limit_is_exact()` fixes the
  test extension, which returns every hit when the limit is not exact (tested,
  not committed). It does not fix HNSW: vsql-vector's `begin()` ignores
  `is_limit_exact()` and returns at most LIMIT + OFFSET entries. The ABI says
  only "0 if more rows may be needed"; nothing requires an index to return
  more. Same root cause as KNN-24 and KNN-34 (#1398, fetch beyond the limit).
  Not choosing the KNN scan when the query has a window function would fix
  it for every index.
- Wrong results, silently.

## KNN-8: A HAVING clause stops the KNN scan (plan only, rows correct)

- Still seen on deb/custom-index/40 (25df4f5): same plan.
- Seen on: deb/custom-index/26 (0094de4), with 528c6ad.
- Repro: `SELECT id, kvec_l2_distance(v, '[1,0,0,0]') AS d FROM t
  HAVING d <= 1.3 ORDER BY d LIMIT 10` is planned as a sort; main runs it as a
  KNN scan with the HAVING as a filter. The rows are correct either way
  (select_correctness/shapes).
- Narrowed down: the same query without HAVING (`... AS d FROM t ORDER BY d
  LIMIT 3`) does get the KNN scan (select_plan/knn_used), so the HAVING clause
  is what stops it, not the ORDER BY alias.
- Cause: JOIN::optimize clears the join's limit when there is a HAVING clause
  (sql/sql_optimizer.cc: `if (having_cond || calc_found_rows) m_select_limit =
  HA_POS_ERROR;`), since HAVING may reject rows after the LIMIT-th. That limit
  is what test_if_skip_sort_order passes to try_knn_order, which then gives up
  (villagesql/sql/optimizer.cc: `if (select_limit == HA_POS_ERROR) return
  false;  // KNN requires a limit`). SQL_CALC_FOUND_ROWS has the same effect.
- Possible fix: decide on the query's own LIMIT (the query expression's
  limit), and run the KNN scan without a row cap when HAVING follows it; the
  scan then continues until LIMIT rows pass HAVING. Compare KNN-7, where the
  cap is applied although a window function needs every row.
- Expected: a KNN scan, with HAVING applied to the rows it returns. Under the
  "no KNN when another index serves the WHERE" rule nothing excludes it.
- Performance only.

## KNN-9: Unlocking a row rejected by WHERE in a READ COMMITTED locking KNN read crashes

- Fixed by #1646 (Custom Index: InnoDB DML -3), which stores the clustered
  position: the test passes.
- Seen on: deb/custom-index/26 (0094de4), with 528c6ad. Debug build.
- Repro: READ COMMITTED, standard 8-row table,
  `SELECT id FROM t WHERE pay <> 'a' ORDER BY kvec_l2_distance(v, '[1,0,0,0]')
  LIMIT 2 FOR UPDATE` (the nearest row, 1, fails the WHERE).
- Symptom: assertion in `btr_pcur_t::restore_position`, from
  `row_prebuilt_t::try_unlock` <- `ha_innobase::unlock_row` <-
  `FilterIterator::Read`.
- Cause: at READ COMMITTED the server releases the lock on a row the WHERE
  rejects; try_unlock restores `prebuilt->clust_pcur` to find the record.
  Upstream `row_sel_get_clust_rec_for_mysql()` stores that position for every
  locking read; `Custom_index::fetch_cluster_row()` never calls
  `clust_pcur->store_position()`, so the restore runs on a position that was
  never stored. In a release build it may unlock the wrong record instead.
- Note: locking/read_committed runs the same query after other locking reads
  in the same transaction and passes, presumably because a position stored by
  an earlier read is restored instead (possibly the wrong record). The query as
  the first locking read of the session (locking/unlock_row) crashes.
- Expected: the rejected row's lock is released, the returned rows stay
  locked.

## KNN-10: CHECK TABLE reports a custom index corrupt (0 entries) and marks it corrupted

- Still seen on deb/custom-index/40 (25df4f5): a KNN query after CHECK
  TABLE fails with ER 1712 "Index idx_v is corrupted".
- Also with a real index: vsql-vector deb/hnsw_index/33 (HNSW on SVECTOR)
  gives "Index 'idx_v' contains 0 entries, should be 4" / Corrupt, and the
  KNN query afterwards fails with ER 1712.
- Seen on: deb/custom-index/26 (0094de4), with 528c6ad.
- Repro: `CHECK TABLE t` on the standard 8-row table returns
  `Warning InnoDB: Index 'idx_v' contains 0 entries, should be 8.` and
  `error Corrupt`. KNN queries on the same table find all 8 rows, so the
  index itself is fine.
- Cause: `ha_innobase::check` scans every index with
  `row_scan_index_for_mysql` and compares its row count with the clustered
  index. The scan of the custom index counts 0, so the counts differ.
- Worse: on a mismatch `ha_innobase::check` calls `dict_set_corrupted(index)`,
  so a routine CHECK TABLE marks the KNN index corrupted in the dictionary,
  persistently. Whether later KNN queries then fail is checked by the test
  (a KNN query after each CHECK TABLE).
- Expected: CHECK TABLE either checks the custom index the right way (count
  its entries through the custom index or the extension) or skips it, and
  never marks a healthy index corrupted.

## KNN-11: Building a custom index from existing rows crashes (custom_column.cc old_index != nullptr)

- Tracked by villagesql-server#1391 (InnoDB: Support DDL CREATE INDEX
  INPLACE).
- Moved to NYI-4: building an index over existing rows is not implemented
  yet on /40 either (Deb's knn_create_index_populated is disabled).
- Still seen on deb/custom-index/40 (25df4f5): the same assertion, now
  custom_column.cc:1233, in all four tests.
- Seen on: deb/custom-index/26 (0094de4), with 528c6ad. Debug build.
- Earlier name: R1.
- Symptom: `Assertion failure: custom_column.cc:1109: old_index != nullptr` in
  `villagesql::innodb::Custom_column::fetch_for_bulk_ddl`, from
  `ddl::Builder::copy_row` <- `ddl::Parallel_cursor::scan`.
- Repro: `CREATE INDEX idx_v ON p (v) USING EXTENDED(vsql_knn_index_test.kvec_l2)`
  on a table that already has rows. The earlier /26 probe run hit the same
  assertion with `ALTER TABLE t FORCE` (rebuild) and with `ALTER TABLE ... DROP
  PRIMARY KEY, ADD PRIMARY KEY (k)` (main refuses the latter with an error).
- Cause (likely): the bulk DDL path reads each row's custom column value
  through the old index (`old_index`), which only exists when the table is
  rebuilt; an in-place CREATE INDEX has none, and the rebuild cases do not
  pass it either.
- Expected: the index is built from the existing rows (main does this
  row by row, PR #1077), or the DDL is refused with an error.
- Confirmed in knn_review: ddl/create_index_populated. table_rebuild,
  primary_key_change and recreate_index are skipped on the strength of the
  earlier probes; run them with KNN_REVIEW_ALL=1 to confirm.

## KNN-12: After RENAME TABLE a KNN query fails (index_init() called for a KNN scan)

- Fixed by #1544 (Move custom index metadata when a table is renamed), on
  main: its tests pass.
- Filed against main as villagesql/villagesql-server#1541
  (https://github.com/villagesql/villagesql-server/issues/1541). The rename
  bug is on main, not in deb/custom-index; the KNN failure here is how it
  shows up on this stack.
- On deb/custom-index/40 (25df4f5) the debug build no longer asserts: the
  query fails with ER 3219 "InnoDB: Incorrect handler method index_init()
  called for KNN scan."
- Seen on: deb/custom-index/26 (0094de4), with 528c6ad. Debug build.
- Repro: `RENAME TABLE t TO t2;` then
  `SELECT id FROM t2 ORDER BY kvec_l2_distance(v, '[1,0,0,0]') LIMIT 3`.
- Symptom: `Assertion failure: ha_innodb.cc:10390:!Custom_index::is_knn(
  m_prebuilt->index)` in `ha_innobase::index_init`, from
  `IndexScanIterator::Init` under `filesort` (`SortingIterator`).
- What it shows: after the rename the optimizer no longer plans a KNN scan; it
  plans a full scan of idx_v as an ordinary index, then a sort. InnoDB still
  knows idx_v is a KNN index and asserts that one is never opened that way.
- Cause (confirmed in code, 2026-11-10): Metadata_modifier::process_rename
  (villagesql/sql/metadata_modifier.cc) moves only the table's custom columns
  to the new name (rename_columns_table); the villagesql.custom_indexes rows
  keep the old db/table name. ALTER TABLE ... RENAME (step 0 of
  alter_columns) does the same. The optimizer looks the custom index up by
  the new name, finds nothing, and plans an ordinary scan of idx_v, which
  InnoDB refuses for a KNN index.
- Also with a real index: the same with vsql-vector deb/hnsw_index/33 (HNSW
  on SVECTOR): after RENAME TABLE the query fails with ER 3219 and EXPLAIN
  shows a covering index scan plus sort instead of the KNN scan.
- Second effect: the old-name row is never removed. After RENAME TABLE t TO
  t2 and DROP TABLE t2, UNINSTALL EXTENSION fails with "Cannot drop
  extension ... as 1 custom index(es) depend on it, e.g. test.t.idx_v", for
  vsql_knn_index_test and for vsql_vector alike, and no SQL removes it.
- Expected: the index keeps working under the new name, and dropping the
  renamed table frees the extension.
- Tests: ddl/rename_table (RENAME TABLE), ddl/alter_rename_table (ALTER TABLE
  ... RENAME TO, also to another database), ddl/rename_drop_uninstall
  (UNINSTALL after rename and drop).

## KNN-13: Entries invisible to the reader use up the KNN LIMIT (too few rows)

- Fixed by #1646 (Custom Index: InnoDB DML -3): both tests pass. The extension
  now filters entries by the scan's read view, so invisible entries never
  reach the LIMIT.
- Seen on: deb/custom-index/26 (0094de4), with 528c6ad.
- Repro: standard 8-row table. Session 2 runs `START TRANSACTION; INSERT INTO
  t VALUES (9, 1, 'i', '[1,0,0.1,0]');` and does not commit (row 9 is the
  nearest after row 1). Session 1, at READ COMMITTED and at REPEATABLE READ:
  `SELECT id FROM t ORDER BY kvec_l2_distance(v, '[1,0,0,0]') LIMIT 3` returns
  `1 4`; expected `1 4 8`. After session 2 commits, it returns `1 9 4`
  (correct).
- Also with a committed row: a REPEATABLE READ snapshot started before
  session 2 inserted and committed row 9 returns `1 4` instead of `1 4 8`.
- Cause (likely): the KNN scan is capped at LIMIT index entries (1, 9, 4), and
  the server then drops row 9 as invisible to the reader, so fewer than LIMIT
  rows remain and the scan has already stopped.
- Same family as the earlier D4 (too few rows when a filter rejects entries;
  the scan ignores that its LIMIT is only exact if every entry is returned).
  With a WHERE clause the right rows come back (select_correctness/filters),
  so the cap is presumably not applied when there is a condition; MVCC
  visibility is not a condition the optimizer sees, so here it is.
- Expected: invisible entries do not count toward the LIMIT; the scan keeps
  going until LIMIT visible rows are returned.
- Wrong results, silently.

## KNN-14: An MVCC_VISIBILITY index shows a row committed after the reader's snapshot (phantom)

- Obsolete: "Custom Index: Drop MVCC visibility capability" (e39911b, in the
  rebased deb/custom-index/26) removed MVCC_VISIBILITY. The extension now
  filters entries by the scan's read view itself (scan_desc.read_view()), so
  the kvec_l2_mvcc index type and its tests were removed.

- Seen on: deb/custom-index/26 (0094de4), with 528c6ad, and the test
  extension's kvec_l2_mvcc index type (uncommitted in the deb26 worktree).
- Repro: kvec_l2_mvcc index on rows (1, '[1,0,0,0]'), (4, '[1,1,0,0]'),
  (8, '[1,0,1.2,0]'). Session 1: `START TRANSACTION WITH CONSISTENT SNAPSHOT`.
  Session 2: `INSERT INTO t VALUES (9, '[1,0,0.1,0]')` (autocommit). Session 1:
  `SELECT id FROM t ORDER BY kvec_l2_distance(v, '[1,0,0,0]') LIMIT 3` returns
  `1 9 4`; expected `1 4 8`, since row 9 was committed after the snapshot.
- For an index that advertises MVCC_VISIBILITY the server relies on the
  extension to filter entries by the reader's view. Not yet known whether the
  extension's check (kvec_l2_mvcc) is wrong or the server passes it the wrong
  view. The Nov 3 test knn_mvcc_visibility (one row before the snapshot,
  LIMIT 10) passed in that session, so it may depend on the data or on that
  build.
- Contrast: with kvec_l2 (no MVCC_VISIBILITY, the server checks visibility)
  the same snapshot does not see row 9, but returns too few rows (KNN-13).
- Wrong results (a phantom row in a consistent read), silently.

## KNN-15: A READ COMMITTED locking KNN read drops rows whose entry is current

- Seen on: deb/custom-index/26 (0094de4). Earlier name: D2.
- Fixed by #1645 (Custom Index: SDK validate) and #1646 (Custom Index: InnoDB
  DML -3): check_and_lock locks the clustered record
  first, then skips it if it is delete-marked or the extension's scan_validate
  rejects the entry (created by trx_ref and not delete-marked). This replaces
  our earlier fix (entry_matches_rec, compare the column reference).
- Repro: READ COMMITTED, `SELECT ... ORDER BY kvec_l2_distance(v, ...) LIMIT 3
  FOR UPDATE`. With an extension that reports trx_ref 0 it returns no rows;
  with one that reports the inserting transaction (vsql_knn_index_test) it
  drops a row after an UPDATE of a non-indexed column, and skips a row that
  another session has locked with an uncommitted change instead of waiting.
- Cause: `check_and_lock()` in custom_index.cc keeps a hit only if the
  clustered record's DB_TRX_ID equals the entry's trx_ref, and compares before
  locking. A payload UPDATE changes DB_TRX_ID but not the entry.
- Expected: lock the clustered record first, then keep it if its column
  reference equals the entry's (the entry is current), as
  row_sel_sec_rec_is_for_clust_rec does for ordinary secondary indexes.

## KNN-16: VEF_INDEX_CAP_APPROXIMATE has the same bit as VEF_INDEX_CAP_KNN

- Seen on: deb/custom-index/26 (0094de4); introduced in dd50d91 "Custom
  Index: Update SDK interface". Earlier name: D7.
- abi/preview/index.h defines both `VEF_INDEX_CAP_KNN` and
  `VEF_INDEX_CAP_APPROXIMATE` as `(vef_index_cap_t)1u << 4`.
- Effect: an index declaring APPROXIMATE (an HNSW index) is also KNN, and an
  exact KNN index cannot be told from an approximate one. Nothing in the
  server tests APPROXIMATE on its own yet, so nothing visibly breaks; it is
  the bit an exact-LIMIT decision needs (see KNN-13).
- Test: unittest/gunit/villagesql/index_capability_bits-t.cc.
- Fixed by #1481 (Custom Index: Update SDK interface): MVCC_VISIBILITY was
  removed and APPROXIMATE is now `1u << 5`.

## KNN-17: UPDATE of a column-store column in an intrinsic temporary table crashes (write_trx_id of trx 0)

- Seen on: tomas/knn-review-stack-40 (deb/custom-index/40 25df4f5 + 6aff305
  "Support column-store columns in temporary tables"). Passed on /26.
- Not a knn_review test: villagesql/extension/vsql-storage-test
  storage_intrinsic_table, at `SELECT grp, MIN(n), MAX(n), COUNT(*) FROM t1
  GROUP BY grp ORDER BY grp` (an aggregate of a column-store column, kept in
  an intrinsic temporary table).
- Symptom: debug assertion `trx_id != EMPTY_TRX_ID` in Page::write_trx_id
  (storage_api.h), from vsql_storage_test's mark_delete. Stack:
  TemptableAggregateIterator::Init > ha_innobase::update_row >
  row_update_inplace_for_intrinsic > Custom_column::update > mark_impl >
  mark_in_column_store > StorageInterface::mark_delete.
- Cause: row_update_inplace_for_intrinsic (row0mysql.cc, added by 6aff305)
  calls Custom_column::update with trx_id 0, as an intrinsic table has no
  transaction, so the old value is delete-marked by trx 0. /40 made the
  delete-marking transaction a stored 6-byte id (2e63ea5 "SDK delete trx
  ref"), and Page::write_trx_id asserts it is not EMPTY_TRX_ID. In a release
  build write_trx_id returns without writing, so the record is marked but
  its delete trx id stays empty.
- Ours (the temp-tables commit, PR #1431), not Deb's.
- Fixed: Custom_column::update frees the old value of an intrinsic table in
  the column store (free_impl, the column store's purge) instead of delete
  marking it.
- Expected: nothing reads an intrinsic table's old value (no undo, no other
  readers), so the in-place update should remove it (purge) instead of
  delete-marking it with a transaction that does not exist.

## KNN-18: INSERT of a vsql-vector SVECTOR into an intrinsic temporary table crashes (write_trx_id of trx 0)

- Seen on: tomas/knn-review-stack-40 with vsql-vector deb/hnsw_index/33
  (ce25b42), debug build.
- Repro: `CREATE TABLE t (id INT PRIMARY KEY, grp INT, v SVECTOR(2))`, three
  rows, `SET SESSION big_tables = ON`, then
  `SELECT /*+ NO_MERGE(d) */ d.id, d.v FROM (SELECT id, v FROM t) AS d`.
- Symptom: assertion `trx_id != EMPTY_TRX_ID` in Page::write_trx_id
  (storage_api.h), from vsql-vector's DataPage insert (data_page.cc, writes
  the inserting transaction with write_trx_id).
- Cause: the temp-tables commit stores extended columns on the intrinsic
  insert path with `trx ? trx->id : 0`, which is 0 for an intrinsic table (it
  has no transaction). /40's write_trx_id asserts the id is not empty. The
  test extensions in this tree write the inserting transaction with
  write_integer_8, so no test here reached it; KNN-17 was the update side of
  the same mismatch. Since "test extensions: store the last-writer trx_ref
  with write_trx_id" they write it like vsql-vector, and
  vsql-storage-test.storage_intrinsic_table crashes the same way in this
  tree.
- Ours: column-store columns in intrinsic tables come from the temp-tables
  commit, which passed InnoDB's trx id of an intrinsic table (0) on.
- Fixed: Custom_column::insert and update pass Custom_column::INTRINSIC_TRX_ID
  (2^48 - 1, the largest 6-byte id, never a real one) for an intrinsic table,
  so its column store gets a non-empty id. Insert and the free of an old
  value on update (KNN-17) use the same id, so the free still matches.

## KNN-19: A column store created in the temporary tablespace gets a root page with stale bytes (vsql-vector asserts)

- Seen on: tomas/knn-review-stack-40 (with the KNN-17/18 fixes) and vsql-vector
  deb/hnsw_index/33 (ce25b42), debug build.
- Repro: SVECTOR table, `SET SESSION big_tables = ON`, two queries that
  materialize v in an intrinsic table (a NO_MERGE derived table, a CTE), then
  `SELECT id, v, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY id) FROM t`.
- Symptom: assertion `0 == root_page.read_integer_4(total_data_pages_off())`
  in vsql-vector RootPage::format (root_page.cc), from
  MultiColumnStore::create < Custom_column::create < ha_innobase::create <
  create_tmp_table_with_fallback < instantiate_tmp_table.
- Cause: InnoDB does not zero a page it allocates in the system temporary
  tablespace (fsp_init_file_page_low skips the memset for it), so a page
  freed by an earlier intrinsic table comes back with its old bytes. In every
  other tablespace a new page is zero filled, and vsql-vector relies on that
  ("Page data is zero filled by default"). The temp-tables commit is what
  puts column stores in the temporary tablespace, so this is ours.
- Expected: vef_storage_segment_create and vef_storage_page_alloc give the
  extension zero-filled pages in the temporary tablespace too.
- Tests: vsql_storage_test's create and insert now return an error ("new
  root page is not zeroed", "new page is not zeroed") for such a page.
  storage_intrinsic_table runs the window query after the other temporary
  tables were dropped; storage_temp_table drops a temporary table and creates
  it again.
- Fixed: vef_storage_segment_create and vef_storage_page_allocate_and_load
  (storage_abi.cc) zero a new page of a temporary tablespace, keeping the
  segment header of a root page.

## KNN-20: DROP TABLE and TRUNCATE TABLE do not call the custom index drop callback (file-per-table)

- Seen on: tomas/knn-review-stack-40 (deb/custom-index/40 25df4f5).
- Repro: with the extension's entry count (kvec_entry_count) as the measure,
  create the 8-row table (+8), DROP TABLE t: still +8. With a committed
  DELETE and vector UPDATE not purged yet, DROP TABLE leaves +17. TRUNCATE
  TABLE of a 2-row table leaves +2, and one more insert makes +3. DROP INDEX
  does release them (ddl/drop_index_entries passes).
- Cause: row_drop_table_for_mysql (row0mysql.cc) calls Custom_index::drop
  only under `if (!table->is_temporary() && !file_per_table)`, the condition
  under which InnoDB writes the free-tree DDL log for a shared tablespace.
  With file-per-table (the default) the extension's drop callback never
  runs; the index context is freed later through unload (~Arena) when the
  dict_index_t is freed. The column store's drop (Custom_column::drop) is
  called in both cases.
- Effect: pages are freed with the .ibd, and the context's memory with the
  arena, but any other cleanup an extension does in drop is skipped, and it
  cannot tell a dropped index from one evicted from the dictionary cache. The
  SDK documents the arena as destroyed "after drop returns".
- Expected: drop is called for every dropped or truncated custom index, as
  for DROP INDEX.

## KNN-21: CREATE INDEX ... USING EXTENDED on a temporary table is refused with a misleading message

- Tracked by villagesql-server#1392 (InnoDB: Support Temporary Tables).
- Seen on: tomas/knn-review-stack-40 (deb/custom-index/40 25df4f5).
- Repro: `CREATE TEMPORARY TABLE t (id INT PRIMARY KEY, ..., v KVECTOR)`,
  then `CREATE INDEX idx_v ON t (v) USING EXTENDED(vsql_knn_index_test.kvec_l2)`
  fails with "InnoDB: Indexing for types with column storage is supported
  only with custom index."
- Cause: the index of a temporary table is not set up as a custom index, so
  the check in ddl0ddl.cc (create_index_def) treats it as an ordinary index
  on a column-store column.
- Expected: refusing is fine (KNN queries on the table still return the
  right rows without the index), but the message should say that custom
  indexes are not supported on temporary tables. The test records the
  current message; update it with the fix.
- Minor (wording only).

## KNN-22: A REPEATABLE READ locking KNN read takes no gap locks, so another session can insert a phantom

- Seen on: tomas/knn-review-stack-40 (deb/custom-index/40 25df4f5).
- Repro: standard 8-row table, REPEATABLE READ. Session 1: `START
  TRANSACTION; SELECT id FROM t ORDER BY kvec_l2_distance(v, '[1,0,0,0]')
  LIMIT 3 FOR UPDATE` returns 1 4 8. Session 2: `INSERT INTO t VALUES (9, 1,
  'i', '[1,0,0,0.1]')` succeeds at once. Session 1 repeats the read and gets
  1 9 4.
- Locks held after the first read (performance_schema.data_locks): IX on the
  table and X,REC_NOT_GAP on PRIMARY records 1, 4 and 8 only. An ordinary
  index range read at REPEATABLE READ takes next-key locks on the scanned
  range, so an insert into it waits.
- Contrast: a SERIALIZABLE plain read of the same query does not use the
  KNN scan; it is a table scan that takes S next-key locks on every record and
  the supremum, so the insert waits there (locking/phantom_serializable
  passes). A FOR UPDATE read at SERIALIZABLE is protected the same way
  (locking/phantom_serializable_for_update passes). FOR SHARE at REPEATABLE
  READ has the same phantom as FOR UPDATE.
- Expected: a locking read at REPEATABLE READ or above does not see phantoms
  within its transaction: either the KNN scan locks enough to make an insert
  that would join the nearest rows wait, or such reads do not use the KNN
  scan (as the SERIALIZABLE plain read already does not). Which to choose
  is a design decision; a KNN index cannot gap-lock "nearness".
- Wrong results under REPEATABLE READ locking semantics, silently.

## KNN-23: EXPLAIN of a KNN-ordered DELETE or UPDATE shows a plain index scan

- Tracked by villagesql-server#1382 (Classic Optimizer: EXPLAIN for KNN).
- Seen on: tomas/knn-review-stack-40 (deb/custom-index/40 25df4f5).
- Repro: `EXPLAIN FORMAT=JSON DELETE FROM t ORDER BY kvec_l2_distance(v,
  '[1,0,0,0]') LIMIT 1` shows `"access_type": "index", "key": "idx_v",
  "using_filesort": false` (TRADITIONAL: type index, key idx_v), with no
  KNN marker; FORMAT=TREE says "<not executable by iterator executor>". The
  statement does run the KNN scan (the extension's scan counter moves, and
  select_plan/dml passes), and for a SELECT EXPLAIN shows "Index KNN scan".
- Cause (likely): single-table DELETE and UPDATE go through the old
  executor's EXPLAIN (Modification_plan), which prints the chosen key as a
  full index scan and has no KNN case.
- Expected: EXPLAIN says that the statement uses the KNN scan.
- Minor (EXPLAIN output only).

## KNN-24: With an HNSW index, entries a READ COMMITTED locking KNN read rejects use up the LIMIT (too few rows)

- Tracked by villagesql-server#1398 (Index Operations: Query: Fetch Beyond
  Limit L).
- Seen on: tomas/knn-review-stack-40 (deb/custom-index/40 25df4f5) with
  vsql-vector deb/hnsw_index/33 (ce25b42, validate implemented).
- Repro: HNSW index on the standard 8 rows (SVECTOR). READ COMMITTED,
  `UPDATE t SET v = '[9,9,9,9]' WHERE id = 1` (committed), then
  `SELECT id FROM t ORDER BY vsql_vector.l2_distance(v, '[1,0,0,0]') LIMIT 3
  FOR UPDATE` returns `4 8`; expected `4 8 2`. After also deleting row 4 it
  returns `8`; expected `8 2 5`. The same after a lock wait on a row another
  session deletes or moves away: `4 8` instead of `4 8 2`.
- The rows returned are exactly the valid ones among the LIMIT nearest
  entries: the stale entry of the updated row and the delete-marked entries
  are rejected, but not replaced by further entries. `LIMIT 8 FOR SHARE`
  returns 4 rows (8 entries, 4 of them stale or deleted).
- The test-extension versions (current_entry_after_vector_update_pk/_btree,
  lock_wait_then_delete, lock_wait_then_vector_update) pass, so the shortfall shows only with HNSW. Same
  symptom as KNN-13, on the locking-read path.
- Expected: the read returns LIMIT valid rows when the table has them.
- Wrong results (too few rows), silently.

## KNN-25: Restart after a crash asserts in redo recovery on a PK mapping B-tree record

- Fixed by #1654 "Fix recovery redo apply" and #1655
  "Fix recovery rollback". rollback/hnsw_crash_recovery passes.
- Seen on: tomas/knn-review-stack-40 (deb/custom-index/40 25df4f5) with
  vsql-vector deb/hnsw_index/33 (ce25b42).
- Repro: HNSW index on the standard 8 rows. Another session runs an
  uncommitted INSERT, DELETE and vector UPDATE; kill the server
  (kill_and_restart_mysqld.inc). Every restart fails in redo recovery:
  `Assertion failure: mtr0log.cc:1072: DATA_TRX_ID_LEN == ind->get_col(i)->len`
  in parse_index_fields, from mlog_parse_index_v1 / recv_parse_log_rec.
- Cause: redo records of mapping B-tree pages carry
  N_UNIQ_MAPPING_INDEX_FLAG (4318c9a "Custom Index: InnoDB PK mapping index").
  mlog_parse_index_v1 turns it into set_mapping_btree() instead of a
  clustered index, but parse_index_fields still runs its
  `is_versioned || n_uniq != n` block, which looks for DB_TRX_ID and
  DB_ROLL_PTR after the n_uniq fields. A mapping B-tree also has n_uniq != n
  and has no such columns, so the ut_a fails.
- Any crash with mapping B-tree changes in the redo log after the last
  checkpoint leaves a server that cannot start. Likely also with the test
  extension's kvec_l2_btree (REF_LOOKUP); not checked.
- Rollback of the HNSW changes at recovery is not reached, so not tested yet.
- Expected: the server recovers, rolls back the open transaction, and KNN
  reads return the table as it was before it.

## KNN-26: With an HNSW index and most rows deleted, a KNN query returns too few rows

- Fixed by vsql-vector #101 "HNSW Index: Fix MVCC
  termination". delete/hnsw_many_deleted passes.
- Seen on: tomas/knn-review-stack-40 (deb/custom-index/40 25df4f5) with
  vsql-vector deb/hnsw_index/33 (ce25b42).
- Repro: HNSW index on 100 rows, row i at `[i,0,0,0]`. Purge stopped
  (`innodb_purge_stop_now`, debug build), so the deleted entries stay.
  `DELETE FROM t WHERE id BETWEEN 2 AND 90`, then a plain (non-locking)
  `SELECT id FROM t ORDER BY vsql_vector.l2_distance(v, '[0,0,0,0]') LIMIT 10`
  returns `1`; expected `1 91 92 ... 99` (as with IGNORE INDEX). Same in every
  run. Once purge has run, the query returns the 10 rows.
- With random data (1000 rows of SVECTOR(4), 95% deleted), 22-27 of 300 query
  points returned fewer than 10 rows, mostly 1.
- Also seen in vector-dev-bench rw_bench (release build, 20000 rows, dim 32,
  ef_search 100): with net deletes of more than half the rows, 0.05-0.08% of
  queries returned 1 row, during the deletes and after them until purge. Not
  seen with inserts only, vector updates only, or inserts balancing deletes.
- Expected: the query returns LIMIT rows when the table has them.
- Wrong results (too few rows), silently.

## KNN-27: With an HNSW index, after purge a KNN query can return wrong rows or too few rows

- Still seen on main 589e7e43088 with vsql-vector main (eed4503).
  delete/hnsw_purge_then_restart passed 6 of 6 runs. hnsw_purge_locking
  failed 1 of 5 runs, and once in a parallel run. hnsw_purge_scattered failed
  5 of 5 runs with --repeat (it passed once on its own).
  hnsw_purge_locking_stress fails.
- Status: known purge behaviour in vsql-vector; Deb plans to tune it. The
  tests stay as regression checks and skip until then.
- Seen on: tomas/knn-review-stack-40 (deb/custom-index/42 b9315d6) with
  vsql-vector deb/hnsw_index/33 (ce25b42).
- Repro: HNSW index on 100 rows, row i at `[i,0,0,0]`. Purge stopped
  (`innodb_purge_stop_now`, debug build), `DELETE FROM t WHERE id % 10 = 0`.
  KNN reads at `[1.3,0,0,0]`, `[45.3,0,0,0]` and `[98.3,0,0,0]` with LIMIT 5
  return the nearest rows. After `innodb_purge_run_now` and
  `wait_innodb_all_purged.inc`, `[45.3,0,0,0]` returns `19 18 17 16 15`
  (expected `45 46 44 47 43`) and `[98.3,0,0,0]` returns `89 88 87 86 85`
  (expected `98 99 97 96 95`). Which reads go wrong changes from run to run;
  each wrong answer ends next to a deleted id.
- With 3000 random 4-dimensional rows the same steps give the right rows.
  delete/hnsw_many_deleted (one contiguous block deleted on a line) is right
  after purge.
- Expected: the query returns the nearest rows, as with IGNORE INDEX.
- Wrong results, silently.
- Second case, 8 rows, not collinear (delete/hnsw_purge_locking_stress, the
  same steps as delete/hnsw_purge_locking repeated 50 times): the standard 8
  rows, purge stopped, `DELETE FROM t WHERE id IN (4, 8)`, `UPDATE t SET v =
  '[9,9,9,9]' WHERE id = 1`, `INSERT INTO t VALUES (9, 1, 'i',
  '[1,0,0,0.1]')`, then purge runs. In about one round in 20 to 60, a plain
  `SELECT id FROM t ORDER BY vsql_vector.l2_distance(v, '[1,0,0,0]') LIMIT 7`
  returns `2 3`; expected `9 2 5 3 6 7 1`. The locking reads return the same
  two rows. Seen with vsql-vector deb/hnsw_index/33 (ce25b42) and
  deb/hnsw_index/35 (cc56eee) on deb/custom-index/43 (851f84b), debug build.
  delete/hnsw_purge_locking failed this way once in a full suite run.
- With include/villagesql/wait_innodb_history_purged.inc instead of
  wait_innodb_all_purged.inc (which can return before purge has run), on
  deb/custom-index/43 with deb/hnsw_index/37 (c91f417):
  delete/hnsw_purge_scattered returns `11 12 13 14 15` at `[1.3,0,0,0]` and
  `89 88 87 86 85` at `[98.3,0,0,0]`, and delete/hnsw_purge_locking_stress
  fails in 2 of 50 rounds, returning `9 7` in one and `2 3` in the other for
  LIMIT 7.
  delete/hnsw_purge_locking passes.
- Not stale graph links. delete/hnsw_stale_link runs the hnsw_purge_scattered
  steps, then inserts 30 rows into the gaps, and after each phase reads the
  graph with svector_page_dump. On deb/custom-index/43 with
  deb/hnsw_index/37 (c91f417) no link points at a freed node or vector slot,
  at a node that now holds another vector, or at a node that does not record
  it, in 5 of 5 runs, although the inserts reused all 10 freed vector slots
  and 3 of the 10 freed node slots. At the same point `[30.2,0,0,0]` returned
  `123 114 103 104 113` instead of `31 29 32 28 123`. So the wrong results
  come from search or from the quality of the repair, not from links to
  reused slots.

## KNN-28: Rollback at recovery of a prepared transaction that changed an HNSW index fails

- Fixed by #1656 "Custom Index: Fix binlog recovery".
  rollback/hnsw_recovery_prepared_rollback{,_insert,_delete} pass.
- Seen on: tomas/knn-review-stack-40 (deb/custom-index/42 b9315d6) with
  vsql-vector deb/hnsw_index/33 (ce25b42), debug build, binary log on.
- Repro: table `t (id INT PRIMARY KEY, v SVECTOR(4))` with an HNSW index and
  rows `(1,'[1,0,0,0]'), (2,'[0,1,0,0]')`. START TRANSACTION, one statement,
  then `SET SESSION debug = '+d,crash_after_flush_engine_log'` and COMMIT, so
  the server dies with the transaction prepared in InnoDB but not in the
  binary log. At restart: "Found 1 prepared transaction(s) in InnoDB", and
  recovery rolls it back (innobase_rollback_by_xid).
  - `UPDATE t SET v = '[9,9,9,9]' WHERE id = 1`: `Record in index idx_v of
    table test.t was not found on rollback, trying to insert`, then
    `Assertion failure: dict0mem.h:790:(prtype | DATA_VIRTUAL) == 8960 ==
    9475 == (type->prtype | DATA_VIRTUAL)`. Stack: row_undo_mod,
    row_undo_mod_upd_exist_sec, row_undo_mod_del_unmark_sec_and_undo_update,
    btr_cur_optimistic_insert, rec_get_converted_size,
    dict_col_t::assert_equal.
  - `DELETE FROM t WHERE id = 1`: the same warning, then `Assertion failure:
    rem0rec.cc:413:len <= col->len || ...`. Stack: row_undo_mod,
    row_undo_mod_del_mark_sec, row_undo_mod_del_unmark_sec_and_undo_update,
    btr_cur_optimistic_insert, rec_get_converted_size.
  - `INSERT INTO t VALUES (3, '[1,0,0,0.1]')`: the server starts and
    `SELECT id FROM t IGNORE INDEX (idx_v) ORDER BY id` returns `1 2`, but
    `SELECT id FROM t ORDER BY vsql_vector.l2_distance(v, '[1,0,0,0]') LIMIT 3`
    returns `1 3 2`; expected `1 2`.
- The same changes in an active (not prepared) transaction are rolled back at
  restart (rollback/hnsw_crash_recovery, the crash_commit_before case of
  rollback/hnsw_recovery_commit_crash).
- Expected: the server recovers and rolls the transaction back.
- UPDATE and DELETE: the server cannot start. INSERT: wrong results.

## KNN-29: Purge of an HNSW node that links parts of the graph makes other rows unreachable

- Reopened. delete/hnsw_purge_restart still fails about 1 run in 20 on
  tomas/knn-review-on-deb23-main (debug) with vsql-vector deb/hnsw_index/12
  (b104980), which has both fixes below: 1 of 20 runs with and 1 of 20
  without the #1685 port. A failing run reads `2 3` (or `9 7`) after purge.
- It does not need a restart. Repro, every run: HNSW index on the standard
  8 rows, `DELETE FROM t WHERE id = 1`, wait until purge has finished
  (include/villagesql/wait_innodb_history_purged.inc). The table has 7 rows,
  but `SELECT id FROM t ORDER BY vsql_vector.l2_distance(v, '[1,0,0,0]')
  LIMIT 7` returns `4 2 7` (expected `4 8 2 5 3 6 7`), and a read from
  `[0,0,0,3]` returns `7 2 4`. Rows 3, 5, 6 and 8 are unreachable.
- Cause, in vsql-vector: `GraphOperations::remove`
  (src/index/hnsw/graph_ops_impl.h) severs the node's links and reconnects
  only the neighbours left with no outgoing link (`orphan = outgoing == 0`
  in `IndexGraph::unlink_neighbour`). A neighbour that keeps another link is
  not reconnected, so removing a node that links parts of the graph splits
  it. On the 8 rows, level 0 is a star around row 1 (by a simulation of the
  build: 2-4, 3-8 and 5-6 are linked in pairs, 7 only to 1). Without row 1 it
  falls apart into {2,4}, {3,8}, {5,6} and {7}. Only 7 is orphaned, and its
  repair links it to {2,4}, which has the new entry point. That is the 2, 4,
  7 the server returns.
- Why hnsw_purge_restart fails only sometimes: HNSW draws each node's level
  at random (`IndexGraph::get_insert_level`, seeded from
  `std::random_device`), and row 9 (`[1,0,0,0.1]`), inserted before purge,
  usually takes over row 1's links. Run on 300 tables at once, the test
  breaks 15 to 19 of them, and 21 to 23 without the restart. Deleting or
  updating row 1 alone breaks 300 and 286 of 300; deleting rows 4 and 8
  breaks none.
- Repros and the ruled-out variants (purge before the reads, reads between
  purge steps, reads during purge, checkpoint or no flushing before the kill)
  are in ~/githome/pstress/run/knn29-sharpen.
- The restart part was fixed on main 589e7e43088 (#1693, indexes without a
  mapping B-tree are opened at restart) with vsql-vector main (eed4503).
  Before that the test failed every run. delete/hnsw_purge_restart then
  passed 6 of 6 runs.
- Seen on: tomas/knn-review-stack-40 (deb/custom-index/42 b9315d6) with
  vsql-vector deb/hnsw_index/33 (ce25b42), debug build. Still seen with
  deb/custom-index/43 (851f84b) and deb/hnsw_index/37 (c91f417), which has
  the locking read fix for delete-marked entries (0f8b1f8).
- Repro: HNSW index on the standard 8 rows. `SET GLOBAL
  innodb_purge_stop_now = ON`, then `DELETE FROM t WHERE id IN (4, 8)`,
  `UPDATE t SET v = '[9,9,9,9]' WHERE id = 1` and an insert of row 9. Kill and
  restart (kill_and_restart_mysqld.inc). KNN reads are right:
  `SELECT id FROM t ORDER BY vsql_vector.l2_distance(v, '[1,0,0,0]') LIMIT 7`
  returns `9 2 5 3 6 7 1`. Then wait until purge has finished
  (include/villagesql/wait_innodb_history_purged.inc). The table still has 7
  rows, but the same query returns `9 7`, and so do LIMIT 3 and the
  READ COMMITTED `FOR UPDATE` reads. The same after another restart. A row
  inserted afterwards is found (`10 7`); rows 2, 5, 3, 6 and 1 stay
  unreachable.
- The same steps without the restart (delete/hnsw_purge_locking) and with
  purge before the restart (delete/hnsw_purge_then_restart) pass. So purge
  of entries deleted before a restart breaks the graph; the restart alone
  does not.
- Earlier runs waited with include/wait_innodb_all_purged.inc, which can
  return before purge has run (pointed out by Deb). They read before purge
  and saw only the locking reads short, by one row per old entry. With purge
  really finished the plain reads are short too.
- Expected: purge removes the old entries and leaves the other rows
  reachable.
- Wrong results (too few rows) for every KNN read, silently and permanently.

## KNN-30: A KNN scan crashes on a prepared statement parameter that is not a valid SVECTOR

- Seen on: tomas/stress-knn-20261125 (main 4de59d0e772 with the /43 stack)
  with vsql-vector deb/hnsw_index/38 (deddb66), debug build. Found by pstress
  (vsql_vector workload).
- Repro: HNSW index on an SVECTOR(4) column.
  `PREPARE p FROM 'SELECT id FROM t ORDER BY vsql_vector.l2_distance(v, ?) LIMIT 3'`,
  `SET @v = '[1,2,3]'` (or `'not a vector'`), `EXECUTE p USING @v`: the server
  asserts `thd->is_error() || thd->killed` in Sql_cmd_dml::execute
  (sql_select.cc:827).
- With `IGNORE INDEX (idx_v)` the same EXECUTE fails with `Incorrect
  vsql_vector.SVECTOR(4) value: '[1,2,3]' for parameter '?'`. A literal or a
  user variable in place of `?` fails cleanly too. The KNN test extension's
  KVECTOR (not a parameterized type) fails cleanly with the same prepared
  statement.
- The EXECUTE runs Sql_cmd_dml::execute twice (the second time through the
  reprepare path); the second execute_inner() returns failure with no error
  set.
- Cause: IndexKnnScanIterator::Init (villagesql/sql/knn_iterator.cc) builds
  the key from the query point with store_key::copy() and returns true on
  STORE_KEY_FATAL, assuming an error was raised. store_key runs with
  check_for_truncated_fields = CHECK_FIELD_IGNORE, and Item_param stores a
  custom type value through ParamEncodeAndStoreCustomField and
  HandleFailedEncode, which for a value the type rejects without a message
  of its own (vsql-vector's from_string uses warning()) only pushes
  ER_TRUNCATED_WRONG_VALUE_FOR_FIELD as a warning and returns
  TYPE_ERR_BAD_VALUE. So Init fails with no error. Without the index the
  distance function converts the parameter through
  EncodeStringForCustomParam, which raises "Incorrect ... for parameter".
  KVECTOR passes because its from_string raises its own error. The code is
  on main unchanged, so main has the bug too.
- Expected: the parameter's error, as with the index ignored.
- Fix in #1675 "Report a bad KNN query point instead of failing without an
  error" (against main). When the copy fails with no error, Init reads the
  query point with val_str(), which raises the parameter's error, and raises
  a general error if there is still none. Not on this stack yet, so
  select_correctness/hnsw_bad_query_param still skips.

## KNN-31: Purge run again after a restart asserts on the custom index entry of a row that reused the slot

- Fix in #1781 (Custom Index: Fix mapping B-tree purge): the lookup of the
  mapping B-tree record in purge and rollback compares the primary key, and
  skips a record of another row or one that is not delete-marked ("Skipped a
  custom index entry ... belongs to another row"). With it,
  delete/hnsw_purge_again_after_restart passes (tomas/knn-review-on-deb23-main,
  debug build, 4 of 4 runs, also with a wait for all pending purge before the
  DELETE so that the slot is surely reused). The test extension's kvec_l2_ref
  index passes the same steps. The lookup runs only for an index with an entry
  reference (REF_LOOKUP), so an index without one still asserts: KNN-45.
- Still seen on main 589e7e43088 with vsql-vector main (eed4503): the same
  assertion in 5 of 6 runs of delete/hnsw_purge_again_after_restart.
- Seen on: tomas/stress-knn-20261125 (main 4de59d0e772 with the /43 stack)
  with vsql-vector deb/hnsw_index/38 (deddb66), debug build. Found by pstress
  (vsql_vector workload): in each of the first three server lives, purge
  asserted on vv2 right after the first restart.
- Repro: HNSW index on the standard 8 rows. `DELETE FROM t WHERE id = 4`,
  `innodb_purge_run_now` until purge_del_mark_records goes up, then
  `innodb_purge_stop_now` and `INSERT INTO t VALUES (9, ...)`. Kill and
  restart. Purge processes the delete of row 4 again (its undo log was not
  truncated yet) and asserts:
  `tried to purge non-delete-marked record in index idx_v`, then
  `Assertion failure: row0purge.cc:537`. 3 of 3 runs by script, and the MTR
  test.
- The tuple purge searches for and the record it finds have the same first
  field (n_cmp=1) but a different primary key: row 4's entry and row 9's.
  In the pstress binlog, row 268 of vv2 had a vector at reference page 0x15
  slot 0x2b, was deleted, and two seconds later row 271 was updated to a
  vector at the same reference.
- The test extension's kvec_l2_btree index (REF_LOOKUP, column store) does
  not assert with the same steps.
- Not only HNSW: pstress (vsql_cidx workload, kill -9 restarts) hit the same
  assertion on `ci.e1`, `INDEX ia (a) USING EXTENDED(ext_index)` on an
  `ext_index_wide_blob` column (vsql_ext_index_test), from row_purge_del_mark,
  13 s after a restart. The next restart asserted again on the same entry.
  ext_index is HAS_COLUMN_REF and REF_LOOKUP with no-op hooks, so the entry
  (column store reference, primary key) is in the server's mapping B-tree
  only.
  Here the tuple and the record are the same (column store reference 0x23,
  primary key 29), so purge finds the entry it means to remove, not another
  row's, and it is not delete-marked. The workload updates `a` by primary key
  and deletes rows of e1; ids come from AUTO_INCREMENT, so a later row did not
  reuse the key. Likely the same slot reuse: a new value of row 29 got the
  column store slot of the old one, so its entry is the old entry again.
  Seen on tomas/stress-knn-20261125 rebased on main 589e7e43088 with the
  knn_review stack, debug build: 2 of 92 trials, both in one server life
  (run/cidx-20261128 in pstress; datadirs saved).
- Also with vsql_textsearch's bm25 index (HAS_COLUMN_REF and HAS_ROW_REF):
  pstress (vsql_textsearch workload) on tomas/knn-review-on-deb23-main, debug
  build, 2026-12-11, 1 s after a restart: `tried to purge non-delete-marked
  record in index ib of table vsql.tx1`, tuple (column store reference
  0x4dc, primary key 6404), record (0x4dc, primary key 101), then
  row0purge.cc:552. Once in about 70 trials.
- Expected: purge that runs again for a delete leaves the entry of another
  row alone, as InnoDB purge does for its own secondary indexes.
- Not fixed by #1696 (KNN-35): with it applied, 1 of 2 runs of
  delete/hnsw_purge_again_after_restart asserts the same way. The tuple
  (deleted row 4) and the record (row 9) have the same column store
  reference 0x30000000a, and the search compares only that field (n_cmp=1),
  so purge, run again for row 4 after the restart, finds row 9's entry. The
  first purge of row 4 had completed before the restart; its values were
  freed and row 9 got the slot. Upstream InnoDB is safe when purge runs
  again for the same undo record, as it searches its secondary indexes on
  the full key; the mapping B-tree search does not include the primary key.
- The pstress ext_index case above looks like the same thing, not KNN-35:
  row 29's old value was freed, its new value got the same slot, and purge,
  run again for the old update 13 s after the restart, found the new entry
  (same reference and primary key, not delete-marked). KNN-35 needs no
  restart. Not reproduced yet: update a row, let purge finish, update it so
  the new value reuses the slot, restart before purge's progress is saved.
- In the same pstress runs, another vsql-vector assertion appeared that may
  come from the same slot reuse (not shown yet): `slot_index < max_num_recs`
  (data_page.cc:279), in recovery and, on 2026-11-25, also in SELECTs that
  read a vector with no restart before them. The other one seen with it,
  `Record is already marked as deleted` (data_page.cc:310), is KNN-32.

## KNN-32: A primary key UPDATE that waits for a lock delete-marks the old row's column store values twice

- Seen on: tomas/stress-knn-20261125 (main with the /43 stack), debug
  build, vsql-vector. Found by pstress (vsql_vector workload, 6 crashes in 35
  trials on 2026-11-25), always on `UPDATE vsql.vv2 SET id = id + 100000
  WHERE id = @vv_id`.
- Repro: session 1 inserts id 100 and keeps its transaction open. Session 2
  runs `UPDATE t SET id = 100 WHERE id = 1` and waits for the lock on the
  new key. When session 1 commits or rolls back, session 2 asserts:
  `Record is already marked as deleted` (vsql-vector data_page.cc:310,
  `set_record_delete`, from `Custom_column::mark_delete` in
  `row_upd_clust_rec_by_insert`). 2 of 2 tests.
- Cause: in `row_upd_clust_rec_by_insert` (row0upd.cc) the call
  `Custom_column::mark_delete(..., node->row, true)` comes after the
  `switch (node->state)`. When `row_ins_clust_index_entry` returns
  `DB_LOCK_WAIT`, the state becomes `UPD_NODE_INSERT_CLUSTERED` and InnoDB
  calls the function again after the wait. Upstream code skips its
  delete-mark of the clustered record on that call (and when the record is
  already delete-marked, `goto check_fk`), but the column store mark runs
  every time. The call came with #195 (957d5499262), so main has it too.
- The test extension's KVECTOR column store does not notice: its
  `kvec_col_mark_delete` writes the delete trx id again, so
  locking/pk_update_lock_wait_rollback and pk_update_lock_wait_commit pass.
  vsql-vector asserts only in debug builds.
- Fix: delete-mark the column store values only in the call that
  delete-marks the clustered record. Set a flag in the
  `UPD_NODE_UPDATE_CLUSTERED` case after `btr_cur_del_mark_set_clust_rec`
  succeeds, and call `mark_delete` after `mtr_commit` only when it is set
  (`mark_impl` starts its own mtr, so the call stays outside the page
  latch). The `UPD_NODE_INSERT_CLUSTERED` retry and the already
  delete-marked path (`goto check_fk`) then skip it, as they skip the
  clustered delete-mark.
- Expected: after the wait the UPDATE succeeds (session 1 rolled back) or
  fails with ER_DUP_ENTRY and leaves the row as it was (session 1
  committed).

## KNN-33: A READ UNCOMMITTED read of a row being inserted fetches its column store value from an unset reference

- Seen on: tomas/stress-knn-20261125 (main with the /43 stack) with
  vsql-vector deb/hnsw_index/38 (deddb66), debug build. Found by pstress
  (vsql_vector workload without restarts): the first two trials crashed
  within a minute, in a table scan of vsql.vv1 for a join.
- Repro: a table with an SVECTOR(8) column, no index. One session inserts
  rows in a loop; another reads `SUM(VECTOR_NORM(v))` in a loop at READ
  UNCOMMITTED. The reader asserts `slot_index < max_num_recs`
  (vsql-vector data_page.cc:279, `DataPage::get_record_status` from
  `ColumnStore::fetch`, through `Custom_column::fetch` in
  `row_sel_store_mysql_rec`). The same at READ COMMITTED passes. The test
  extension's KVECTOR column store does not assert with the same steps.
- Cause: row_ins_clust_index_entry_low (row0ins.cc) commits the mtr that
  inserts the clustered record, and only then calls Custom_column::insert,
  which stores the value and writes its reference into the record. A READ
  UNCOMMITTED reader in between reads the reference before it is written.
  For an InnoDB BLOB not written yet, row_sel_store_mysql_rec returns false
  and the row is skipped (row0sel.cc, the comment on TRX_ISO_READ_UNCOMMITTED
  readers); the column store fetch has no such check.
- Expected: the reader skips the row, as for a BLOB not written yet.

## KNN-34: With an HNSW index, DISTINCT under a KNN ORDER BY ... LIMIT returns too few rows

- Seen on: tomas/knn-review-stack-main (main 589e7e43088) with vsql-vector
  main (eed4503).
- Repro: HNSW index on the standard 8 rows, plus row 9 with the same group
  and vector as row 1. `SELECT grp FROM (SELECT DISTINCT grp,
  vsql_vector.l2_distance(v, '[1,0,0,0]') AS d FROM t ORDER BY d LIMIT 3)
  AS nearest ORDER BY grp` returns `1 2`; expected `1 2 2`, which is what the
  same query returns with the index ignored.
- Cause: #1651 made the server mark the limit not exact under DISTINCT, so
  the test extension returns every hit and its version
  (villagesql/extension/vsql-knn-index-test knn_exact_limit) passes.
  vsql-vector's `begin()` ignores `is_limit_exact()` and returns at most
  LIMIT entries (here rows 1, 9 and 4); DISTINCT collapses rows 1 and 9.
  Same root cause as KNN-24 and the HNSW part of KNN-7 (#1398, fetch beyond
  the limit).
- Expected: LIMIT distinct rows when the table has them. Either the index
  returns more entries when the limit is not exact, or the server does not
  choose the KNN scan under DISTINCT.
- Wrong results (too few rows), silently.

## KNN-35: Purge of a deleted row removes a new row that reused its primary key

- Seen on: tomas/stress-knn-20261125 (main with the /43 stack), debug build,
  test extension. Found by pstress (vsql_cidx workload, ci.k1): 2 crashes in
  113 trials. Asserts `row0ins.cc:273 !cursor->index->is_committed()` on an
  INSERT ... ON DUPLICATE KEY UPDATE or REPLACE of ci.k1, and also seen as
  "Clustered record for sec rec not found" in index k_grp and as
  `custom_column.cc:645` (restore_position in `Custom_column::insert`). The
  vsql_reuse workload (pstress, keys reused on purpose) also hit "Delete:
  Invalid custom column reference" followed by "Error ... in rollback" within
  two minutes, with a first fix that only covered the last step below.
- Cause: for a table with extended storage,
  row_purge_remove_clust_if_poss_low (row0purge.cc) checked the roll_ptr of
  the delete-marked record, then released the page latch to free the column
  store values, and latched the record again three times:
  `Custom_column::purge_at_pcur` read the row to find the values,
  `purge_impl` freed each value and cleared its reference in the record, and
  purge then removed the record. An INSERT of the same primary key at any of
  these points reuses the delete-marked record for the new row
  (row_ins_clust_index_entry_by_modify). Purge then freed the new row's
  values, cleared its reference, or removed it. Purge holds no record lock,
  so nothing stops the INSERT. Upstream holds the page latch from the check to
  the removal. The code came with #195 (957d5499262), so main has it too.
- Repro (before the fix, with temporary debug points that are not in
  #1696): a debug point at each of the three points, a table
  with a STORED_INT column and a secondary index k_g, delete row 2, stop
  purge at the point, insert id 2 again, let purge finish. Row 2 is lost and
  CHECK TABLE reports k_g corrupt, or row 2 reads a freed value and the next
  UPDATE of it asserts.
- Fix in #1696: purge copies the row while the record is latched, removes
  the record as upstream does, and frees the values from the copy after
  that. A crash between the removal and the free leaks the values (lost
  space, not corruption); before, the free and the cleared reference were in
  one mini-transaction.
- Test: villagesql/extension/vsql-storage-test storage_purge_reuse, with a
  debug point between the removal and the free; the insert is committed or
  rolled back.
  Copied here as delete/purge_reuse_primary_key, skipped as KNN-35. It stops
  purge at the debug point villagesql_purge_clust_before_free, which only
  #1696 adds; without #1696 it fails on the debug sync timeout, not on the
  bug. It passes once #1696 is merged.
- The same in rollback: if the INSERT that reused the record is rolled back,
  the record is the deleted row again, and row_undo_mod_remove_clust_low
  (row0umod.cc) removes it if purge could already have. For a table with
  extended storage it released the page latch to free the column store
  values, then latched the record again to remove it. Purge, working on the
  same delete, could remove the record in between and free the values too.
  The rollback then asserted `custom_column.cc:1089 restore_position` in
  `purge_impl` from `Custom_column::rollback_inserted`. Seen by the
  vsql_reuse workload with #1696 in 5 of 14 trials, on ROLLBACK and
  ROLLBACK TO SAVEPOINT. Repro: villagesql/extension/vsql-storage-test
  storage_rollback_reuse (purge stopped before it latches the record, the
  rollback stopped after it released the latch, purge removes the record).
  Fix (to go into #1696): the rollback removes the record as upstream does,
  and frees the values from the undo record's copy of the row only if it
  removed the record. The test covers the rollback removing the record first
  and purge removing it first.
- Corrupts data: the new row is lost or keeps a freed column store value.

## KNN-36: A KNN scan at READ UNCOMMITTED does not see uncommitted changes

- Seen on: tomas/knn-review-stack-main (main 589e7e43088), debug build, and
  tomas/stress-knn-20261125, with the test extension's kvec_l2 index. Found
  while checking a vsql_reuse pstress finding.
- Repro: rows 1, 2 and 5 with vectors [1,0,0,0], [2,0,0,0] and [5,0,0,0].
  Another session makes a change and keeps its transaction open; this session
  reads at READ UNCOMMITTED with
  `ORDER BY kvec_l2_distance(v, '[0,0,0,0]') LIMIT 100`:
  - `DELETE` of row 1: the KNN scan returns 1, 2, 5; a table scan 2, 5.
  - `UPDATE t SET id = 7 WHERE id = 1`: KNN 1, 2, 5; table scan 2, 5, 7.
  - `INSERT` of row 9: KNN 1, 2, 5; table scan 1, 2, 5, 9.
  - `UPDATE t SET v = '[0,0,0,0]' WHERE id = 5`: with LIMIT 1 the KNN scan
    returns row 1, not row 5.
- Filed as #1697 by Adam, seen with the vsql-cube R-tree index (vsql-cube
  PR #32). It is in the KNN scan, not in one index type.
- The KNN scan finds the entries visible in the read view, as a READ
  COMMITTED read would, but returns each row at its newest version. A row
  changed by the other session can come back at a distance that does not
  match its place in the result: in #1697 row 2 comes back second nearest at
  distance 10.
- Cause: for a non-locking read, `Custom_index` passes the transaction's
  read view to the extension (scan_desc.readview in custom_index.cc), and
  the extension returns the entries visible in it. The row fetch then skips
  the old-version build at READ UNCOMMITTED, so the row is read at its newest
  version. The index ABI does not tell the extension the isolation level.
- Expected: the rows the same query returns with the index ignored.
- Test: locking/read_uncommitted, with the standard 8 rows: a delete, a
  primary key change, an insert and a vector update in another session, each
  read with and without the index.
- Wrong results, silently. Not KNN-33, which is a crash on a row being
  inserted.

## KNN-37: An insert that waits for a lock on the mapping B-tree adds the entry to the custom index twice

- Seen on: tomas/stress-knn-20261125 (main with the /43 stack), debug build,
  test extension kvec_l2. Found by the vsql_reuse pstress workload: its
  check found a KNN scan returning a row 2 or 3 times in 3 of 22 trials
  (for example "r3 KNN scan returns id 36 3 times, table has it 1 times").
  Both copies have the same distance: the same entry, added twice.
- Cause: row_ins_sec_index_entry (row0ins.cc) calls `Custom_index::insert`,
  which adds the entry to the extension's index, before it inserts into the
  mapping B-tree. When the mapping B-tree insert waits for a lock
  (DB_LOCK_WAIT), InnoDB runs row_ins_sec_index_entry again for the same
  index after the wait, and the extension gets the entry again. The mapping
  B-tree has one record, the extension two entries, and a consistent read
  returns both. Same pattern as KNN-32 (a step InnoDB repeats after a lock
  wait).
- Repro: con1 deletes row 2, saves a savepoint, inserts row 2 again and
  rolls back to the savepoint. The rollback removes the mapping B-tree entry
  of the insert, and its lock passes to the next record, the supremum.
  Another session inserts row 11; its mapping B-tree insert goes into the
  same gap (KVECTOR references only grow) and waits for con1. After con1
  commits or rolls back, the KNN scan returns 1, 3, 11, 11 (or 1, 2, 3, 11,
  11). Every run. Under load, performance_schema shows the waits as an
  insert intention lock on the supremum of iv, blocked by an X lock.
- Expected: each row once. With vsql-vector the HNSW graph would get a
  second node for the row.
- An UPDATE of the indexed column inserts its new entry through the same
  function and has the same bug.
- Temporary fix (tomas/stress-knn-20261125), to be discussed with Deb: when
  the mapping B-tree insert returns DB_LOCK_WAIT,
  row_ins_sec_index_entry removes the entry from the extension's index
  again (new `Custom_index::remove_inserted`, the extension's purge call with
  the entry reference that insert wrote to the entry). The retry adds it once.
  `rollback_inserted` cannot be used: it looks the reference up in the
  mapping B-tree, which has no record yet. Test:
  vsql-knn-index-test/knn_insert_lock_wait (INSERT, and UPDATE). The
  alternative is to skip the custom index insert on the retry, but then the
  entry stays in the extension while the insert waits, and statement rollback
  after a failed wait (timeout, deadlock, KILL) cannot find it through the
  mapping B-tree.
- Wrong results (rows returned more than once), silently.

## KNN-38: An UPDATE of the indexed column that waits for a lock delete-marks the old custom index entry twice

- Seen on: tomas/stress-knn-20261125 (main with the /43 stack), by code
  reading while fixing KNN-37.
- Cause: row_upd_sec_index_entry (row0upd.cc) delete-marks the old entry and
  then inserts the new one with row_ins_sec_index_entry. When that insert
  waits for a lock (DB_LOCK_WAIT, as in KNN-37), InnoDB runs
  row_upd_sec_index_entry again after the wait. Upstream code expects this:
  it finds the old mapping B-tree record already delete-marked and skips
  `btr_cur_del_mark_set_sec_rec` ("it can already be delete marked if we
  return after a lock wait in row_ins_sec_index_entry() below"). The custom
  index calls do not skip: `Custom_index::mark_delete_pre` (an index without
  REF_LOOKUP) or `Custom_index::mark_delete_post` (with REF_LOOKUP) run
  again, and the extension gets the delete mark of the old entry twice.
  Same pattern as KNN-32, which does this for the column store values of a
  primary key UPDATE.
- The test extension does not notice: `kvec_mark_delete` and
  `kvec_ref_mark_delete` write the delete trx id again. An extension that
  checks the mark (as vsql-vector's column store does in KNN-32) would fail
  the UPDATE or assert.
- Repro: vsql-knn-index-test/knn_update_lock_wait (tomas/stress-knn-20261125).
  The KNN-37 setup, with `UPDATE t SET v = '[11,0,0,0]' WHERE id = 1` as
  the waiting statement, for kvec_l2 and kvec_l2_ref. The test extension's
  new `kvec_repeat_mark_count()` counts delete marks of an entry that the
  same transaction had already marked; expected 0. Reproduced: 1 for both
  index types, every run (result recorded with the bug).
- Expected: the old entry is delete-marked once.
- Fix idea: delete-mark the old custom index entry only in the call that
  delete-marks the mapping B-tree record, as for KNN-32: skip both
  `mark_delete_pre` and `mark_delete_post` when the record was already
  delete-marked. `mark_delete_pre` runs before the search, so it would have
  to move after it, or be skipped by another check.

## KNN-39: Rollback frees the vector of a deleted row whose delete purge has not processed

- Seen on: tomas/stress-knn-20261125 (main with the /43 stack), debug build,
  vsql-vector. Found by pstress (vsql_vector workload, 1 crash in 184 trials
  on 2026-11-30): `tried to purge non-delete-marked record in index iv2 of
  table vsql.vv2`, assertion row0purge.cc:567. The purge tuple and the record
  found have the same column reference and different primary keys (152 and
  825). A fetch of vv2.v failed 25 seconds before.
- Cause: a row is deleted and the delete commits. Before purge processes it,
  an insert of the same primary key reuses the delete-marked record and is
  rolled back. When the purge view already includes the delete,
  row_undo_mod_clust removes the record (row_undo_mod_remove_clust_low, as
  upstream does, because purge could have removed it) and frees its column
  store values from node->undo_row. The deleted row's delete-marked mapping
  B-tree records still hold the column reference; purge removes them only
  when it processes the delete. vsql-vector gives the freed slot to the next
  insert, so a new row's mapping record gets the same reference. Purge
  searches the mapping B-tree by the column reference only (n_cmp=1), lands
  on the new row's record, which is not delete-marked, and asserts. Until
  the slot is reused, an HNSW scan that reaches the deleted row's node reads
  a freed reference (the failed fetch).
- Same broken invariant as KNN-31 (a column reference held by one mapping
  record at a time), reached by rollback instead of a restart. Not new with
  #1696: the rollback freed these values before it too. The test extension
  never reuses references, so the vsql-knn-index-test tests cannot hit it.
- Repro: delete/hnsw_purge_after_rollback_reuse (needs the debug point
  villagesql_purge_clust_before_check, only on tomas/stress-knn-20261125;
  elsewhere it times out on the debug sync wait). Purge stops on
  an earlier delete with the second
  delete in its view; con1 inserts the second row's key and rolls back; two
  new rows are inserted; purge goes on. Asserts every run (purge tuple pk 2,
  record pk 10, same reference).
- Expected: purge removes the deleted row's records and leaves the new rows
  alone; rows 3, 10, 11 and CHECK TABLE OK.
- Fix ideas: (1) compare reference and primary key in the mapping B-tree
  purge searches (row_purge_remove_sec_if_poss and the lookup in
  Custom_index::purge); purge then finds the right record after reuse, but
  the HNSW node of the deleted row still points at the reused reference
  until purge removes it. (2) do not free the values in rollback while the
  delete is not purged, and leave the free to purge of the delete; rollback
  then needs to know whether purge already processed it.

## KNN-40: A locking read of a record delete-marked by a committing transaction asserts in row_vers_find_matching (debug only)

- Seen on: tomas/stress-knn-20261125, debug build. Found by pstress (the
  reuse workload on ru.r2): once in about 410 five-minute trials. Assertion
  row0vers.cc:262 `prev_version || !rec_get_deleted_flag(version, comp) ||
  !trx_rw_is_active(trx_id, false)`, from lock_sec_rec_some_has_impl via
  row_vers_impl_x_locked.
- Cause: stock InnoDB, the same code in upstream trunk.
  trx_release_impl_and_expl_locks removes a committing transaction from
  trx_sys->rw_trx_ids (trx_erase_lists), and later from active_rw_trxs of its
  shard. A purge view cloned in between sees the transaction as committed.
  A locking read that meets a secondary record the transaction delete-marked
  finds it active with trx_rw_is_active and walks the versions of the
  clustered record. trx_undo_prev_version_build asks the purge view, treats
  the undo of the delete as missing history and returns no older version.
  The current version is delete-marked and the transaction is still active,
  so the assertion fails. A core showed this state: the transaction out of
  rw_trx_ids and the purge view low limit above its id.
- Not specific to custom columns: both repros use a plain InnoDB table. The
  assertion is ut_ad, so release builds do not check it; there the reader
  takes no implicit lock for the record, which looks harmless because the
  transaction is committing (not verified).
- Repro: vsql-knn-index-test/innodb_commit_missing_history, on
  tomas/knn40-repro (main plus the test and its two debug points; on the
  main repo). It needs a new debug sync point
  trx_commit_before_shard_erase in trx_release_impl_and_expl_locks (after
  trx_sys_mutex_exit) and the debug point villagesql_purge_clust_before_check.
  con3 keeps an older transaction open without a read view (otherwise
  can_older_trx_be_still_active ends the check early); con1 deletes a row and
  its COMMIT stops at the sync point; purge clones its view and stops on a
  record of another table; con2 reads the row through the secondary index
  FOR UPDATE. Asserts every run. No result file.
- Repro under load: ~/githome/pstress/run/knn40-probe (README there). INSERT
  and DELETE of random keys mixed with locking reads through a secondary
  index, 8 clients: a plain InnoDB table crashed in 8.5 minutes, ru.r2 in 17
  to 30 minutes.
- Expected: no assertion; con2 waits for con1, then finds no row.
- Reproduced on stock MySQL trunk (26.10.0-debug): plain SQL load repro in
  ~/githome/pstress/run/knn40-upstream, crash after 48 minutes with tuned purge
  settings and after 2 h 18 min with defaults. Not reported upstream yet.

## KNN-41: Recovery cannot roll back an insert killed before its column store write (row0undo.cc:437)

- Seen on: tomas/stress-20261209 (main with #1696), debug build. Found by
  pstress (vsql_redo workload, mysqld killed in the middle of the step): 2 of
  6 trials. The restart, or the check run while recovery rolled back in the
  background, aborted with `VillageSQL: Error rolling back custom index
  entry: kvec_l2: get_key_ref failed: Column v value is not in column storage
  yet`, then `[FATAL] Error (VillageSQL: Error in custom type operation.) in
  rollback` and assertion row0undo.cc:437, from trx_recovery_rollback_thread.
- Cause: the same window as KNN-33. row_ins_clust_index_entry_low commits the
  mtr that inserts the clustered record, and only then Custom_column::insert
  stores each value and writes its reference into the record, one mtr per
  column. A kill in between leaves the record on disk with the empty
  reference. Undo of the insert removes the custom index entry first; for an
  index without a mapping B-tree (kvec_l2) Custom_index::rollback calls the
  extension's purge, the extension asks for the column reference
  (vef_index_col_data_to_ref_impl), and the empty reference is an error. The
  entry was never inserted: secondary index entries are inserted after the
  column values.
- The fix KNN-33 expects (the reader skips the row) does not cover this.
- Also on tomas/knn-review-on-deb23-main (Debarun's /23 on main): pstress
  (vsql_cidx workload) hit it in the restart after another crash.
- Repro: vsql-knn-index-test/knn_recovery_rollback_empty_ref, on
  tomas/knn-review-on-deb23-main. An INSERT parks at
  villagesql_ins_clust_before_column_insert; a committed write from another
  connection flushes the redo log; the server is killed and restarted.
  Asserts every run. No result file.
- Probably also on statement rollback when a column store insert returns an
  error (same undo path); not tested.
- Expected: recovery rolls back the insert, the row is gone.

## KNN-42: A READ UNCOMMITTED scan into the record buffer asserts on a row whose column store value is not written yet

- Seen on: tomas/knn-review-on-deb23-main (Debarun's /23 on main), debug
  build. Found by pstress (vsql_cidx workload) in the first 10 minutes:
  `SELECT id FROM ci.k1 IGNORE INDEX (iv) ORDER BY kvec_l2_distance(...)
  LIMIT 10`, a table scan, asserted row0sel.cc:3711
  `record_buffer->records() == prebuilt->n_fetch_cached` in
  row_sel_fetch_last_buf.
- Cause: the KNN-33 fix ("Custom Index: Handle READ UNCOMMITTED") makes
  row_sel_store_mysql_rec return false for a row whose custom column still
  holds the empty column reference, so the scan skips the row being
  inserted. In the prefetch path of row_search_mvcc the row's slot in the
  server's record buffer was already added by row_sel_fetch_last_buf
  (record_buffer->add_record()). On the false return the code goes to
  next_rec without removing it (record_buffer->remove_last(), as the end
  range check does), so the buffer has one record more than n_fetch_cached
  and the next row asserts. Stock InnoDB does not get there: a template with
  a BLOB uses no record buffer, and only incomplete BLOBs made the call fail.
- Repro: vsql-knn-index-test/knn_read_uncommitted_record_buffer, on
  tomas/knn-review-on-deb23-main. INSERT of row 6 parks at
  villagesql_ins_clust_before_column_insert, between rows 1 to 5 and 7 to
  10; another connection scans the table at READ UNCOMMITTED. Asserts every
  run. No result file.
- Release builds do not check the assertion; there the skipped slot is
  probably returned as a row with the previous contents of the buffer (not
  verified).
- Not only table scans: pstress (vsql_reuse workload, 2026-12-11) hit it
  once in 108 trials in a ref read through a secondary index at READ
  UNCOMMITTED, `SELECT n, v FROM ru.r2 FORCE INDEX (k_g) WHERE g = 3`
  (index_next_same).
- Expected: the scan returns every row but 6.

## KNN-44: An insert that reuses a delete-marked record never frees the old column store value

- Seen on: tomas/knn-review-on-deb23-main, release build, with the test
  extensions' column store free list. Found by pstress (reuse workload): the
  ru tables grew by GB per server life with purge caught up. A transaction
  that deletes a row and inserts the same primary key again leaks about one
  column store page per round.
- Cause: the insert reuses the delete-marked clustered record
  (row_ins_clust_index_entry_by_modify). It builds the update with
  row_upd_build_difference_binary, which leaves upd_t::update_extended false;
  only calc_row_difference in ha_innodb.cc sets it. The undo record then has
  no TRX_UNDO_UPD_EXTERN, trx_purge_get_next_rec skips it, and
  Custom_column::purge_updated never runs for the old value. The purge of the
  DELETE does not free it either.
- Not seen when the DELETE and the INSERT are in two transactions: the first
  record of an undo log is always parsed, so purge_updated runs.
- Repro: villagesql/extension/vsql-storage-test storage_reuse_old_value
  (STORED_INT), and vector_reuse_old_value in vsql-vector (SVECTOR(1024), on
  deb/hnsw_index/12, uncommitted). Each runs two batches of 500 rounds with
  purge stopped, then purge, and checks that the tablespace does not grow in
  the second batch. Both fail without a fix. pstress/run/cs-reuse-leak has a
  script.
- Expected: purge frees the old value; the tablespace stops growing.
- Fix (on tomas/knn-review-on-deb23-main): set update_extended in
  row_ins_clust_index_entry_by_modify when the update changes a column stored
  by an extension. Purge already handles TRX_UNDO_UPD_DEL_REC. With that, both
  tests pass, and in the pstress reuse workload (release, 23 trials) the
  tables level off at 30 to 90 MB per server life.

## KNN-45: Purge run again after a restart asserts on the mapping B-tree record of a row that reused the column reference (index without an entry reference)

- Seen on: tomas/knn-review-on-deb23-main (with #1781's fix), debug and
  release builds, vsql_knn_index_test kvec_l2 index (HAS_ROW_REF, no
  REF_LOOKUP). Found by pstress (reuse workload, kill -9 restarts) on ru.r3
  index iv: debug asserted at row0purge.cc:552 in 2 of 8 trials; release
  logged `tried to purge non-delete-marked record in index iv` 110 times in
  55 trials and skipped the entry.
- The test extension hits it only since its column store reuses freed pages
  (a free list, also on tomas/knn-review-on-deb23-main).
- Cause: the rest of KNN-31. #1781 compares the primary key in the mapping
  B-tree lookup of Custom_index::purge, which runs only when the index has an
  entry reference (needs_mapping_key). An index without one has a mapping
  B-tree of (column reference, primary key). Purge removes its record through
  row_purge_remove_sec_if_poss, which searches on the column reference alone
  (n_cmp=1). After a restart, purge processes a delete again whose column
  reference now belongs to a new row, finds the new row's record, which is
  not delete-marked, and asserts.
- Repro: delete/purge_again_after_restart. kvec_l2 index on 8 rows; wait
  until all pending purge is done; DELETE row 4 and run purge until it has
  processed the delete (row 4's page goes on the free list); stop purge;
  INSERT row 9 (gets row 4's page); kill and restart. Asserts every run (8 of
  8): tuple (0x0a, pk 4), record (0x0a, pk 9). The same steps with
  kvec_l2_ref pass.
- Expected: purge leaves the new row's record alone, as it does for an index
  with an entry reference.
- Fix (on tomas/knn-review-on-deb23-main, on top of #1781): in
  Custom_index::purge, run the mapping B-tree lookup for every index with a
  mapping B-tree (has_mapping_btree), not only one with an entry reference,
  and read the entry reference in lookup_key_ref only when the index has one.
  Rollback (Custom_index::rollback) has the same needs_mapping_key guard; not
  changed or tested.
- With the fix: the repro passes, and the pstress reuse workload with DDL ran
  40 trials on release and 40 on debug with no assert and no
  non-delete-marked errors. Those runs never logged the skip, so they did not
  reach this case.

## KNN-46: A crash between the custom index insert and its mapping B-tree insert leaves an entry whose value rollback frees

- Seen on: tomas/knn-review-on-deb23-main, debug build, vsql-vector (b104980
  and the KNN-29 fix branch). Found by pstress (vector workload, kill -9
  restarts): the check after a restart failed with `SVECTOR: fetch: slot 62
  is free`. With the KNN-29 fix, purge also asserted at row0purge.cc:648 on
  `Failed to fetch column v from column storage` (6 of 19 runs of a kill
  probe, 0 of 10 without the fix, which reads fewer vectors in purge).
- Cause: the known gap in Custom_index::insert (custom_index.cc), marked by
  `TODO(villagesql-indexing): Make the custom index insert and mapping B-tree
  insert atomic. A crash between them would leave a stale entry in the custom
  index.` The extension's entry (the HNSW node) is durable as soon as the
  extension returns. If the server is killed before the mapping B-tree record
  is written, recovery rolls back the insert: Custom_index::rollback finds no
  mapping record, takes it as never inserted and skips the extension, and the
  undo of the row frees the vector. The node stays in the graph, linked to
  its neighbours, with a column reference to a free slot. KNN reads and
  purge that reach it fail. Once a new row takes the freed slot, the node
  reads that row's vector and its mapping lookup finds that row, so KNN reads
  return the row twice. This matches the vector workload's "rows returned
  twice" check failures (2026-11-25 vv2, 2026-12-14 vv1 and vv5w), each in the
  checks after a crash.
- Repro: rollback/hnsw_crash_before_mapping_insert. HNSW index on 8 rows;
  INSERT row 9 with the debug point villagesql_crash_after_custom_index_insert
  (in Custom_index::insert after the extension insert: flush the redo log,
  then kill the server); restart and wait for rollback. The first KNN read
  fails with `SVECTOR: fetch: slot 8 is free`. Fails every run (6 of 6, with
  both vsql-vector builds).
- Expected: 8 rows; KNN reads return rows 1 to 8, and after two more inserts
  rows 1 to 8, 10 and 11.
- Probe for the slot reuse (pstress run/knn46-dup): the same kill, then INSERT
  row 10 before any read. KNN reads return 10 twice (from [1,0,0,0]: 1, 4, 8,
  2, 5, 3, 6, 7, 10, 10), with both vsql-vector builds.
