/* Copyright (c) 2026 VillageSQL Contributors
 *
 * This program is free software; you can redistribute it and/or
 * modify it under the terms of the GNU General Public License
 * as published by the Free Software Foundation; either version 2
 * of the License, or (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program; if not, see <https://www.gnu.org/licenses/>.
 */

#ifndef STORAGE_INNOBASE_VILLAGESQL_CUSTOM_INDEX_H_
#define STORAGE_INNOBASE_VILLAGESQL_CUSTOM_INDEX_H_

#include <array>
#include <functional>
#include <memory>
#include <utility>
#include <vector>

#include "db0err.h"
#include "page0types.h"
#include "trx0types.h"

#include "villagesql/custom_column.h"
#include "villagesql/sdk/include/villagesql/abi/preview/index.h"

// Forward declarations
class Alter_inplace_info;
namespace ddl {
struct Key_sort_buffer;
}  // namespace ddl
struct dict_col_t;
struct dict_index_t;
struct dict_table_t;
struct dfield_t;
struct dtuple_t;
struct mem_block_info_t;
typedef mem_block_info_t mem_heap_t;
struct TABLE;
struct TABLE_SHARE;
struct row_prebuilt_t;
struct purge_node_t;
struct mtr_t;
namespace dd {
class Index;
class Table;
}

namespace villagesql {

class IndexContext;
class IndexProfileDescriptor;

namespace innodb {

// Per-index runtime state for an index backed by a custom index type
// extension. Analogous to villagesql::innodb::Custom_column for columns.
//
// Owns a client-managed shared_ptr to the IndexContext: a cache-resident
// dict_index_t can outlive the TABLE_SHARE that resolved the context, so a raw
// pointer would dangle. The object is allocated on the (cache-internal) index
// heap and destroyed from dict_mem_index_free.
class Custom_index {
 public:
  using StorageCtx = vef_storage_ctx_t;
  using StorageRef = vef_storage_ref_t;
  using KeyRef = vef_storage_col_ref_t;
  static constexpr KeyRef EMPTY_KEY_REF = VEF_STORAGE_EMPTY_COLUMN_REF;
  using CursorRef = vef_index_cursor_ref_t;

  static constexpr uint32_t ERROR_MSG_SIZE = 512;
  static constexpr uint32_t MAX_EXTRA_FIELDS = 1;

  explicit Custom_index(std::shared_ptr<const IndexContext> index_metadata)
      : index_metadata_(std::move(index_metadata)) {}

  // Custom index metadata from victionary.
  const std::shared_ptr<const IndexContext> &index_meta() const {
    return index_metadata_;
  }

  // Custom index extension interface.
  const vef_type_index_intf_t &interface() const;

  // Maps the VEF_INDEX_CAP_* capabilities declared by meta's index type to the
  // handler::index_flags() bitmask (HA_READ_*, HA_SUPPORT_KNN) the optimizer
  // expects. Callable from a KEY's custom_index_context before any
  // Custom_index instance exists for the index.
  static ulong flags(const IndexContext *meta);

  // Get the index profile for key column type.
  const IndexProfileDescriptor *profile_for_key(uint32_t key_pos) const {
    ut_a(key_pos < key_profiles_.size());
    return key_profiles_[key_pos].get();
  }

  // ABI index context handed to every extension index function. The pointer
  // remains valid for the lifetime of this Custom_index (the index heap).
  vef_index_ctx_t *index_ctx() { return &index_ctx_; }

  // Storage context for this custom index's own storage implementation,
  // populated during the index create/load lifecycle. Unrelated to column
  // storage; Custom_index only manages the storage used by the index itself.
  StorageCtx *storage_ctx() const { return storage_ctx_; }
  void set_storage_ctx(StorageCtx *ctx) { storage_ctx_ = ctx; }

  // Persistent storage reference
  StorageRef storage_ref() const {
    ut_ad(storage_ref_initialized_);
    return storage_ref_;
  }

  // Copy storage reference from a reference index, if initialized.
  // @return true if a reference could be set, false otherwise
  bool copy_storage_ref(Custom_index *ref_index) {
    if (!ref_index->storage_ref_initialized_) return false;
    storage_ref_initialized_ = true;
    storage_ref_ = ref_index->storage_ref_;
    return true;
  }

  // Set storage reference
  void set_storage_ref(StorageRef ref) {
    storage_ref_ = ref;
    storage_ref_initialized_ = true;
  }

  // Sets up index->custom_index and restores its persistent storage
  // reference from the DD, if available.
  static dberr_t attach(dict_index_t *index, const IndexContext *meta,
                        const dd::Index *dd_index);

  // Records the extension-registered profile for the key_pos'th user-defined
  // key column of a custom index.
  static dberr_t add_profile(dict_index_t *index,
                             const IndexProfileDescriptor *profile,
                             uint32_t key_pos);

  // Loads index from custom index storage. Carries the Custom_index runtime
  // state from old_index onto new_index's heap.
  static dberr_t load(dict_index_t *new_index, const dict_index_t *old_index);

  // Loads all custom indexes of a table.
  static void load_all(dict_table_t *table, const dd::Table *dd_table,
                       const TABLE_SHARE *ts);

  // Reports an error and returns true if table has a custom index. Called for
  // a table with compressed pages, which custom indexes do not support.
  static bool check_compressed(const TABLE *table);

  // Returns true if index has Custom_index runtime state.
  static bool is_custom(const dict_index_t *index);

  // @return true if the index keys on column references, so that every key
  // column must use column storage.
  static bool has_column_ref(const dict_index_t *index);

  // Returns true if index's root page is consistent with its storage
  // properties: a custom index has a root page exactly when it has a mapping
  // B-tree. Call once the root page is set.
  static bool check_root(const dict_index_t *index);

  // Returns the number of leading fields of an entry that identify it for
  // comparison: the unique prefix (the column reference) for a mapping B-tree,
  // n_fields otherwise.
  static ulint num_fields_to_compare(const dict_index_t *index, ulint n_fields);

  // Returns true if index is a KNN custom index.
  static bool is_knn(const dict_index_t *index);

  // Returns true if the mapping B-tree of any custom index whose first key
  // column is col still contains an entry for the column reference ref.
  // Such an entry has not been purged and still references the extended
  // column data associated with ref, which must not be freed.
  //
  // This is a rare case. Normally, the index entry and the column data are
  // purged by the same undo record, in that order, so the entry is always
  // gone before the data is freed. The exception occurs when a delete-marked
  // clustered index record is reused by another transaction: the new
  // transaction's undo record frees the data, while the earlier delete's
  // undo record purges the index entry. The entry can still be present if:
  // - Purging the index entry failed, but purge continued with the remaining
  //   undo records.
  // - The table's undo records are distributed across multiple purge threads
  //   when the history list exceeds innodb_max_purge_lag. The thread purging
  //   the later undo record can then run ahead of the thread purging the
  //   delete.
  // @param table The table.
  // @param col The extended column.
  // @param ref The reference to the extended column data.
  static bool has_pending_entry(const dict_table_t *table,
                                const dict_col_t *col, Custom_column::Ref ref);

  // Returns true if a scan on index with prebuilt's lock type must also read
  // the clustered index.
  static bool needs_clustered_access(const dict_index_t *index,
                                     const row_prebuilt_t *prebuilt);

  // Returns true if the index stores an entry reference in its mapping
  // B-tree, which the extension needs to locate the entry.
  static bool needs_mapping_key(const dict_index_t *index);

  static uint32_t n_extra_fields(const dict_index_t *index);

  static void add_extra_fields(dict_index_t *new_index,
                               const dict_index_t *index);

  // Returns true if the field at position pos of index is an extra field.
  static bool is_extra_field(const dict_index_t *index, ulint pos);

  // Initializes dfield if the field at position pos of index is an extra
  // field. Returns true if it is an extra field and was handled.
  static bool set_extra_field(const dict_index_t *index, ulint pos,
                              dfield_t *dfield, mem_heap_t *heap);

  // Creates the extension-managed storage for a custom index, invoking the
  // registered index-type create function.
  static dberr_t create(dict_index_t *index, trx_id_t trx_id);

  // Drops the extension-managed storage for a custom index.
  static dberr_t drop(dict_index_t *index, trx_id_t trx_id);

  // Inserts a key into extension-managed storage for a custom index.
  // @param[out] skip_index true if the caller must not insert the mapping
  //             B-tree record: the index has none, or the entry has none
  //             because its key is NULL.
  static dberr_t insert(dict_index_t *index, trx_id_t trx_id,
                        const dtuple_t *entry, bool dup_chk_only,
                        bool *skip_index);

  // Inserts the entry of a row read while building the index. The entry is the
  // last, not yet finished, tuple of the key buffer. If the insert fails, or
  // the entry has no mapping B-tree record, the tuple is removed from the key
  // buffer.
  // @param[in,out] key_buffer Key buffer of the index being built.
  // @param[in] n_fields       Number of fields of the entry.
  // @param[in,out] conv_heap  Heap of the converted field data of the row, or
  //                           nullptr. It is emptied if the tuple is removed.
  // @param[out] skip_index    true if the entry is not added to the key buffer.
  static dberr_t insert_for_build(dict_index_t *index, trx_id_t trx_id,
                                  ddl::Key_sort_buffer *key_buffer,
                                  ulint n_fields, mem_heap_t *conv_heap,
                                  bool *skip_index);

  // Makes sure there is space in the redo log before an entry is inserted
  // while building the index, as for a DML insert. log_free_check() can't be
  // called while holding the latches of the scan, so they are released first,
  // only when the space is needed.
  // @param[in] release_latches Releases the latches of the scan.
  static dberr_t log_free_check(
      const std::function<dberr_t()> &release_latches);

  // Returns false if the ALTER can't be done online, because the table has a
  // custom index or the ALTER adds one. Sets the unsupported reason in that
  // case.
  static bool supports_online(Alter_inplace_info *ha_alter_info,
                              const dict_table_t *table);

  // Marks the entry in extension-managed storage as deleted by the transaction,
  // before the mapping B-tree record is delete-marked. Does nothing for an
  // index that needs the entry reference (needs_mapping_key()) as it is known
  // only from the mapping B-tree record; see mark_delete_post().
  // @param[out] skip_index true if the caller must not delete-mark the mapping
  //             B-tree record: the index has none, or the entry has none
  //             because its key is NULL.
  static dberr_t mark_delete_pre(dict_index_t *index, trx_id_t trx_id,
                                 const dtuple_t *entry, bool *skip_index);

  // Marks the entry in extension-managed storage as deleted by the transaction,
  // after the mapping B-tree record was found and delete-marked. Does nothing
  // for an index that does not need the entry reference (needs_mapping_key()),
  // as mark_delete_pre() has handled it.
  // @param[in] key_ref entry reference from the mapping B-tree record
  static dberr_t mark_delete_post(dict_index_t *index, trx_id_t trx_id,
                                  const dtuple_t *entry, KeyRef key_ref);

  // Removes the entry of a delete-marked row version from the extension
  // storage, if the purge view allows it. Called by the purge system with the
  // entry built from the undo record of node->trx_id. The entry reference is
  // looked up in the mapping B-tree when needed, but the mapping B-tree record
  // is left for the caller to purge. Does nothing if the entry is already gone.
  // @param[out] skip_index true if the caller must not purge the mapping
  //             B-tree record: the index has none, or the entry has none
  //             because its key is NULL.
  static dberr_t purge(dict_index_t *index, purge_node_t *node,
                       const dtuple_t *entry, bool *skip_index);

  // Rolls back an entry inserted by the transaction, by removing it from the
  // extension storage. Used when undoing an insert, and for the new entry when
  // undoing an update. Does nothing if index is not a custom index.
  // @param[in] trx_id the rolling back transaction
  // @param[in] entry index entry built from the undo record
  // @param[out] skip_index true if the caller must not undo the mapping
  //             B-tree record: the index has none, or the entry has none
  //             because its key is NULL.
  static dberr_t rollback_inserted(dict_index_t *index, trx_id_t trx_id,
                                   const dtuple_t *entry, bool *skip_index);

  // Rolls back an entry delete-marked by the transaction, by removing the
  // delete mark in the extension storage. Used when undoing a delete, and for
  // the old entry when undoing an update. Does nothing if index is not a custom
  // index. The caller must not undo the mapping B-tree record on failure.
  static dberr_t rollback_deleted(dict_index_t *index, trx_id_t trx_id,
                                  const dtuple_t *entry, bool *skip_index);

  // Notification that the B-tree record of an index entry being rolled back
  // was not found during rollback. For custom index entry the function
  // returns error as the mapping index entry should not be missing.
  static dberr_t rollback_missing_entry(const dict_index_t *index,
                                        const dtuple_t *entry);

  // Returns the entry reference stored in a mapping B-tree record, or
  // EMPTY_KEY_REF if the index does not store one.
  static KeyRef get_key_ref(const dict_index_t *index, const rec_t *rec,
                            mem_heap_t **heap);

  // Entry point for row_search_mvcc()/row_search_no_mvcc() when the index
  // being scanned is a custom index.
  static dberr_t row_search(byte *buf, page_cur_mode_t mode,
                            row_prebuilt_t *prebuilt, ulint match_mode,
                            ulint direction, bool scan_forward, bool is_mvcc);

  // Ends the extension cursor of a scan on a custom index, if one is open. The
  // scan may stop before the end of the index, for example at a LIMIT, so the
  // cursor is not always closed by row_search(). Called when the server ends
  // the index scan.
  static void end_scan(row_prebuilt_t *prebuilt);

  // Persists the custom index storage reference into dd::Index se_private_data.
  // Called from dd_write_index() after standard index metadata is written.
  template <typename Index>
  static void save_ref(const dict_index_t *index, Index *dd_index);

  // Frees the Custom_index runtime state for an index. Called from
  // dict_mem_index_free() before the index heap is released.
  static void free_all(dict_index_t *index);

 private:
  // The undo operation applied to an extension entry by rollback().
  enum class Rollback_op { REMOVE_INSERTED, UNMARK_DELETED };

  // Marks the entry as deleted in the extension storage. Does nothing if the
  // index needs the entry reference and key_ref is EMPTY_KEY_REF.
  // @param[out] skip_index see mark_delete_pre()
  static dberr_t mark_delete(dict_index_t *index, trx_id_t trx_id,
                             const dtuple_t *entry, KeyRef key_ref,
                             bool *skip_index);

  static dberr_t rollback(dict_index_t *index, trx_id_t trx_id,
                          const dtuple_t *entry, Rollback_op op,
                          bool *skip_index);

  // Loads the extension-managed storage of an attached custom index that has
  // a storage reference.
  static dberr_t load_storage(dict_index_t *new_index);

  // Fills the scan descriptor fields that depend on the query: the profile
  // function of the scan key, and the KNN limit.
  dberr_t fill_profile(const row_prebuilt_t *prebuilt,
                       vef_index_scan_desc_t *scan_desc, page_cur_mode_t mode);

  // Opens an extension cursor on the custom index positioned at the first
  // record of the scan described by search_tuple. On success the cursor is
  // stored in prebuilt->pcur->custom_cursor, even when eof is true.
  dberr_t open_cursor(row_prebuilt_t *prebuilt, mtr_t *mtr,
                      page_cur_mode_t mode, bool reverse, bool *eof,
                      char *error_msg, uint32_t error_msg_len);

  // Re-attaches the saved extension cursor in prebuilt->pcur->custom_cursor to
  // the new mini-transaction mtr and repositions it.
  dberr_t restore_cursor(row_prebuilt_t *prebuilt, mtr_t *mtr, bool *eof,
                         char *error_msg, uint32_t error_msg_len);

  // Ends the extension cursor in prebuilt->pcur->custom_cursor, if any, and
  // clears it.
  void close_cursor(row_prebuilt_t *prebuilt);

  std::shared_ptr<const IndexContext> index_metadata_;
  std::vector<std::shared_ptr<const IndexProfileDescriptor>> key_profiles_;

  vef_index_ctx_t index_ctx_{};
  StorageCtx *storage_ctx_ = nullptr;
  StorageRef storage_ref_{};
  bool storage_ref_initialized_ = false;
};

}  // namespace innodb
}  // namespace villagesql

#endif  // STORAGE_INNOBASE_VILLAGESQL_CUSTOM_INDEX_H_
