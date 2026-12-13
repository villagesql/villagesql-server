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

#ifndef STORAGE_INNOBASE_VILLAGESQL_CUSTOM_COLUMN_H_
#define STORAGE_INNOBASE_VILLAGESQL_CUSTOM_COLUMN_H_

#include <cstdint>
#include <memory>
#include <sstream>
#include <string>
#include <utility>

#include "data0type.h"
#include "db0err.h"
#include "mem0mem.h"
#include "trx0types.h"

#include "villagesql/sdk/include/villagesql/abi/preview/storage.h"
#include "villagesql/types/storage.h"

// Forward declarations
struct btr_pcur_t;
struct dict_table_t;
struct dict_col_t;
struct dict_index_t;
struct dict_field_t;
struct dfield_t;
struct dtuple_t;
struct row_prebuilt_t;
struct upd_t;
struct TABLE;

class Flush_observer;

class Alter_inplace_info;
class Field;

namespace dd {
class Column;
}  // namespace dd

namespace villagesql {

class TypeContext;

namespace innodb {

// Arena allocator context and callback provided to extensions during
// storage create and load operations.
struct Arena {
  using Type = vef_storage_arena_t;
  using Func = vef_storage_arena_func_t;

  static constexpr uint32_t MIN_ALIGNMENT = VEF_STORAGE_MIN_ALLOCATOR_ALIGNMENT;
};

class Custom_column {
 public:
  using Ref = vef_storage_col_ref_t;
  using Data = vef_storage_col_data_t;
  using TrxRef = vef_storage_trx_ref_t;
  using StorageRef = vef_storage_ref_t;
  using StorageCtx = vef_storage_ctx_t;
  using StorageIntf = villagesql::StorageInterface;
  using Info = std::pair<Custom_column *, bool>;

  static constexpr Ref EMPTY_REF = VEF_STORAGE_EMPTY_COLUMN_REF;
  // Transaction id the column store sees for an intrinsic table, which has no
  // transaction. The largest 6-byte id, so it is never a real one.
  static constexpr trx_id_t INTRINSIC_TRX_ID = (trx_id_t{1} << 48) - 1;
  static constexpr uint32_t ERROR_MSG_SIZE = 512;

  explicit Custom_column(std::shared_ptr<const TypeContext> type_context)
      : type_context_(std::move(type_context)) {}

  // Returns the storage interface function table, or nullopt if the column
  // storage is not managed by an extension.
  const std::optional<StorageIntf> &storage_interface() const;

  // Returns the storage context, or nullptr if not yet initialized.
  StorageCtx *storage_ctx() const { return storage_ctx_; }

  // Sets the storage context.
  void set_storage_ctx(StorageCtx *ctx) { storage_ctx_ = ctx; }

  // Returns true if the column storage is managed by an extension.
  bool stored_by_extension() const { return storage_interface().has_value(); }

  // Returns custom column length: the MySQL true-VARCHAR payload length
  // (REF plus extension data), not including the length prefix.
  uint32_t get_len() const { return mysql_type_.len; }

  // Returns true if the column's MySQL true-VARCHAR row value uses a 2-byte
  // length prefix (payload longer than 255 bytes); false if 1-byte.
  bool is_long_true_varchar() const {
    return (mysql_type_.prtype & DATA_LONG_TRUE_VARCHAR) != 0;
  }

  // Returns true if field's InnoDB type matches the column's original MySQL
  // type, captured before load() rewrote dict_col_t for extended storage.
  bool matches_mysql_type(const Field *field) const;

  // Returns true if ha_alter_info adds or drops a column with extended storage.
  static bool alter_add_drop_with_extended_storage(
      const Alter_inplace_info *ha_alter_info, const TABLE *table);

  // Returns true if ha_alter_info moves an existing column to or from extended
  // storage, or changes the custom type of a column with extended storage.
  static bool alter_extended_storage(const Alter_inplace_info *ha_alter_info);

  // Returns false if the ALTER can't be done online, because the table has
  // extended storage columns or the ALTER adds or drops one. Sets the
  // unsupported reason in that case.
  static bool supports_online(Alter_inplace_info *ha_alter_info,
                              const TABLE *table,
                              const dict_table_t *dict_table);

  // Compare two values using the registered compare implementation.
  int compare(const unsigned char *data1, size_t len1,
              const unsigned char *data2, size_t len2) const;

  // Get custom column descriptor and ascending flag from index position.
  static Info get_from_position(const dict_index_t *index, size_t position);

  // Get custom column descriptor and ascending flag from index field.
  static Info get_from_field(const dict_field_t *field,
                             const dict_index_t *index = nullptr);

  // Get the TypeContext for this custom column.
  const TypeContext *type_context() const { return type_context_.get(); }

  // Load innodb column's(dict_col_t) custom column descriptor.
  static void load(dict_table_t *table, dict_col_t *col, const Field *sql_field,
                   const dd::Column *dd_col);

  // Free all custom column descriptors for a table.
  // Must be called before the table's heap is freed (from
  // dict_mem_table_free).
  static void free_all(dict_table_t *table);

  // load_all() is called during crash recovery when InnoDB
  // resurrects tables from the data dictionary cache. Specifically:
  //
  // 1. During recovery, InnoDB loads table definitions from disk into the dict
  //    cache (dictionary cache) to prepare for undo log application.
  // 2. At this early stage, the VillageSQL extension system has not yet been
  //    initialized because extension loading happens later in the server
  //    startup sequence.
  // 3. Tables with the DICT_TF2_RESURRECT_PREPARED flag are resurrected in the
  //    dict cache but lack custom column metadata.
  // 4. After the extension system initializes, load_all() is called from
  //    load_resurrected() to populate custom column comparison functions for
  //    these resurrected tables. This ensures resurrected tables are fully
  //    initialized before normal use.
  //
  // The function is idempotent: already loaded columns and indexes are
  // skipped, so it may be called more than once for the same table.
  static void load_all(dict_table_t *table);

  // Load custom column and index information for resurrected tables.
  static void load_resurrected();

  // Creates the extended column storage for a table.
  // @param table The table for which to create storage.
  // @param trx_id The transaction ID creating the storage.
  // @return DB_SUCCESS or an error code.
  static dberr_t create(const dict_table_t *table, trx_id_t trx_id);

  // Drops the extended column storage for a table.
  // @param table The table from which to drop storage.
  // @param trx_id The transaction ID dropping the storage.
  // @return DB_SUCCESS or an error code.
  static dberr_t drop(const dict_table_t *table, trx_id_t trx_id);

  // Persists the extended column storage reference to the data dictionary.
  // Typically called during DDL operations to persist storage information for
  // columns stored by extensions.
  // @param col The column whose storage reference to save.
  // @param dd_col The data dictionary column object to update.
  static void save_ref(dict_col_t *col, dd::Column *dd_col);

  // Inserts extended column data for a newly inserted row.
  // @param table The table being inserted into.
  // @param trx_id The transaction ID of the insert.
  // @param index_entry The clustered index entry of the new row.
  // @param offsets Buffer for the offsets of the inserted record, which are
  // computed here.
  // @param heap Memory heap.
  // @return DB_SUCCESS or an error code.
  static dberr_t insert(dict_table_t *table, trx_id_t trx_id,
                        const dtuple_t *index_entry, ulint *offsets,
                        mem_heap_t **heap);

  // Moves the extended column values of a row read from the old table during a
  // table rebuild into the new table's column store. Each value is fetched
  // from the old column store, inserted into the new one, and the field is
  // pointed to a new REF allocated from the heap. The row tuple is modified in
  // place; the record that it was built from is not.
  // @param old_table Table being rebuilt.
  // @param new_table Table being built.
  // @param col_map   Mapping from old column numbers to new ones.
  // @param trx_id    Transaction id of the DDL.
  // @param row       Row in new_table column order, as built by Row::build.
  // @param heap      Memory heap for the new REFs; must outlive the row.
  // @param observer  DDL flush observer; must be non-null.
  // @return DB_SUCCESS or an error code.
  static dberr_t insert_for_rebuild(const dict_table_t *old_table,
                                    const dict_table_t *new_table,
                                    const ulint *col_map, trx_id_t trx_id,
                                    dtuple_t *row, mem_heap_t *heap,
                                    Flush_observer *observer);

  // Updates extended column data for an updated row.
  // Marks the old data as deleted and inserts the new data.
  // @param table The table being updated.
  // @param trx_id The transaction ID of the update.
  // @param pcur Cursor pointing to the clustered index record.
  // @param upd The update vector.
  // @param offsets Offsets for the record.
  // @param heap Memory heap.
  // @return DB_SUCCESS or an error code.
  static dberr_t update(const dict_table_t *table, trx_id_t trx_id,
                        btr_pcur_t *pcur, upd_t *upd, ulint *offsets,
                        mem_heap_t **heap);

  // Returns true if the table has extended storage columns and the update
  // vector changes a primary key column. The clustered record is then delete
  // marked and re-inserted, giving each extended column a new REF.
  // @param table The table.
  // @param upd The update vector for the clustered index.
  static bool primary_key_changed(const dict_table_t *table, const upd_t *upd);

  // Sets upd->update_extended if the update vector changes an extended
  // column, so that its undo record gets TRX_UNDO_UPD_EXTERN and purge frees
  // the old values.
  // @param table The table.
  // @param upd The update vector for the clustered index.
  static void set_update_extended(const dict_table_t *table, upd_t *upd);

  // Marks or unmarks extended column data as deleted.
  // Used during delete operations (mark) and rollbacks (unmark).
  // @param table The table.
  // @param trx_id The transaction ID.
  // @param upd The update vector (if only some columns are affected), or
  // nullptr.
  // @param row_entry The row entry containing the extended column references.
  // @param del_mark True to mark as deleted, false to unmark.
  // @return DB_SUCCESS or an error code.
  static dberr_t mark_delete(const dict_table_t *table, trx_id_t trx_id,
                             const upd_t *upd, const dtuple_t *row_entry,
                             bool del_mark);

  // Purges extended columns for a record specified by a cursor.
  // Used during purge when a full row_entry is not readily available.
  // @param table The table.
  // @param pcur Cursor pointing to the record.
  // @param roll_ptr Roll pointer that the record must have to be purged.
  // @return DB_SUCCESS or an error code.
  static dberr_t purge_at_pcur(const dict_table_t *table, btr_pcur_t *pcur,
                               roll_ptr_t roll_ptr);

  // Rolls back inserted extended columns for a given row.
  // Used when rolling back an entire row insertion.
  // @param table The table.
  // @param row_entry The row being rolled back.
  // @param pcur Cursor pointing to the record.
  // @param trx_id Transaction ID that the record must have to be rolled back.
  // @return DB_SUCCESS or an error code.
  static dberr_t rollback_inserted(const dict_table_t *table,
                                   const dtuple_t *row_entry, btr_pcur_t *pcur,
                                   trx_id_t trx_id = TRX_ID_MAX);

  // Rolls back updated extended columns for a given row.
  // Only the columns present in the upd_t struct are affected.
  // @param table The table.
  // @param type undo record type e.g. TRX_UNDO_UPD_EXIST_REC
  // @param upd The update vector containing the fields to roll back.
  // @param undo_trx_id transaction ID of the record after rollback
  // @param undo_row row after rollback
  // @param cur_row updated row before rollback.
  // @param pcur Cursor pointing to the record.
  // @return DB_SUCCESS or an error code.
  static dberr_t rollback_updated(const dict_table_t *table, ulint type,
                                  const upd_t *upd, trx_id_t undo_trx_id,
                                  const dtuple_t *undo_row,
                                  const dtuple_t *cur_row, btr_pcur_t *pcur);

  // Purges the old versions of updated extended columns.
  // Called by the purge system to physically remove data no longer visible to
  // any active transaction.
  // @param table The table.
  // @param trx_id The transaction ID that created the new version.
  // @param upd The update vector containing the old data references.
  // @param reused_del_marked True if the update reused a delete marked record.
  // @return DB_SUCCESS or an error code.
  static dberr_t purge_updated(const dict_table_t *table, trx_id_t trx_id,
                               const upd_t *upd, bool reused_del_marked);

  // Fetches the data for a single extended column.
  // @param table The table.
  // @param col The column definition.
  // @param dest Destination buffer to store the fetched data.
  // @param dest_len Length of the destination buffer.
  // @param src Source buffer containing the extended column reference.
  // @param src_len Length of the source buffer.
  // @param[out] trx_ref If not nullptr, set to the transaction reference
  // returned by the storage interface's select().
  // @param[out] delete_trx_ref If not nullptr, set to the transaction
  // reference that marked the entry as deleted, or 0 if the storage interface's
  // select() reports the entry as not deleted.
  // @return DB_SUCCESS or an error code.
  static dberr_t fetch(const dict_table_t *table, const dict_col_t *col,
                       byte *dest, ulint dest_len, const byte *src,
                       ulint src_len, TrxRef *trx_ref = nullptr,
                       TrxRef *delete_trx_ref = nullptr);

  // Stores an extended column in MySQL true-VARCHAR format: length prefix,
  // REF, and payload fetched from extended storage.
  // @param table The table.
  // @param col The column definition.
  // @param dest Destination buffer in MySQL true-VARCHAR format.
  // @param mysql_col_len Total capacity of dest (templ->mysql_col_len).
  // @param length_bytes True-VARCHAR length-prefix size.
  // @param ref_data Reference bytes stored in the record.
  // @param ref_len Length of ref_data; must equal
  // dfield_t::extended_ref_size().
  // @return DB_SUCCESS or an error code.
  static dberr_t store_mysql_true_varchar(const dict_table_t *table,
                                          const dict_col_t *col, byte *dest,
                                          ulint mysql_col_len,
                                          ulint length_bytes,
                                          const byte *ref_data, ulint ref_len);

  // Checks if the record holds an empty reference for an extended column,
  // i.e. the record is inserted but the column value is not yet in the column
  // store. Like an incomplete externally stored field, such a record should
  // only be seen by READ UNCOMMITTED transactions or by the end range check.
  // The caller must ignore the record.
  // @param field The index field.
  // @param data Field data in the record.
  // @param len Length of the field data.
  // @param prebuilt The prebuilt of the reading transaction.
  // @return true if the column is stored by extension and the reference is
  // empty.
  static bool check_empty_ref(const dict_field_t *field, const byte *data,
                              ulint len, const row_prebuilt_t *prebuilt);

  // Converts a MySQL true-varchar value for an extended column to InnoDB
  // tuple format.
  // @param dfield Destination field; its type must already be set.
  // @param row_format_col true if mysql_data is from a MySQL row.
  // @param mysql_data MySQL-format true-varchar value.
  static void store_innodb_true_varchar(dfield_t *dfield, bool row_format_col,
                                        const byte *mysql_data);

  // Returns the total length of an extended column's MySQL true-VARCHAR key
  // value including length prefix.
  // @param col The extended column definition.
  // @param prefix_len The index field's prefix_len, or 0 if unprefixed.
  static uint32_t get_mysql_true_varchar_length(const dict_col_t *col,
                                                ulint prefix_len);

  // Allocates memory and fetches the data for a single extended column.
  // @param table The table.
  // @param col The column definition.
  // @param[in,out] data On input, a pointer to the reference; on output, a
  // pointer to the fetched data.
  // @param[in,out] data_len On input, the length of the reference; on output,
  // the length of the fetched data.
  // @param heap Memory heap to allocate from.
  // @return DB_SUCCESS or an error code.
  static dberr_t allocate_fetch(const dict_table_t *table,
                                const dict_col_t *col, const byte *&data,
                                ulint &data_len, mem_heap_t *heap);

 private:
  std::shared_ptr<const TypeContext> type_context_;
  StorageCtx *storage_ctx_ = nullptr;
  dtype_t mysql_type_{};
};

// Throttle for errors logged by the purge paths. A persistent failure would
// otherwise log the same error for every purged row. At most one error is
// logged per window, shared by all purge error sites and all purge threads.
// @param[out] suppressed Number of errors suppressed since the last one logged.
// @return true if the error should be logged now.
bool purge_error_log_allowed(uint64_t &suppressed);

// Returns the note to append to a logged purge error when errors were
// suppressed before it.
std::string purge_error_suppressed_note(uint64_t suppressed);

// Where an error is reported from. BACKGROUND (purge, rollback, loading of
// resurrected tables) never raises a client error.
enum class Err_origin { DEFAULT, BACKGROUND };

// Marks the current thread as background while in scope, so that errors
// reported through Report_error are never raised to a client THD, even a
// temporary one.
class Background_guard {
 public:
  Background_guard();
  ~Background_guard();
  Background_guard(const Background_guard &) = delete;
  Background_guard &operator=(const Background_guard &) = delete;
};

// Reports an error when the full expression ends. Usage:
//   Report_error() << "Error creating store: " << msg;
//   Report_error(Err_origin::BACKGROUND) << "...";
//   Report_error(Err_origin::DEFAULT, true) << "...";  // always log as well
// The message is raised to the client if the origin is not BACKGROUND and the
// thread has a THD. Otherwise, or if force_log is set, it is also written to
// the error log.
class Report_error {
 public:
  explicit Report_error(Err_origin origin = Err_origin::DEFAULT,
                        bool force_log = false)
      : m_origin(origin), m_force_log(force_log) {}
  ~Report_error();
  Report_error(const Report_error &) = delete;
  Report_error &operator=(const Report_error &) = delete;

  template <typename T>
  Report_error &operator<<(const T &value) {
    m_oss << value;
    return *this;
  }

 private:
  Err_origin m_origin;
  bool m_force_log;
  std::ostringstream m_oss;
};

}  // namespace innodb
}  // namespace villagesql

#endif  // STORAGE_INNOBASE_VILLAGESQL_CUSTOM_COLUMN_H_
