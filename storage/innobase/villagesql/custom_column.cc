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
#include "custom_column.h"
#include "custom_index.h"

#include <atomic>
#include <chrono>
#include <functional>
#include <optional>
#include <unordered_set>
#include <vector>

#include "debug_sync.h"
#include "scope_guard.h"
#include "sql/auto_thd.h"
#include "sql/create_field.h"
#include "sql/current_thd.h"
#include "sql/dd/cache/dictionary_client.h"
#include "sql/dd/types/column.h"
#include "sql/dd/types/table.h"
#include "sql/field.h"
#include "sql/handler.h"
#include "sql/mdl.h"
#include "sql/table.h"
#include "storage/innobase/include/btr0pcur.h"
#include "storage/innobase/include/dict0dd.h"
#include "storage/innobase/include/dict0dict.h"
#include "storage/innobase/include/dict0mem.h"
#include "storage/innobase/include/fil0fil.h"
#include "storage/innobase/include/ha_prototypes.h"
#include "storage/innobase/include/log0chkp.h"
#include "storage/innobase/include/mem0mem.h"
#include "storage/innobase/include/mtr0mtr.h"
#include "storage/innobase/include/rem0types.h"
#include "storage/innobase/include/row0log.h"
#include "storage/innobase/include/row0mysql.h"
#include "storage/innobase/include/row0row.h"
#include "storage/innobase/include/row0upd.h"
#include "storage/innobase/include/trx0rec.h"
#include "storage/innobase/include/univ.i"
#include "storage/innobase/rem/rec.h"
#include "string_with_len.h"
#include "villagesql/include/error.h"
#include "villagesql/schema/descriptor/type_context.h"
#include "villagesql/schema/victionary_client.h"
#include "villagesql/types/util.h"

namespace villagesql {
namespace innodb {

const std::optional<Custom_column::StorageIntf> &
Custom_column::storage_interface() const {
  return type_context_->storage_intf();
}

bool Custom_column::check_add_drop(const Alter_inplace_info *ha_alter_info,
                                   const TABLE *table, bool raise_error) {
  auto has_extended = [](const TypeContext *tc) {
    return tc != nullptr && tc->storage_intf().has_value();
  };

  const char *column = nullptr;

  // Build set of old Field* objects being kept; also check any added column.
  std::unordered_set<const Field *> kept;
  for (const Create_field &f : ha_alter_info->alter_info->create_list) {
    if (f.field != nullptr)
      kept.insert(f.field);
    else if (has_extended(f.custom_type_context))
      column = f.field_name;  // ADD of extended-storage column
  }

  // Any old field absent from kept is being dropped.
  for (uint i = 0; column == nullptr && table->field[i]; i++) {
    const Field *f = table->field[i];
    if (!kept.count(f) && has_extended(f->get_type_context())) {
      column = f->field_name;
    }
  }

  // TODO(villagesql-indexing): Support INSTANT ALTER for custom columns with
  // column store.
  if (column != nullptr && raise_error) {
    villagesql_error(
        "Custom column: Column store is not supported for ALGORITHM=INSTANT, "
        "as used by column '%s'.",
        MYF(0), column);
  }
  return column != nullptr;
}

bool Custom_column::check_for_ddl(const TABLE *table, bool compressed) {
  const bool partitioned = table->part_info != nullptr;
  if (!compressed && !partitioned) return false;

  for (uint i = 0; i < table->s->fields; i++) {
    const Field *f = table->field[i];
    const TypeContext *tc = f->get_type_context();
    // Only stored columns get extended storage, see load().
    if (f->is_virtual_gcol() || tc == nullptr || !tc->storage_intf()) continue;
    if (compressed) {
      villagesql_error(
          "Custom column: Column store is not supported for "
          "ROW_FORMAT=COMPRESSED, as used by column '%s'.",
          MYF(0), f->field_name);
    } else {
      // TODO(villagesql-indexing): Support column storage on partitioned
      // tables. The storage reference is saved per table, not per partition.
      villagesql_error(
          "Custom column: Column store is not supported on partitioned "
          "tables, as used by column '%s'.",
          MYF(0), f->field_name);
    }
    return true;
  }
  return false;
}

bool Custom_column::supports_online(Alter_inplace_info *ha_alter_info,
                                    const TABLE *table,
                                    const dict_table_t *dict_table) {
  // TODO(villagesql-indexing): Enable online DDL for column storage.
  if (!dict_table->has_extended_storage &&
      !check_add_drop(ha_alter_info, table, false)) {
    return true;
  }
  ha_alter_info->unsupported_reason =
      "Online DDL is not supported with custom column storage";
  return false;
}

bool Custom_column::alter_extended_storage(
    const Alter_inplace_info *ha_alter_info) {
  for (const Create_field &f : ha_alter_info->alter_info->create_list) {
    if (f.field == nullptr) continue;  // Added column.

    const bool old_extended = f.field->has_external_storage();
    const bool new_extended = f.custom_type_context != nullptr &&
                              f.custom_type_context->storage_intf().has_value();
    if (!old_extended && !new_extended) continue;

    if (old_extended != new_extended ||
        !f.field->get_type_context()->is_compatible_with(
            *f.custom_type_context)) {
      return true;
    }
  }
  return false;
}

Custom_column::Info Custom_column::get_from_field(const dict_field_t *field,
                                                  const dict_index_t *index) {
  // A mapping B-tree stores column references, not values of the custom type.
  if (index != nullptr && index->has_mapping_btree()) {
    return {nullptr, true};
  }

  bool ascending = true;
  Custom_column *custom_column = nullptr;

  if (field) {
    ascending = field->is_ascending;
    custom_column = field->col ? field->col->custom_column : nullptr;
  }
  return {custom_column, ascending};
}

Custom_column::Info Custom_column::get_from_position(const dict_index_t *index,
                                                     size_t position) {
  if (dict_index_is_ibuf(index)) {
    return {nullptr, true};
  }
  return get_from_field(index->get_field(position), index);
}

int Custom_column::compare(const unsigned char *data1, size_t len1,
                           const unsigned char *data2, size_t len2) const {
  return type_context_->compare_op().invoke(data1, len1, data2, len2);
}

bool Custom_column::matches_mysql_type(const Field *field) const {
  ulint is_unsigned;
  ulint col_type = get_innobase_type_from_mysql_type(&is_unsigned, field);
  return col_type == mysql_type_.mtype;
}

void Custom_column::load(dict_table_t *table, dict_col_t *col,
                         const Field *sql_field, const dd::Column *dd_col) {
  ut_ad(!col->custom_column);

  if (!sql_field->has_type_context()) return;

  auto tc = AcquireTypeContextClientManaged(sql_field->get_type_context());
  if (!tc) return;

  void *mem = mem_heap_alloc(table->heap, sizeof(Custom_column));
  col->custom_column = new (mem) Custom_column(std::move(tc));

  auto &custom_column = col->custom_column;
  col->copy_type(&custom_column->mysql_type_);

  if (!custom_column->stored_by_extension()) return;

  // InnoDB persists only the fixed-size REF; the actual value lives in the
  // extension's storage. Represent the dict column as a fixed BIGINT UNSIGNED
  // so row-size accounting, record layout, and comparisons reflect the REF.
  // The SQL Field remains VARCHAR (see PT_custom_type) because row conversion
  // stages the REF and extension payload in its buffer.
  col->mtype = DATA_INT;
  col->len = sizeof(Custom_column::Ref);
  col->prtype =
      (col->prtype & DATA_NOT_NULL) | DATA_UNSIGNED |
      (custom_column->is_long_true_varchar() ? DATA_LONG_TRUE_VARCHAR : 0);
  col->mbminmaxlen = 0;

  table->has_extended_storage = true;

  // Check DD for an existing storage reference.
  const char *store_key = dd_column_key_strings[DD_EXTENDED_STORAGE_REF];
  if (dd_col == nullptr || !dd_col->se_private_data().exists(store_key)) {
    return;
  }

  StorageRef storage_ref;
  dd_col->se_private_data().get(store_key, &storage_ref);

  auto arena_alloc = [](Arena::Type *ctx, uint32_t sz) -> void * {
    return mem_heap_zalloc(reinterpret_cast<mem_heap_t *>(ctx), sz);
  };
  const auto &intf = col->custom_column->storage_interface();
  char error_msg[Custom_column::ERROR_MSG_SIZE] = {};

  ut_ad(intf);
  bool err = !intf || intf->load(storage_ref,
                                 reinterpret_cast<Arena::Type *>(table->heap),
                                 arena_alloc, &custom_column->storage_ctx_,
                                 error_msg, sizeof(error_msg));

  error_msg[sizeof(error_msg) - 1] = '\0';
  if (err) {
    Report_error(Err_origin::BACKGROUND)
        << "Error loading custom column store: " << error_msg;
    col->custom_column->set_storage_ctx(nullptr);
  } else {
    custom_column->storage_ctx_->ref = storage_ref;
  }
}

void Custom_column::free_all(dict_table_t *table) {
  for (ulint i = 0; i < table->n_def; i++) {
    dict_col_t *col = &table->cols[i];
    if (col->custom_column) {
      Custom_column *custom_column = col->custom_column;
      if (custom_column->storage_ctx()) {
        const auto &intf = custom_column->storage_interface();
        char error_msg[ERROR_MSG_SIZE] = {};
        if (intf && intf->unload(custom_column->storage_ctx(), error_msg,
                                 sizeof(error_msg))) {
          error_msg[sizeof(error_msg) - 1] = '\0';
          Report_error(Err_origin::BACKGROUND)
              << "Error unloading custom column store: " << error_msg;
        }
      }
      custom_column->~Custom_column();
      col->custom_column = nullptr;
    }
  }
}

void Custom_column::load_all(dict_table_t *table) {
  auto log_warning = [table](const char *mesg) {
    LogVSQL(WARNING_LEVEL,
            "Cannot load custom columns for table '%s': %s during recovery",
            table->name.m_name, mesg);
  };

  // Extension system must be initialized to load custom columns.
  if (!VictionaryClient::instance().is_initialized()) {
    log_warning("extension system not initialized");
    ut_ad(false);
    return;
  }

  THD *thd = current_thd;
  if (!thd) {
    log_warning("THD unavailable");
    ut_ad(false);
    return;
  }
  dd::cache::Dictionary_client *dc = dd::get_dd_client(thd);
  dd::cache::Dictionary_client::Auto_releaser releaser(dc);

  // Get schema and table name from table.
  dd::String_type schema;
  dd::String_type tablename;
  if (dc->get_table_name_by_se_private_id(handler_name, table->id, &schema,
                                          &tablename)) {
    log_warning("failed to get table name by ID");
    ut_ad(false);
    return;
  }

  // Check if partitioned table.
  if (schema.empty()) {
    if (dc->get_table_name_by_partition_se_private_id(handler_name, table->id,
                                                      &schema, &tablename) ||
        schema.empty()) {
      log_warning("failed to get partition table name");
      ut_ad(false);
      return;
    }
  }

  // The DD client requires a shared MDL lock on the table. It is not held
  // during XA recovery. If the caller already holds one, MDL hands out a cloned
  // explicit ticket, so releasing ours leaves the caller's lock intact.
  MDL_ticket *mdl_ticket = nullptr;
  if (dd_mdl_acquire(thd, &mdl_ticket, schema.c_str(), tablename.c_str())) {
    log_warning("failed to acquire MDL lock");
    ut_ad(false);
    return;
  }
  const auto mdl_guard = create_scope_guard(
      [thd, &mdl_ticket]() { dd_mdl_release(thd, &mdl_ticket); });

  // Acquire the DD table object.
  const dd::Table *dd_table;
  if (dc->acquire(schema, tablename, &dd_table) || dd_table == nullptr) {
    log_warning("failed to acquire DD table");
    ut_ad(false);
    return;
  }

  // Build TABLE_SHARE object.
  TABLE_SHARE ts;
  TABLE td;
  int error = acquire_uncached_table(thd, dc, dd_table, nullptr, &ts, &td);
  if (error != 0) {
    log_warning("failed to build TABLE_SHARE");
    ut_ad(false);
    return;
  }

  // Check and load all custom column descriptors.
  uint col_index = 0;
  for (uint i = 0; i < ts.fields; i++) {
    Field *field = td.field[i];

    // Skip virtual columns.
    if (field->is_virtual_gcol()) {
      ut_ad(table->n_v_def > 0);
      continue;
    }
    ut_ad(dict_table_mysql_pos_to_innodb(table, field->field_index()) ==
          col_index);
    ut_a(col_index < table->get_n_user_cols());

    dict_col_t *col = &table->cols[col_index];
    const dd::Column *dd_col = dd_find_column(dd_table, field->field_name);

    // Load custom column information if this field has a custom type. Skip
    // columns already loaded so that load_all() can be called repeatedly.
    if (col->custom_column == nullptr) {
      Custom_column::load(table, col, field, dd_col);
    }
    ++col_index;
  }

  Custom_index::load_all(table, dd_table, &ts);

  // Clean up the TABLE_SHARE and TABLE.
  release_uncached_table(&ts, &td);
}

void Custom_column::load_resurrected() {
  Background_guard background;
  std::vector<dict_table_t *> tables;
  dict_sys_mutex_enter();
  for (auto table : dict_sys->table_LRU.removable()) {
    if (DICT_TF2_FLAG_IS_SET(table, DICT_TF2_RESURRECT_PREPARED) &&
        !table->is_corrupted() && !dict_table_is_sdi(table->id)) {
      table->acquire_with_lock();
      tables.push_back(table);
    }
  }
  dict_sys_mutex_exit();

  if (tables.empty()) {
    return;
  }

  // No THD exists when called from XA recovery during server startup.
  std::optional<Auto_THD> auto_thd;
  if (current_thd == nullptr) {
    auto_thd.emplace();
  }

  for (auto *table : tables) {
    load_all(table);
    table->release();
  }
}

static thread_local uint32_t background_depth = 0;

Background_guard::Background_guard() { background_depth++; }

Background_guard::~Background_guard() { background_depth--; }

Report_error::~Report_error() {
  const std::string msg = m_oss.str();
  bool raised = false;
  if (m_origin != Err_origin::BACKGROUND && background_depth == 0 &&
      current_thd != nullptr) {
    villagesql_error("%s", MYF(0), msg.c_str());
    raised = true;
  }
  if (!raised || m_force_log) {
    ib::error(ER_VILLAGESQL_GENERIC_MESSAGE) << msg;
  }
}

bool purge_error_log_allowed(uint64_t &suppressed) {
  static ib::Throttler throttler{std::chrono::seconds{60}};
  static std::atomic<uint64_t> n_suppressed{0};

  if (!throttler.apply()) {
    n_suppressed.fetch_add(1, std::memory_order_relaxed);
    suppressed = 0;
    return false;
  }
  suppressed = n_suppressed.exchange(0, std::memory_order_relaxed);
  return true;
}

std::string purge_error_suppressed_note(uint64_t suppressed) {
  if (suppressed == 0) {
    return "";
  }
  return " (" + std::to_string(suppressed) +
         " similar purge errors suppressed in the last 60 seconds)";
}

static void log_extended_error(const char *operation, const dict_table_t *table,
                               const dict_index_t *index, uint32_t field_num,
                               Err_origin origin = Err_origin::DEFAULT) {
  if (table == nullptr) {
    ut_a(index);
    dict_field_t *ind_field = index->get_field(field_num);
    dict_col_t *col = ind_field->col;

    table = index->table;
    field_num = col->ind;
  }

  std::string schema_name;
  std::string table_name;

  table->get_table_name(schema_name, table_name);

  Report_error(origin) << "Failed custom column store operation: " << operation
                       << ", schema: " << schema_name
                       << ", table: " << table_name
                       << ", column: " << table->get_col_name(field_num);
}

void Custom_column::save_ref(dict_col_t *col, dd::Column *dd_col) {
  if (dd_col == nullptr || col == nullptr || !col->stored_by_extn()) {
    return;
  }
  const char *store_key = dd_column_key_strings[DD_EXTENDED_STORAGE_REF];

  auto &custom_column = col->custom_column;
  if (!custom_column->storage_ctx()) {
    Report_error(Err_origin::BACKGROUND)
        << "dd_write: Uninitialized custom column store";
    return;
  }
  dd_col->se_private_data().set(store_key, custom_column->storage_ctx_->ref);
}

static dberr_t create_column_storage(const dict_col_t *col, mem_heap_t *heap,
                                     space_id_t space, trx_id_t trx_id) {
  // Ensure VillageSQL allocator alignment matches InnoDB memory alignment
  static_assert(Arena::MIN_ALIGNMENT <= UNIV_MEM_ALIGNMENT,
                "Arena::MIN_ALIGNMENT exceeds UNIV_MEM_ALIGNMENT");

  if (!col->stored_by_extn()) {
    return DB_SUCCESS;
  }

  auto arena_alloc = [](Arena::Type *ctx, uint32_t sz) -> void * {
    return mem_heap_zalloc(reinterpret_cast<mem_heap_t *>(ctx), sz);
  };

  auto &custom_column = col->custom_column;
  const auto &intf = custom_column->storage_interface();

  Custom_column::StorageCtx *ctx = nullptr;
  char error_msg[Custom_column::ERROR_MSG_SIZE] = {};

  ut_ad(intf);
  bool failed =
      !intf || intf->create(space, trx_id, custom_column->get_len(),
                            reinterpret_cast<Arena::Type *>(heap), arena_alloc,
                            &ctx, error_msg, sizeof(error_msg));

  error_msg[sizeof(error_msg) - 1] = '\0';
  if (failed) {
    Report_error() << "Error creating custom column store: " << error_msg;
    return DB_VILLAGESQL_ERROR;
  }
  custom_column->set_storage_ctx(ctx);
  return DB_SUCCESS;
}

dberr_t Custom_column::create(const dict_table_t *table, trx_id_t trx_id) {
  if (!table->has_extended_storage) {
    return DB_SUCCESS;
  }
  for (uint i = 0; i < table->n_def; i++) {
    const dict_col_t *col = table->get_col(i);
    dberr_t err = create_column_storage(col, table->heap, table->space, trx_id);

    if (err != DB_SUCCESS) {
      log_extended_error("Create", table, nullptr, i);
      return err;
    }
  }
  return DB_SUCCESS;
}

static dberr_t drop_column_storage(const dict_col_t *col, trx_id_t trx_id) {
  if (!col->stored_by_extn()) {
    return DB_SUCCESS;
  }

  auto &custom_column = col->custom_column;
  if (!custom_column->storage_ctx()) {
    Report_error(Err_origin::DEFAULT, /*force_log=*/true)
        << "Drop: Uninitialized custom column store";
    return DB_VILLAGESQL_ERROR;
  }
  const auto &intf = custom_column->storage_interface();
  char error_msg[Custom_column::ERROR_MSG_SIZE] = {};

  ut_ad(intf);
  bool failed = !intf || intf->drop(custom_column->storage_ctx(), trx_id,
                                    error_msg, sizeof(error_msg));
  custom_column->set_storage_ctx(nullptr);

  error_msg[sizeof(error_msg) - 1] = '\0';
  if (failed) {
    Report_error() << "Error dropping custom column store: " << error_msg;
    return DB_VILLAGESQL_ERROR;
  }
  return DB_SUCCESS;
}

dberr_t Custom_column::drop(const dict_table_t *table, trx_id_t trx_id) {
  if (!table->has_extended_storage) {
    return DB_SUCCESS;
  }
  // Errors are ignored here, so they must not be raised to the client.
  Background_guard background;
  for (uint i = 0; i < table->n_def; i++) {
    const dict_col_t *col = table->get_col(i);
    dberr_t err = drop_column_storage(col, trx_id);

    if (err != DB_SUCCESS) {
      // Log error and continue dropping other columns.
      // TODO(villagesql-indexing): Return the error once drop no longer
      // releases the storage context.
      log_extended_error("Drop", table, nullptr, i);
      continue;
    }
  }
  return DB_SUCCESS;
}

static dberr_t insert_in_column_store(const dict_col_t *col, mtr_t *mtr,
                                      trx_id_t trx_id, const dfield_t *field,
                                      Custom_column::Ref &ref) {
  ulint col_data_len = 0;
  Custom_column::Data col_data{};
  col_data.data = field->get_extended_data(col_data_len);
  col_data.length = static_cast<uint32_t>(col_data_len);

  if (!col_data.data || col_data.length == 0) {
    Report_error() << "Insert: Invalid custom column data";
    return DB_VILLAGESQL_ERROR;
  }

  auto &custom_column = col->custom_column;
  if (!custom_column->storage_ctx()) {
    Report_error(Err_origin::DEFAULT, /*force_log=*/true)
        << "Insert: Uninitialized custom column store";
    return DB_VILLAGESQL_ERROR;
  }

  const auto &intf = custom_column->storage_interface();
  char error_msg[Custom_column::ERROR_MSG_SIZE] = {};

  ut_ad(intf);
  bool failed =
      !intf || intf->insert(custom_column->storage_ctx(), mtr, trx_id, col_data,
                            &ref, error_msg, sizeof(error_msg));

  error_msg[sizeof(error_msg) - 1] = '\0';
  if (failed) {
    Report_error() << "Error inserting data into custom column store: "
                   << error_msg;
    return DB_VILLAGESQL_ERROR;
  }
  return DB_SUCCESS;
}

static dberr_t insert_impl(const dict_index_t *index, uint32_t index_field_num,
                           dfield_t *data_field, trx_id_t trx_id,
                           btr_pcur_t *pcur, ulint *offsets,
                           mem_heap_t **heap) {
  if (!data_field->is_extended() || dfield_is_null(data_field)) {
    return DB_SUCCESS;
  }
  mtr_t mtr;

  log_free_check();
  mtr_start(&mtr);
  dict_disable_redo_if_temporary(index->table, &mtr);

  ut_a(pcur->restore_position(BTR_MODIFY_LEAF, &mtr, UT_LOCATION_HERE));
  ut_a(pcur->m_rel_pos == BTR_PCUR_ON);
  rec_t *rec = pcur->get_rec();

  // Reset debug entries in offset in case record position has changed.
  rec_offs_make_valid(rec, index, offsets);
  ut_ad(rec_offs_validate(rec, index, offsets));

  dict_field_t *ind_field = index->get_field(index_field_num);
  dict_col_t *col = ind_field->col;
  ut_a(col->stored_by_extn());

  // Insert into column storage and get reference value
  Custom_column::Ref ref_val = Custom_column::EMPTY_REF;
  auto error = insert_in_column_store(col, &mtr, trx_id, data_field, ref_val);
  if (error != DB_SUCCESS) {
    mtr_commit(&mtr);
    return error;
  }

  // Update B-Tree record reference
  ulint ref_len = 0;
  ulint ref_off =
      rec_get_nth_field_offs(index, offsets, index_field_num, &ref_len);
  ut_a(ref_len == data_field->extended_ref_size());
  mlog_write_ull(rec + ref_off, ref_val, &mtr);

  // Update tuple reference for row logging
  data_field->set_extended_ref(ref_val);

  // We insert each extended column in a separate mtr. It is safe as the
  // column reference is also persisted in the inserted record.
  mtr_commit(&mtr);

  return DB_SUCCESS;
}

dberr_t Custom_column::insert(dict_table_t *table, trx_id_t trx_id,
                              const dtuple_t *index_entry, ulint *offsets,
                              mem_heap_t **heap) {
  DEBUG_SYNC_C("villagesql_ins_clust_before_column_insert");

  if (!table->has_extended_storage) {
    return DB_SUCCESS;
  }
  if (table->is_intrinsic()) {
    trx_id = INTRINSIC_TRX_ID;
  }

  dict_index_t *index = table->first_index();
  btr_pcur_t pcur;

  mtr_t mtr;
  mtr_start(&mtr);
  // Position the cursor to B-tree record inserted.
  pcur.open(index, 0, index_entry, PAGE_CUR_LE, BTR_SEARCH_LEAF, &mtr,
            UT_LOCATION_HERE);

  // Compute the offsets of the inserted record here: the direct insert into an
  // intrinsic table does not compute them for the caller.
  offsets = rec_get_offsets(pcur.get_rec(), index, offsets, ULINT_UNDEFINED,
                            UT_LOCATION_HERE, heap);

  pcur.store_position(&mtr);
  mtr_commit(&mtr);

  ut_a(index->is_clustered());

  for (uint32_t i = 0; i < index_entry->n_fields; i++) {
    dfield_t *field = dtuple_get_nth_field(index_entry, i);

    // Insert into column storage and get reference value
    dberr_t error = insert_impl(index, i, field, trx_id, &pcur, offsets, heap);
    if (error != DB_SUCCESS) {
      log_extended_error("Insert", nullptr, index, i);
      pcur.close();
      return error;
    }
  }

  mtr_start(&mtr);
  ut_a(pcur.restore_position(BTR_SEARCH_LEAF, &mtr, UT_LOCATION_HERE));

  if (dict_index_is_online_ddl(index)) {
    row_log_table_insert(pcur.get_rec(), index_entry, index, offsets);
  }
  mtr_commit(&mtr);
  pcur.close();

  return DB_SUCCESS;
}

dberr_t Custom_column::insert_for_rebuild(const dict_table_t *old_table,
                                          const dict_table_t *new_table,
                                          const ulint *col_map, trx_id_t trx_id,
                                          dtuple_t *row, mem_heap_t *heap,
                                          Flush_observer *observer) {
  // This function may be called while holding an open cursor and page latches
  // on the old table. This is safe because the latching order is clustered
  // index followed by column store, when needed. Also, the column store is
  // newly created and cannot yet be accessed by other transactions.
  //
  // Do not call log_free_check() in this path. We may be holding latches.
  // The redo volume is small because only page allocation is logged. Content
  // pages are written without redo and flushed by the observer.
  if (row == nullptr || old_table == new_table ||
      !new_table->has_extended_storage) {
    return DB_SUCCESS;
  }

  mem_heap_t *data_heap = nullptr;
  const auto heap_guard = create_scope_guard([&data_heap]() {
    if (data_heap != nullptr) mem_heap_free(data_heap);
  });

  // Fetch the values that come from the old column store.
  const ulint n_old_user_cols = old_table->get_n_user_cols();
  ut_a(col_map != nullptr);
  for (ulint old_col_ind = 0; old_col_ind < n_old_user_cols; old_col_ind++) {
    const ulint new_col_ind = col_map[old_col_ind];
    if (new_col_ind == ULINT_UNDEFINED) continue;

    const dict_col_t *old_col = old_table->get_col(old_col_ind);
    if (!old_col->stored_by_extn()) continue;

    dfield_t *field = dtuple_get_nth_field(row, new_col_ind);
    if (dfield_is_null(field)) continue;

    if (data_heap == nullptr) {
      data_heap = mem_heap_create(1024, UT_LOCATION_HERE);
    }

    auto *data = static_cast<const byte *>(dfield_get_data(field));
    ulint len = dfield_get_len(field);
    auto err = allocate_fetch(old_table, old_col, data, len, data_heap);
    if (err != DB_SUCCESS) {
      Report_error() << "DDL rebuild: Custom column allocate and fetch failed";
      return err;
    }
    dfield_set_data(field, data, len);
  }

  for (ulint i = 0; i < new_table->get_n_user_cols(); i++) {
    const dict_col_t *col = new_table->get_col(i);
    if (!col->stored_by_extn()) continue;

    dfield_t *field = dtuple_get_nth_field(row, i);
    if (dfield_is_null(field)) continue;
    ut_a(field->is_extended());

    mtr_t mtr;
    mtr_start(&mtr);

    ut_a(observer != nullptr);
    mtr.set_log_mode(MTR_LOG_NO_REDO);
    mtr.set_flush_observer(observer);

    ut_d(fil_space_inc_redo_skipped_count(new_table->space));
    Custom_column::Ref ref_val = Custom_column::EMPTY_REF;
    auto err = insert_in_column_store(col, &mtr, trx_id, field, ref_val);
    mtr_commit(&mtr);
    ut_d(fil_space_dec_redo_skipped_count(new_table->space));

    if (err != DB_SUCCESS) {
      log_extended_error("Insert", new_table, nullptr, col->ind);
      return err;
    }

    auto *ref = static_cast<byte *>(
        mem_heap_alloc(heap, dfield_t::extended_ref_size()));
    mach_write_to_8(ref, ref_val);
    dfield_set_data(field, ref, dfield_t::extended_ref_size());
  }
  return DB_SUCCESS;
}

static dberr_t mark_in_column_store(dict_col_t *col, mtr_t *mtr,
                                    trx_id_t trx_id, Custom_column::Ref ref,
                                    bool del_mark) {
  auto &custom_column = col->custom_column;
  if (!custom_column->storage_ctx()) {
    Report_error(del_mark ? Err_origin::DEFAULT : Err_origin::BACKGROUND,
                 /*force_log=*/true)
        << (del_mark ? "Delete" : "Un-Delete")
        << ": Uninitialized custom column store.";
    return DB_VILLAGESQL_ERROR;
  }
  const auto &intf = custom_column->storage_interface();
  char error_msg[Custom_column::ERROR_MSG_SIZE] = {};

  ut_ad(intf);
  bool failed =
      !intf || intf->mark_delete(custom_column->storage_ctx(), mtr, trx_id, ref,
                                 del_mark, error_msg, sizeof(error_msg));

  error_msg[sizeof(error_msg) - 1] = '\0';
  if (failed) {
    Report_error(del_mark ? Err_origin::DEFAULT : Err_origin::BACKGROUND)
        << (del_mark ? "Delete" : "Un-Delete")
        << ": Error marking data in custom column store: " << error_msg;
    return DB_VILLAGESQL_ERROR;
  }
  return DB_SUCCESS;
}

static dberr_t mark_impl(const dict_index_t *index, uint32_t index_field_num,
                         const dfield_t *data_field, trx_id_t trx_id,
                         bool del_mark) {
  if (!data_field->is_extended() || dfield_is_null(data_field)) {
    return DB_SUCCESS;
  }
  // We delete mark each extended column in a separate mtr.
  log_free_check();
  mtr_t mtr;
  mtr_start(&mtr);
  dict_disable_redo_if_temporary(index->table, &mtr);

  dict_field_t *ind_field = index->get_field(index_field_num);
  dict_col_t *col = ind_field->col;
  ut_a(col->stored_by_extn());

  // Get the column reference from the field
  Custom_column::Ref ref_val = data_field->get_extended_ref();

  if (ref_val == Custom_column::EMPTY_REF) {
    Report_error(Err_origin::DEFAULT, /*force_log=*/true)
        << "Delete: Invalid custom column reference.";
    return DB_VILLAGESQL_ERROR;
  }
  dberr_t error = mark_in_column_store(col, &mtr, trx_id, ref_val, del_mark);
  mtr_commit(&mtr);

  return error;
}

bool Custom_column::primary_key_changed(const dict_table_t *table,
                                        const upd_t *upd) {
  if (!table->has_extended_storage) {
    return false;
  }

  const ulint n_uniq = dict_index_get_n_unique(table->first_index());
  for (ulint i = 0; i < upd_get_n_fields(upd); i++) {
    if (upd_get_nth_field(upd, i)->field_no < n_uniq) {
      return true;
    }
  }
  return false;
}

dberr_t Custom_column::mark_delete(const dict_table_t *table, trx_id_t trx_id,
                                   const upd_t *upd, const dtuple_t *row_entry,
                                   bool del_mark) {
  if (!table->has_extended_storage) {
    return DB_SUCCESS;
  }

  const dict_index_t *index = table->first_index();
  ut_a(index->is_clustered());

  dberr_t error = DB_SUCCESS;
  uint32_t num_fields = (upd == nullptr) ? index->n_fields : upd->n_fields;

  for (uint32_t i = 0; i < num_fields; i++) {
    // Get the index in row tuple
    uint32_t index_i = (upd == nullptr) ? i : upd->fields[i].field_no;

    dict_field_t *ind_field = index->get_field(index_i);
    uint32_t row_i = ind_field->col->ind;

    const dfield_t *field = dtuple_get_nth_field(row_entry, row_i);

    // Mark the column as deleted in the extended column store
    error = mark_impl(index, index_i, field, trx_id, del_mark);

    if (error != DB_SUCCESS) {
      log_extended_error(
          "Delete", nullptr, index, index_i,
          del_mark ? Err_origin::DEFAULT : Err_origin::BACKGROUND);
      break;
    }
  }
  return error;
}

static dberr_t purge_in_column_store(const dict_col_t *col, mtr_t *mtr,
                                     trx_id_t trx_id, Custom_column::Ref ref,
                                     bool is_purge, bool &logged);

// Frees the data of an extended column in the column store right away, for
// an update of an intrinsic table. Such a table has no undo log and no other
// readers, so the old value is never read again and is not delete marked.
static dberr_t free_impl(const dict_index_t *index, uint32_t index_field_num,
                         const dfield_t *data_field, trx_id_t trx_id) {
  if (!data_field->is_extended() || dfield_is_null(data_field)) {
    return DB_SUCCESS;
  }
  const Custom_column::Ref ref_val = data_field->get_extended_ref();
  if (ref_val == Custom_column::EMPTY_REF) {
    ib::error(ER_VILLAGESQL_GENERIC_MESSAGE)
        << "Update: Invalid custom column reference.";
    return DB_VILLAGESQL_ERROR;
  }
  log_free_check();
  mtr_t mtr;
  mtr_start(&mtr);
  dict_disable_redo_if_temporary(index->table, &mtr);

  bool logged = true;
  const dberr_t error =
      purge_in_column_store(index->get_field(index_field_num)->col, &mtr,
                            trx_id, ref_val, false, logged);
  mtr_commit(&mtr);
  return error;
}

dberr_t Custom_column::update(const dict_table_t *table, trx_id_t trx_id,
                              btr_pcur_t *pcur, upd_t *update, ulint *offsets,
                              mem_heap_t **heap) {
  if (!table->has_extended_storage || !update->update_extended) {
    return DB_SUCCESS;
  }
  if (table->is_intrinsic()) {
    trx_id = INTRINSIC_TRX_ID;
  }
  const dict_index_t *index = table->first_index();
  ut_a(index->is_clustered());

  dberr_t error = DB_SUCCESS;

  for (uint32_t i = 0; i < update->n_fields; i++) {
    upd_field_t *upd_field = upd_get_nth_field(update, i);
    uint32_t field_num = upd_field->field_no;

    // Step-1: Delete old columns. Those of an intrinsic table are freed.
    const dfield_t *old_field = &(upd_field->old_val);

    error = table->is_intrinsic()
                ? free_impl(index, field_num, old_field, trx_id)
                : mark_impl(index, field_num, old_field, trx_id, true);

    if (error != DB_SUCCESS) {
      log_extended_error("Update[Delete]", nullptr, index, field_num);
      break;
    }

    // Step-2: Insert new columns and update row references.
    dfield_t *new_field = &(upd_field->new_val);

    error =
        insert_impl(index, field_num, new_field, trx_id, pcur, offsets, heap);
    if (error != DB_SUCCESS) {
      log_extended_error("Update[Insert]", nullptr, index, field_num);
      break;
    }
  }
  return error;
}

// Frees the data of an extended column in the column store.
// @param[in] is_purge True if called by purge, where a persistent failure
// could repeat for every purged row, and the error is throttled. Rollback
// errors are always logged.
// @param[out] logged False if the error was suppressed by the throttle. The
// caller should then also skip its own error message, which would otherwise
// be logged without the throttle decision made here.
static dberr_t purge_in_column_store(const dict_col_t *col, mtr_t *mtr,
                                     trx_id_t trx_id, Custom_column::Ref ref,
                                     bool is_purge, bool &logged) {
  ut_a(col->stored_by_extn());
  logged = true;

  auto &custom_column = col->custom_column;
  if (!custom_column->storage_ctx()) {
    uint64_t suppressed = 0;
    logged = !is_purge || purge_error_log_allowed(suppressed);
    if (logged) {
      Report_error(Err_origin::BACKGROUND)
          << "Purge: Uninitialized custom column store."
          << purge_error_suppressed_note(suppressed);
    }
    return DB_VILLAGESQL_ERROR;
  }
  const auto &intf = custom_column->storage_interface();
  char error_msg[Custom_column::ERROR_MSG_SIZE] = {};

  ut_ad(intf);
  bool failed = !intf || intf->purge(custom_column->storage_ctx(), mtr, trx_id,
                                     ref, error_msg, sizeof(error_msg));

  error_msg[sizeof(error_msg) - 1] = '\0';
  if (failed) {
    uint64_t suppressed = 0;
    logged = !is_purge || purge_error_log_allowed(suppressed);
    if (logged) {
      Report_error(Err_origin::BACKGROUND)
          << "Purge: Error freeing data in custom column store: " << error_msg
          << purge_error_suppressed_note(suppressed);
    }
    return DB_VILLAGESQL_ERROR;
  }
  return DB_SUCCESS;
}

// Returns true if the data of an extended column must not be freed by purge
// yet, as a custom index entry referring to it is not purged yet. A delete
// marked record reused by another transaction has its index entry purged by
// the undo record of the delete, which may be handled by another purge thread,
// or may have failed. Freeing the data before that would leave the index entry
// referring to freed (or reused) data. The data is then leaked, which is
// acceptable as this is rare, and a warning is logged.
// The caller must not hold any page latch.
// TODO(villagesql-indexing): Reclaim the column store values leaked here.
static bool purge_skip_indexed(const dict_table_t *table, const dict_col_t *col,
                               Custom_column::Ref ref) {
  if (!Custom_index::has_pending_entry(table, col, ref)) {
    return false;
  }
  // A persistent failure of the index entry purge could repeat this for every
  // purged row. Log at most one warning per window, shared by all tables.
  static ib::Throttler skip_warn_throttler{std::chrono::seconds{60}};
  bool throttled = !skip_warn_throttler.apply();
  // The test of the skipped purge expects a warning for each table.
  DBUG_EXECUTE_IF("villagesql_skip_custom_index_purge", throttled = false;);
  if (throttled) {
    return true;
  }
  std::string schema_name;
  std::string table_name;
  table->get_table_name(schema_name, table_name);
  ib::warn(ER_VILLAGESQL_GENERIC_MESSAGE)
      << "Purge: Skipped freeing data of custom column "
      << table->get_col_name(col->ind) << " of table " << schema_name << "."
      << table_name
      << " as a custom index entry referring to it is not purged yet."
         " Further such warnings are suppressed for 60 seconds";
  return true;
}

dberr_t Custom_column::purge_updated(const dict_table_t *table, trx_id_t trx_id,
                                     const upd_t *upd) {
  if (!table->has_extended_storage) {
    return DB_SUCCESS;
  }
  const dict_index_t *index = table->first_index();
  ut_a(index->is_clustered());

  dberr_t error = DB_SUCCESS;

  for (uint32_t i = 0; i < upd->n_fields; i++) {
    // Get the index in row tuple.
    uint32_t index_i = upd->fields[i].field_no;

    dict_field_t *ind_field = index->get_field(index_i);
    dfield_t *data_field = &upd->fields[i].new_val;

    // Not an extended field or data value is NULL
    if (!data_field->is_extended() || dfield_is_null(data_field)) {
      continue;
    }

    Custom_column::Ref ref_val = data_field->get_extended_ref();
    // Extended reference is empty. The extended column data is not inserted
    // yet or is already freed. This is not expected in purge flow but we
    // ignore in release mode.
    ut_ad(ref_val != Custom_column::EMPTY_REF);
    if (ref_val == Custom_column::EMPTY_REF) {
      continue;
    }

    if (purge_skip_indexed(table, ind_field->col, ref_val)) {
      continue;
    }

    log_free_check();
    mtr_t mtr;
    mtr_start(&mtr);
    dict_disable_redo_if_temporary(table, &mtr);

    bool logged = true;
    error = purge_in_column_store(ind_field->col, &mtr, trx_id, ref_val,
                                  /*is_purge=*/true, logged);

    mtr_commit(&mtr);

    if (error != DB_SUCCESS) {
      if (logged) {
        log_extended_error("Remove Updated", nullptr, index, index_i,
                           Err_origin::BACKGROUND);
      }
      break;
    }
  }
  return error;
}

// Restores the cursor in a restarted mini-transaction.
// @return false if the record is no longer the one to purge.
using Purge_restore_cbk = std::function<bool(btr_pcur_t *, mtr_t *)>;

static dberr_t purge_impl(const dict_table_t *table, const upd_t *upd,
                          const dtuple_t *old_row, const dtuple_t *new_row,
                          btr_pcur_t *pcur, mem_heap_t *&heap, ulint *&offsets,
                          bool check_index_entries,
                          const Purge_restore_cbk &restore_cbk = nullptr) {
  ut_ad(table->has_extended_storage);

  const dict_index_t *index = table->first_index();
  ut_a(index->is_clustered());

  dberr_t error = DB_SUCCESS;

  const auto *trx_col = table->get_sys_col(DATA_TRX_ID);
  auto *trx_id_field = dtuple_get_nth_field(new_row, trx_col->ind);

  // Field length must match with Transaction ID length
  ut_a(dfield_get_len(trx_id_field) == DATA_TRX_ID_LEN);
  trx_id_t trx_id =
      trx_read_trx_id(static_cast<const byte *>(dfield_get_data(trx_id_field)));

  // Valid Transaction ID
  ut_ad(trx_id != TRX_ID_MAX);
  uint32_t num_fields = (upd == nullptr) ? index->n_fields : upd->n_fields;

  for (uint32_t i = 0; i < num_fields; i++) {
    // Get the index in row tuple.
    uint32_t index_i = (upd == nullptr) ? i : upd->fields[i].field_no;

    dict_field_t *ind_field = index->get_field(index_i);
    uint32_t row_i = ind_field->col->ind;

    dfield_t *data_field = dtuple_get_nth_field(new_row, row_i);

    // Not an extended field or data value is NULL
    if (!data_field->is_extended() || dfield_is_null(data_field)) {
      continue;
    }

    Custom_column::Ref ref_val = data_field->get_extended_ref();
    // Extended reference is empty. The extended column data is not inserted
    // yet or is already freed. This a valid intermediate storage state when
    // insert or rollback is in progress.
    if (ref_val == Custom_column::EMPTY_REF) {
      continue;
    }

    // For update, check the old row to verify if the reference value is
    // updated yet. If the record still points to the old reference skip
    // purging.
    if (old_row != nullptr) {
      ut_ad(upd);
      dfield_t *old_field = dtuple_get_nth_field(old_row, row_i);
      if (old_field->is_extended() && !dfield_is_null(old_field)) {
        Custom_column::Ref old_ref = old_field->get_extended_ref();
        if (ref_val == old_ref) continue;
      }
    }

    // Purge of a deleted row: skip freeing data that custom index entries still
    // refer to. No page latch is held here; the cursor is restored below.
    if (check_index_entries) {
      if (purge_skip_indexed(table, ind_field->col, ref_val)) {
        continue;
      }
    } else {
      // Rollback must not free data that a custom index entry still refers to.
      // has_pending_entry() is used as purge_skip_indexed() also logs.
      ut_ad(!Custom_index::has_pending_entry(table, ind_field->col, ref_val));
    }

    log_free_check();
    mtr_t mtr;
    mtr_start(&mtr);
    dict_disable_redo_if_temporary(table, &mtr);

    if (restore_cbk) {
      if (!restore_cbk(pcur, &mtr)) {
        mtr_commit(&mtr);
        return DB_SUCCESS;
      }
    } else {
      ut_a(pcur->restore_position(BTR_MODIFY_LEAF, &mtr, UT_LOCATION_HERE));
      ut_a(pcur->m_rel_pos == BTR_PCUR_ON);
    }

    // 1. Remove Extended column
    // check_index_entries is true for purge of a deleted row, and for removal
    // of a reused delete marked row on rollback. Other rollback errors are not
    // throttled.
    bool logged = true;
    error = purge_in_column_store(ind_field->col, &mtr, trx_id, ref_val,
                                  /*is_purge=*/check_index_entries, logged);

    if (error != DB_SUCCESS) {
      mtr_commit(&mtr);
      if (logged) {
        log_extended_error("Remove", nullptr, index, index_i,
                           Err_origin::BACKGROUND);
      }
      break;
    }

    // 2. Set B-Tree record reference empty
    rec_t *rec = pcur->get_rec();

    if (offsets == nullptr) {
      offsets = rec_get_offsets(rec, index, offsets, ULINT_UNDEFINED,
                                UT_LOCATION_HERE, &heap);
    } else {
      rec_offs_make_valid(rec, index, offsets);
      ut_ad(rec_offs_validate(rec, index, offsets));
    }

    ref_val = Custom_column::EMPTY_REF;
    ulint ref_len = 0;
    ulint ref_off = rec_get_nth_field_offs(index, offsets, index_i, &ref_len);
    ut_a(ref_len == data_field->extended_ref_size());

    mlog_write_ull(rec + ref_off, ref_val, &mtr);
    mtr_commit(&mtr);
  }

  return error;
}

dberr_t Custom_column::purge_at_pcur(const dict_table_t *table,
                                     btr_pcur_t *pcur, roll_ptr_t roll_ptr) {
  if (!table->has_extended_storage) {
    return DB_SUCCESS;
  }

  DBUG_EXECUTE_IF("villagesql_purge_clust_before_free", {
    const char act[] =
        "now SIGNAL purge_clust_removed WAIT_FOR purge_clust_continue";
    assert(opt_debug_sync_timeout > 0);
    assert(!debug_sync_set_action(current_thd, STRING_WITH_LEN(act)));
  });

  const dict_index_t *index = table->first_index();
  ut_a(index->is_clustered());

  mtr_t mtr;
  ulint *offsets = nullptr;
  mem_heap_t *heap = nullptr;

  // Offsets up to the roll pointer field are enough to read it.
  const ulint cbk_n_fields = index->get_sys_col_pos(DATA_ROLL_PTR) + 1;
  ulint cbk_offsets_buf[REC_OFFS_NORMAL_SIZE];
  rec_offs_init(cbk_offsets_buf);

  const Purge_restore_cbk restore_cbk = [&](btr_pcur_t *cbk_pcur,
                                            mtr_t *restore_mtr) {
    if (!cbk_pcur->restore_position(BTR_MODIFY_LEAF, restore_mtr,
                                    UT_LOCATION_HERE)) {
      return false;
    }
    ut_ad(cbk_pcur->m_rel_pos == BTR_PCUR_ON);

    // Allocated only if the buffer is too small.
    mem_heap_t *cbk_heap = nullptr;
    const rec_t *cur_rec = cbk_pcur->get_rec();
    const ulint *cur_offsets =
        rec_get_offsets(cur_rec, index, cbk_offsets_buf, cbk_n_fields,
                        UT_LOCATION_HERE, &cbk_heap);
    const bool unchanged =
        roll_ptr == row_get_rec_roll_ptr(cur_rec, index, cur_offsets);
    if (cbk_heap != nullptr) {
      mem_heap_free(cbk_heap);
    }
    return unchanged;
  };

  // Build row entry since it's not available during purge.
  mtr_start(&mtr);
  if (!restore_cbk(pcur, &mtr)) {
    mtr_commit(&mtr);
    return DB_SUCCESS;
  }

  rec_t *rec = pcur->get_rec();
  offsets = rec_get_offsets(rec, index, offsets, ULINT_UNDEFINED,
                            UT_LOCATION_HERE, &heap);

  // TODO(villagesql-performance): Optimize: We could exclude copying column
  // data other than extended columns.
  const dtuple_t *row_entry =
      row_build(ROW_COPY_DATA, index, rec, offsets, nullptr, nullptr, nullptr,
                nullptr, heap);
  mtr_commit(&mtr);

  dberr_t error =
      purge_impl(table, nullptr, nullptr, row_entry, pcur, heap, offsets,
                 /*check_index_entries=*/true, restore_cbk);
  if (heap != nullptr) {
    mem_heap_free(heap);
  }
  return error;
}

dberr_t Custom_column::rollback_inserted(const dict_table_t *table,
                                         const dtuple_t *row_entry,
                                         btr_pcur_t *pcur, trx_id_t trx_id) {
  if (!table->has_extended_storage) {
    return DB_SUCCESS;
  }
  mem_heap_t *heap = nullptr;
  ulint *offsets = nullptr;

  const dict_index_t *index = table->first_index();
  ut_a(index->is_clustered());

  // Offsets up to the transaction ID field are enough to read it.
  const ulint cbk_n_fields = index->get_sys_col_pos(DATA_TRX_ID) + 1;
  ulint cbk_offsets_buf[REC_OFFS_NORMAL_SIZE];
  rec_offs_init(cbk_offsets_buf);

  // Restores the cursor and checks that the record still belongs to the
  // transaction that is rolled back.
  const Purge_restore_cbk restore_cbk = [&](btr_pcur_t *cbk_pcur,
                                            mtr_t *restore_mtr) {
    if (!cbk_pcur->restore_position(BTR_MODIFY_LEAF, restore_mtr,
                                    UT_LOCATION_HERE)) {
      return false;
    }
    ut_ad(cbk_pcur->m_rel_pos == BTR_PCUR_ON);

    // Allocated only if the buffer is too small.
    mem_heap_t *cbk_heap = nullptr;
    const rec_t *cur_rec = cbk_pcur->get_rec();
    const ulint *cur_offsets =
        rec_get_offsets(cur_rec, index, cbk_offsets_buf, cbk_n_fields,
                        UT_LOCATION_HERE, &cbk_heap);
    const bool matches =
        trx_id == row_get_rec_trx_id(cur_rec, index, cur_offsets);
    if (cbk_heap != nullptr) {
      mem_heap_free(cbk_heap);
    }
    return matches;
  };

  // The row removed here can be a delete marked record that the rolled back
  // transaction reused. The purge of its delete may not have removed the custom
  // index entries yet, so skip the data they refer to, as purge does.
  DBUG_EXECUTE_IF("villagesql_rollback_before_free", {
    const char act[] =
        "now SIGNAL rollback_free_reached WAIT_FOR rollback_free_continue";
    assert(opt_debug_sync_timeout > 0);
    assert(!debug_sync_set_action(current_thd, STRING_WITH_LEN(act)));
  });

  dberr_t error =
      purge_impl(table, nullptr, nullptr, row_entry, pcur, heap, offsets,
                 /*check_index_entries=*/true,
                 trx_id == TRX_ID_MAX ? nullptr : restore_cbk);
  if (heap != nullptr) {
    mem_heap_free(heap);
  }
  return error;
}

dberr_t Custom_column::rollback_updated(const dict_table_t *table, ulint type,
                                        const upd_t *upd, trx_id_t undo_trx_id,
                                        const dtuple_t *undo_row,
                                        const dtuple_t *cur_row,
                                        btr_pcur_t *pcur) {
  if (!table->has_extended_storage) {
    return DB_SUCCESS;
  }
  dberr_t err = DB_SUCCESS;
  mem_heap_t *heap = nullptr;
  ulint *offsets = nullptr;

  if (type == TRX_UNDO_UPD_EXIST_REC) {
    // Free new version(post-update) of extended columns.
    err = purge_impl(table, upd, undo_row, cur_row, pcur, heap, offsets,
                     /*check_index_entries=*/false);

    if (err == DB_SUCCESS) {
      // Remove Delete mark from old version(pre-update) of updated columns.
      err = mark_delete(table, undo_trx_id, upd, undo_row, false);
    }
  } else if (type == TRX_UNDO_DEL_MARK_REC) {
    // Remove Delete mark from all columns.
    err = mark_delete(table, undo_trx_id, nullptr, cur_row, false);

  } else {
    ut_a(type == TRX_UNDO_UPD_DEL_REC);
    // Free new version(post-update) of extended columns.
    err = purge_impl(table, upd, nullptr, cur_row, pcur, heap, offsets,
                     /*check_index_entries=*/false);
  }

  if (heap != nullptr) {
    mem_heap_free(heap);
  }
  return err;
}

dberr_t Custom_column::fetch(const dict_table_t *table, const dict_col_t *col,
                             byte *dest, ulint dest_len, const byte *src,
                             ulint src_len, TrxRef *trx_ref_out,
                             TrxRef *delete_trx_ref_out) {
  ut_a(table->has_extended_storage);
  ut_a(col->stored_by_extn());

  ut_a(src_len == dfield_t::extended_ref_size());
  Custom_column::Ref ref_val = mach_read_from_8(src);

  auto &custom_column = col->custom_column;
  if (!custom_column->storage_ctx()) {
    Report_error(Err_origin::DEFAULT, /*force_log=*/true)
        << "Fetch: Uninitialized custom column store.";
    memset(dest, 0, dest_len);
    return DB_VILLAGESQL_ERROR;
  }
  Custom_column::TrxRef delete_trx_ref = 0;
  Custom_column::TrxRef trx_ref = 0;
  Custom_column::Data col_data{};

  const auto &intf = custom_column->storage_interface();
  ut_ad(intf);

  mtr_t mtr;
  mtr_start(&mtr);

  char error_msg[Custom_column::ERROR_MSG_SIZE] = {};
  bool failed =
      !intf ||
      intf->select(custom_column->storage_ctx_, &mtr, ref_val, &col_data,
                   &trx_ref, &delete_trx_ref, error_msg, sizeof(error_msg));
  error_msg[sizeof(error_msg) - 1] = '\0';
  if (!failed && col_data.length != dest_len) {
    Report_error() << "Fetch: Invalid custom data length: " << col_data.length
                   << ", expected length: " << dest_len;
    failed = true;
  }

  if (failed) {
    mtr_commit(&mtr);
    Report_error() << "Error fetching data from custom column store: "
                   << error_msg;
    log_extended_error("Fetch", table, nullptr, col->ind);

    memset(dest, 0, dest_len);
    return DB_VILLAGESQL_ERROR;
  }
  memcpy(dest, col_data.data, col_data.length);
  if (trx_ref_out != nullptr) {
    *trx_ref_out = trx_ref;
  }
  if (delete_trx_ref_out != nullptr) {
    *delete_trx_ref_out = delete_trx_ref;
  }

  mtr_commit(&mtr);
  return DB_SUCCESS;
}

dberr_t Custom_column::store_mysql_true_varchar(const dict_table_t *table,
                                                const dict_col_t *col,
                                                byte *dest, ulint mysql_col_len,
                                                ulint length_bytes,
                                                const byte *ref_data,
                                                ulint ref_len) {
  ut_a(mysql_col_len >= length_bytes);
  ulint dest_len = mysql_col_len - length_bytes;

  auto data_len = col->custom_column->get_len();
  dest = row_mysql_store_true_var_len(dest, data_len, length_bytes);

  ut_a(dest_len >= ref_len);
  memcpy(dest, ref_data, ref_len);
  dest += ref_len;
  dest_len -= ref_len;

  return fetch(table, col, dest, dest_len, ref_data, ref_len);
}

bool Custom_column::check_empty_ref(const dict_field_t *field, const byte *data,
                                    ulint len, const row_prebuilt_t *prebuilt) {
  dict_col_t *col = (field == nullptr) ? nullptr : field->col;
  if (col == nullptr || !col->stored_by_extn() ||
      len != dfield_t::extended_ref_size() ||
      mach_read_from_8(data) != EMPTY_REF) {
    return false;
  }
  return true;
}

void Custom_column::store_innodb_true_varchar(dfield_t *dfield,
                                              bool row_format_col,
                                              const byte *mysql_data) {
  const dtype_t *dtype = dfield_get_type(dfield);
  ut_ad(dtype->extended_storage);

  ulint lenlen;
  if (row_format_col) {
    lenlen = (dtype->prtype & DATA_LONG_TRUE_VARCHAR) ? 2 : 1;
  } else {
    lenlen = 2;
  }

  ulint col_len = 0;
  const byte *ptr = row_mysql_read_true_varchar(&col_len, mysql_data, lenlen);
  dfield_set_data(dfield, ptr, col_len);
}

uint32_t Custom_column::get_mysql_true_varchar_length(const dict_col_t *col,
                                                      ulint prefix_len) {
  ut_ad(col->custom_column);

  uint32_t len = col->custom_column->get_len();
  if (prefix_len != 0 && prefix_len < len) {
    len = static_cast<uint32_t>(prefix_len);
  }
  // Add MySQL varchar key length prefix.
  return len + 2;
}

dberr_t Custom_column::allocate_fetch(const dict_table_t *table,
                                      const dict_col_t *col, const byte *&data,
                                      ulint &data_len, mem_heap_t *heap) {
  // data_len > extended_ref_size() means the column data was already
  // materialized and no fetch is needed.
  if (!col->stored_by_extn() || data_len > dfield_t::extended_ref_size()) {
    return DB_SUCCESS;
  }
  ut_a(data_len == dfield_t::extended_ref_size());

  ulint new_len = col->custom_column->get_len();
  auto *new_data = static_cast<byte *>(mem_heap_alloc(heap, new_len));

  if (new_data == nullptr) {
    Report_error() << "Fetch: Failed to allocate " << new_len << " bytes";
    log_extended_error("Fetch", table, nullptr, col->ind);
    return DB_VILLAGESQL_ERROR;
  }

  // Copy the extended column data reference
  ut_a(new_len > data_len);
  memcpy(new_data, data, data_len);

  auto ext_data = new_data + data_len;
  auto ext_len = new_len - data_len;

  // Fetch extended column data using the input column reference
  dberr_t err = fetch(table, col, ext_data, ext_len, data, data_len);

  if (err != DB_SUCCESS) {
    return err;
  }
  data = new_data;
  data_len = new_len;

  return DB_SUCCESS;
}

}  // namespace innodb
}  // namespace villagesql
