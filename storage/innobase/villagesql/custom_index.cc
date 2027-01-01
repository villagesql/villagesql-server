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
#include "custom_index.h"

#include <scope_guard.h>
#include <sql_const.h>
#include <atomic>

#include <algorithm>
#include <array>
#include <cstdio>
#include <limits>
#include <memory>
#include <new>
#include <string>
#include <vector>

#include "custom_column.h"
#include "sql/dd/types/index.h"
#include "sql/dd/types/table.h"
#include "sql/field.h"
#include "sql/handler.h"
#include "sql/table.h"
#include "storage/innobase/handler/ha_innodb.h"
#include "storage/innobase/include/btr0pcur.h"
#include "storage/innobase/include/data0data.h"
#include "storage/innobase/include/ddl0impl-buffer.h"
#include "storage/innobase/include/dict0dd.h"
#include "storage/innobase/include/dict0dict.h"
#include "storage/innobase/include/dict0mem.h"
#include "storage/innobase/include/ha_prototypes.h"
#include "storage/innobase/include/lock0lock.h"
#include "storage/innobase/include/log0buf.h"
#include "storage/innobase/include/log0chkp.h"
#include "storage/innobase/include/mach0data.h"
#include "storage/innobase/include/mem0mem.h"
#include "storage/innobase/include/que0que.h"
#include "storage/innobase/include/read0types.h"
#include "storage/innobase/include/rem0cmp.h"
#include "storage/innobase/include/rem0rec.h"
#include "storage/innobase/include/row0mysql.h"
#include "storage/innobase/include/row0purge.h"
#include "storage/innobase/include/row0row.h"
#include "storage/innobase/include/row0sel.h"
#include "storage/innobase/include/row0vers.h"
#include "storage/innobase/include/srv0srv.h"
#include "storage/innobase/include/sync0debug.h"
#include "storage/innobase/include/trx0sys.h"
#include "storage/innobase/include/univ.i"
#include "villagesql/include/error.h"
#include "villagesql/schema/descriptor/index_context.h"
#include "villagesql/schema/descriptor/index_profile_descriptor.h"
#include "villagesql/schema/descriptor/index_type_descriptor.h"
#include "villagesql/schema/descriptor/type_context.h"
#include "villagesql/types/util.h"
#include "villagesql/veb/veb_file.h"

namespace villagesql {
namespace innodb {

class Mtr_guard {
 public:
  Mtr_guard() { mtr_start(&m_mtr); }
  ~Mtr_guard() {
    if (m_mtr.is_active()) mtr_commit(&m_mtr);
  }
  Mtr_guard(const Mtr_guard &) = delete;
  Mtr_guard &operator=(const Mtr_guard &) = delete;

  mtr_t *get() { return &m_mtr; }

  // Releases the latches held by the mini-transaction, if still active.
  void commit() {
    if (m_mtr.is_active()) mtr_commit(&m_mtr);
  }

 private:
  mtr_t m_mtr;
};

// Number of primary key columns for the table owning this index. The clustered
// index's unique-prefix length is the primary key column count.
static uint32_t primary_key_columns(const dict_index_t *index) {
  const dict_table_t *table = index->table;
  const dict_index_t *clust = table->first_index();
  return clust->n_uniq;
}

// Upper bound on number of arguments for profile/helper function. Matches
// VEF_INDEX_PROFILE_FN_MAX_ARGS, which villagesql/veb/validate.cc enforces at
// extension registration time.
constexpr uint32_t MAX_PROFILE_FN_ARGS = VEF_INDEX_PROFILE_FN_MAX_ARGS;

static const vef_index_profile_fn_binding_t *find_fn_binding(
    const std::vector<vef_index_profile_fn_binding_t> &bindings,
    uint32_t fn_id) {
  for (const auto &binding : bindings) {
    if (binding.fn_id == fn_id) return &binding;
  }
  return nullptr;
}

static void fill_custom_invalue(const vef_storage_col_data_t &col_data,
                                const TypeContext *tc, vef_invalue_t &v) {
  v.type = VEF_TYPE_CUSTOM;
  v.is_null = col_data.data == nullptr;
  v.bin_value = col_data.data;
  v.bin_len = col_data.length;
  if (tc != nullptr) {
    v.type_params = tc->parameters().abi_params();
  } else {
    v.type_params = vef_type_params_t{};
  }
}

static bool call_vdf(const vef_index_profile_fn_binding_t &binding,
                     const TypeContext *tc, const void *const *args,
                     uint32_t nargs, vef_vdf_result_t *vdf_result) {
  // Only the first nargs entries are set and read. This runs once per
  // distance the index computes, so the unused entries are not cleared.
  std::array<vef_invalue_t, MAX_PROFILE_FN_ARGS> invalues;
  std::array<vef_invalue_t *, MAX_PROFILE_FN_ARGS> invalue_ptrs;
  for (uint32_t i = 0; i < nargs; i++) {
    const auto *col_data = static_cast<const vef_storage_col_data_t *>(args[i]);
    invalues[i] = vef_invalue_t{};
    fill_custom_invalue(*col_data, tc, invalues[i]);
    invalue_ptrs[i] = &invalues[i];
  }

  vef_context_t ctx{};
  ctx.protocol = veb::vef_server_protocol_version;

  vef_vdf_args_t vdf_args{};
  vdf_args.value_count = nargs;
  vdf_args.values = invalue_ptrs.data();

  binding.vdf(&ctx, &vdf_args, vdf_result);
  return vdf_result->type == VEF_RESULT_VALUE;
}

static void call_profile_binding(const dict_index_t *index, uint32_t key_pos,
                                 const vef_index_profile_fn_binding_t &binding,
                                 const void *const *args, uint32_t nargs,
                                 void *result) {
  ut_a(binding.vdf != nullptr);
  ut_a(nargs == binding.signature.param_count);
  ut_a(nargs <= MAX_PROFILE_FN_ARGS);
  // Only REAL is supported below; villagesql/veb/validate.cc rejects
  // extension registrations with any other return type, so this holds for
  // any binding that reached the dictionary cache.
  ut_a(binding.signature.return_type.id == VEF_TYPE_REAL);

  const dict_col_t *col = index->get_field(key_pos)->col;
  ut_a(col->custom_column != nullptr);

  const TypeContext *tc = col->custom_column->type_context();

  // The function writes a message only on failure, so only the first byte
  // is cleared.
  char error_msg[Custom_index::ERROR_MSG_SIZE];
  error_msg[0] = '\0';
  vef_vdf_result_t vdf_result{};
  vdf_result.error_msg = error_msg;

  // binding.protocol is the minimum protocol the binding can be called at, so
  // this server must be new enough to meet it. veb/validate.cc has no
  // equivalent check, but every binding that reaches here came from an
  // extension the server already accepted at load time.
  ut_a(binding.protocol <= veb::vef_server_protocol_version);
  bool ok = call_vdf(binding, tc, args, nargs, &vdf_result);
  if (!ok) {
    error_msg[sizeof(error_msg) - 1] = '\0';
    Report_error() << "Custom index function '" << binding.name
                   << "' failed: " << error_msg;
  }
  *static_cast<double *>(result) = vdf_result.real_value;
}

static void dispatch_profile_call(
    vef_index_ref_t index_ref, uint32_t key_pos, uint32_t fn_id,
    const std::vector<vef_index_profile_fn_binding_t> &(
        IndexProfileDescriptor::*bindings)() const,
    const void *const *args, uint32_t nargs, void *result) {
  const auto *index = static_cast<const dict_index_t *>(index_ref);
  const IndexProfileDescriptor *profile =
      index->custom_index->profile_for_key(key_pos);

  const vef_index_profile_fn_binding_t *binding =
      find_fn_binding((profile->*bindings)(), fn_id);

  call_profile_binding(index, key_pos, *binding, args, nargs, result);
}

static void vef_index_profile_fn_impl(vef_index_ref_t index_ref,
                                      uint32_t key_pos, uint32_t fn_id,
                                      const void *const *args, uint32_t nargs,
                                      void *result) {
  dispatch_profile_call(index_ref, key_pos, fn_id,
                        &IndexProfileDescriptor::functions, args, nargs,
                        result);
}

static void vef_index_helper_fn_impl(vef_index_ref_t index_ref,
                                     uint32_t key_pos, uint32_t fn_id,
                                     const void *const *args, uint32_t nargs,
                                     void *result) {
  dispatch_profile_call(index_ref, key_pos, fn_id,
                        &IndexProfileDescriptor::helpers, args, nargs, result);
}

// Maximum storage length in bytes for the key_pos'th column.
static uint32_t vef_index_max_key_len_impl(vef_index_ref_t index_ref,
                                           uint32_t key_pos, bool is_primary) {
  const auto *index = static_cast<const dict_index_t *>(index_ref);
  const dict_index_t *field_index =
      is_primary ? index->table->first_index() : index;
  ut_a(field_index != nullptr);
  ut_a(is_primary || key_pos < field_index->n_user_defined_cols);
  ut_a(!is_primary || key_pos < field_index->n_uniq);

  const dict_field_t *field = field_index->get_field(key_pos);
  const dict_col_t *col = field->col;

  uint32_t max_size =
      col->custom_column ? col->custom_column->get_len() : col->len;
  if (field->prefix_len != 0 && field->prefix_len < max_size) {
    max_size = field->prefix_len;
  }
  return max_size;
}

// The key_pos'th key column of the index. Column references only address
// columns held in extension-managed column storage; returns nullptr and fills
// error_msg for any other column.
static const dict_col_t *ref_column(const dict_index_t *index, uint32_t key_pos,
                                    char *error_msg, uint32_t error_msg_len) {
  if (key_pos >= index->n_user_defined_cols) {
    ut_ad(false);
    if (error_msg != nullptr && error_msg_len > 0) {
      snprintf(error_msg, error_msg_len,
               "Key position %u is out of range for index %s with %u key "
               "columns",
               key_pos, index->name(),
               static_cast<uint32_t>(index->n_user_defined_cols));
    }
    return nullptr;
  }

  const dict_col_t *col = index->get_field(key_pos)->col;
  if (!col->stored_by_extn()) {
    ut_ad(false);
    if (error_msg != nullptr && error_msg_len > 0) {
      snprintf(error_msg, error_msg_len,
               "Column %s at key position %u of index %s is not in extension "
               "managed column storage",
               index->table->get_col_name(col->ind), key_pos, index->name());
    }
    return nullptr;
  }
  return col;
}

// Reads the value a column reference points to out of the column store into the
// caller's buffer. The extension gets the same layout as any other value of the
// custom type: the reference header followed by the data held by the store.
// Runs its own mini-transaction, so the extension must not call this while
// holding page latches in a mini-transaction of its own.
static bool vef_index_col_ref_to_data_impl(
    vef_index_ref_t index_ref, uint32_t key_pos, vef_storage_col_ref_t col_ref,
    vef_storage_col_data_t *col_data, vef_storage_trx_ref_t *trx_ref,
    vef_storage_trx_ref_t *delete_trx_ref, char *error_msg,
    uint32_t error_msg_len) {
  const auto *index = static_cast<const dict_index_t *>(index_ref);
  const dict_col_t *col = ref_column(index, key_pos, error_msg, error_msg_len);
  if (col == nullptr) return true;

  if (col_ref == Custom_column::EMPTY_REF) {
    if (error_msg != nullptr && error_msg_len > 0) {
      snprintf(error_msg, error_msg_len, "Empty column reference for column %s",
               index->table->get_col_name(col->ind));
    }
    return true;
  }

  constexpr uint32_t ref_size =
      static_cast<uint32_t>(dfield_t::extended_ref_size());
  const uint32_t value_len = col->custom_column->get_len();
  ut_a(value_len > ref_size);

  if (col_data->data == nullptr || col_data->length < value_len) {
    if (error_msg != nullptr && error_msg_len > 0) {
      snprintf(error_msg, error_msg_len,
               "Buffer of %u bytes is too small for column %s, %u bytes needed",
               col_data->length, index->table->get_col_name(col->ind),
               value_len);
    }
    return true;
  }

  auto *value = const_cast<byte *>(col_data->data);
  mach_write_to_8(value, col_ref);

  dberr_t err = Custom_column::fetch(index->table, col, value + ref_size,
                                     value_len - ref_size, value, ref_size,
                                     trx_ref, delete_trx_ref);
  if (err != DB_SUCCESS) {
    if (error_msg != nullptr && error_msg_len > 0) {
      snprintf(error_msg, error_msg_len,
               "Failed to fetch column %s from column storage",
               index->table->get_col_name(col->ind));
    }
    return true;
  }

  col_data->length = value_len;
  return false;
}

static bool vef_index_key_is_desc_impl(vef_index_ref_t index_ref,
                                       uint32_t key_pos) {
  const auto *index = static_cast<const dict_index_t *>(index_ref);
  return !index->get_field(key_pos)->is_ascending;
}

// Extracts the column reference from a stored value of an extension-managed
// column. Every such value carries its reference in the header, so this needs
// no column store lookup.
static bool vef_index_col_data_to_ref_impl(vef_index_ref_t index_ref,
                                           uint32_t key_pos,
                                           vef_storage_col_data_t col_data,
                                           vef_storage_col_ref_t *col_ref,
                                           char *error_msg,
                                           uint32_t error_msg_len) {
  const auto *index = static_cast<const dict_index_t *>(index_ref);
  const dict_col_t *col = ref_column(index, key_pos, error_msg, error_msg_len);
  if (col == nullptr) return true;

  constexpr uint32_t ref_size =
      static_cast<uint32_t>(dfield_t::extended_ref_size());
  if (col_data.data == nullptr || col_data.length < ref_size) {
    if (error_msg != nullptr && error_msg_len > 0) {
      snprintf(error_msg, error_msg_len,
               "Column %s value of %u bytes carries no reference header",
               index->table->get_col_name(col->ind), col_data.length);
    }
    return true;
  }

  *col_ref = mach_read_from_8(col_data.data);

  if (*col_ref == Custom_column::EMPTY_REF) {
    if (error_msg != nullptr && error_msg_len > 0) {
      snprintf(error_msg, error_msg_len,
               "Column %s value is not in column storage yet",
               index->table->get_col_name(col->ind));
    }
    return true;
  }
  return false;
}

// Checks whether the changes of trx_ref (a transaction id) are visible to the
// reading transaction. The extension's vef_readview_ref_t is the reading
// trx_t, from which the InnoDB ReadView and isolation level are derived. The
// index's table name is used for InnoDB's trx id sanity diagnostics.
static bool vef_index_trx_is_visible_impl(vef_index_ref_t index_ref,
                                          vef_readview_ref_t read_view,
                                          vef_storage_trx_ref_t trx_ref) {
  const auto *index = static_cast<const dict_index_t *>(index_ref);
  const auto *reader = static_cast<const trx_t *>(read_view);
  if (reader == nullptr) {
    Report_error(Err_origin::DEFAULT, true)
        << "Extension asked for visibility without a reading transaction.";
    return true;
  }

  const ReadView *view = trx_get_read_view(reader);
  // READ UNCOMMITTED reads the latest version of a record. innodb_read_only
  // mode creates no read views, and every change is visible. A consistent read
  // has a view otherwise.
  ut_ad(view != nullptr || srv_read_only_mode ||
        reader->isolation_level == TRX_ISO_READ_UNCOMMITTED);
  if (reader->isolation_level == TRX_ISO_READ_UNCOMMITTED || view == nullptr) {
    return true;
  }
  return view->changes_visible(static_cast<trx_id_t>(trx_ref),
                               index->table->name);
}

// Checks whether the read-write transaction trx_ref (a transaction id) is
// still active.
static bool vef_index_trx_is_active_impl(vef_index_ref_t,
                                         vef_storage_trx_ref_t trx_ref) {
  if (trx_ref == 0) return false;
  return trx_rw_is_active(static_cast<trx_id_t>(trx_ref), false) != nullptr;
}

// Calls intf.parse to validate the WITH (...) parameters. Allocates the
// options struct on index->heap, writes the parsed result into it, and sets
// *options_out to point to it. No-op (leaves *options_out unchanged) when
// intf.parse is nullptr.
static dberr_t parse_index_options(dict_index_t *index,
                                   const vef_type_index_intf_t &intf,
                                   const void **options_out) {
  if (intf.parse == nullptr) return DB_SUCCESS;
  ut_ad(intf.options_size > 0);

  const auto &params = index->custom_index->index_meta()->parameters();
  const uint32_t param_count = params.count();
  vef_index_param_t *param_arr = nullptr;
  if (param_count > 0) {
    param_arr = static_cast<vef_index_param_t *>(
        mem_heap_alloc(index->heap, param_count * sizeof(vef_index_param_t)));
    const char *const *keys = params.key_data();
    const char *const *vals = params.value_data();
    for (uint32_t i = 0; i < param_count; i++) {
      param_arr[i].key = keys[i];
      param_arr[i].value = vals[i];
    }
  }

  void *parsed = mem_heap_zalloc(index->heap, intf.options_size);
  char error_msg[Custom_index::ERROR_MSG_SIZE] = {};
  if (intf.parse(param_arr, param_count, parsed, error_msg,
                 sizeof(error_msg))) {
    error_msg[sizeof(error_msg) - 1] = '\0';
    Report_error() << "Error parsing custom index options for index "
                   << index->name << ": " << error_msg;
    return DB_VILLAGESQL_ERROR;
  }

  *options_out = parsed;
  return DB_SUCCESS;
}

static dberr_t init_index_ctx(dict_index_t *index) {
  vef_index_ctx_t *ctx = index->custom_index->index_ctx();
  ctx->version = VEF_INDEX_TYPE_INTF_VERSION;
  ctx->index_ref = static_cast<vef_index_ref_t>(index);
  ctx->num_key_columns = index->n_user_defined_cols;
  ctx->num_primary_key_columns = primary_key_columns(index);
  ctx->profile_fn = vef_index_profile_fn_impl;
  ctx->helper_fn = vef_index_helper_fn_impl;
  ctx->key_len_fn = vef_index_max_key_len_impl;
  ctx->trx_is_visible_fn = vef_index_trx_is_visible_impl;
  ctx->trx_is_active_fn = vef_index_trx_is_active_impl;
  ctx->key_is_desc_fn = vef_index_key_is_desc_impl;
  ctx->options = nullptr;
  ctx->is_unique = dict_index_is_unique(index) ? 1 : 0;

  const auto &intf = index->custom_index->interface();
  if ((intf.storage_props & VEF_INDEX_STORAGE_HAS_COLUMN_REF) != 0 ||
      (intf.storage_props & VEF_INDEX_STORAGE_REF_LOOKUP) != 0) {
    // Map the index key to the primary key and index record reference.
    index->set_mapping_btree();
  }

  if ((intf.storage_props & VEF_INDEX_STORAGE_HAS_COLUMN_REF) != 0) {
    // Column references uniquely identify the index entry. Mark the mapping
    // B-tree as unique.
    ut_ad(index->has_mapping_btree());
    index->type |= DICT_UNIQUE;
    index->n_uniq = index->n_user_defined_cols;
  }

  // Column reference conversion is only meaningful for an index type that
  // stores column references in its entries.
  if (intf.storage_props & VEF_INDEX_STORAGE_HAS_COLUMN_REF) {
    ctx->col_ref_to_data_fn = vef_index_col_ref_to_data_impl;
    ctx->col_data_to_ref_fn = vef_index_col_data_to_ref_impl;
  } else {
    ctx->col_ref_to_data_fn = nullptr;
    ctx->col_data_to_ref_fn = nullptr;
  }

  return parse_index_options(index, intf, &ctx->options);
}

bool Custom_index::is_custom(const dict_index_t *index) {
  return index != nullptr && index->custom_index != nullptr;
}

bool Custom_index::check_root(const dict_index_t *index) {
  // Without a context (at recovery) the storage properties are not known.
  if (!is_custom(index) || dict_table_is_discarded(index->table)) return true;
  // An index opened from the data dictionary is added to the cache before its
  // root page is read, so this is checked only once the root page is set.
  return (index->page != FIL_NULL) == index->has_mapping_btree();
}

ulint Custom_index::num_fields_to_compare(const dict_index_t *index,
                                          ulint n_fields) {
  if (!is_custom(index) || !index->has_mapping_btree()) return n_fields;
  return dict_index_get_n_unique(index);
}

bool Custom_index::is_knn(const dict_index_t *index) {
  if (!is_custom(index)) return false;
  const Custom_index *custom_index = index->custom_index;
  return (flags(custom_index->index_meta().get()) & HA_SUPPORT_KNN) != 0;
}

bool Custom_index::needs_clustered_access(const dict_index_t *index,
                                          const row_prebuilt_t *prebuilt) {
  if (!is_custom(index)) return false;
  // A locking read must lock the clustered index record, as a custom index
  // entry cannot be locked.
  return prebuilt->select_lock_type != LOCK_NONE;
}

const vef_type_index_intf_t &Custom_index::interface() const {
  return index_meta()->descriptor()->intf();
}

bool Custom_index::needs_mapping_key(const dict_index_t *index) {
  return n_extra_fields(index) > 0;
}

uint32_t Custom_index::n_extra_fields(const dict_index_t *index) {
  if (index == nullptr) return 0;

  if (index->custom_index == nullptr) {
    // Recovery: the context is not loaded yet. Reserve the maximum;
    // load_all() trims the surplus.
    return index->is_custom_index ? MAX_EXTRA_FIELDS : 0;
  }
  const vef_type_index_intf_t &intf = index->custom_index->interface();
  return (intf.storage_props & VEF_INDEX_STORAGE_REF_LOOKUP) ? 1 : 0;
}

bool Custom_index::is_extra_field(const dict_index_t *index, ulint pos) {
  const ulint n_fields = dict_index_get_n_fields(index);
  if (pos >= n_fields) return false;

  const ulint n_extra = n_extra_fields(index);
  if (n_extra == 0 || pos + n_extra < n_fields) return false;

  // Extra fields are appended after all other fields of the index.
  ut_ad(index->has_mapping_btree());
  return true;
}

bool Custom_index::set_extra_field(const dict_index_t *index, ulint pos,
                                   dfield_t *dfield, mem_heap_t *heap) {
  if (!is_extra_field(index, pos)) return false;

  dfield->reset();
  index->get_field(pos)->col->copy_type(dfield_get_type(dfield));

  byte *data = static_cast<byte *>(mem_heap_zalloc(heap, sizeof(KeyRef)));
  dfield_set_data(dfield, data, sizeof(KeyRef));

  return true;
}

void Custom_index::add_extra_fields(dict_index_t *new_index,
                                    const dict_index_t *index) {
  const uint32_t n_extra = n_extra_fields(index);
  ut_a(n_extra <= MAX_EXTRA_FIELDS);
  for (uint32_t i = 0; i < n_extra; i++) {
    const std::string name = "INDEX_KEY_REF_" + std::to_string(i + 1);
    new_index->add_field(mem_heap_strdup(new_index->heap, name.c_str()), 0,
                         true);
    dict_field_t *field = new_index->get_field(new_index->n_def - 1);
    field->fixed_len = sizeof(vef_storage_col_ref_t);

    dict_col_t *col = static_cast<dict_col_t *>(
        mem_heap_alloc(new_index->heap, sizeof(dict_col_t)));
    dict_mem_fill_column_struct(col, 0, DATA_INT, DATA_NOT_NULL | DATA_UNSIGNED,
                                sizeof(vef_storage_col_ref_t), true,
                                UINT32_UNDEFINED, UINT8_UNDEFINED,
                                UINT8_UNDEFINED);
    field->col = col;
  }
}

ulong Custom_index::flags(const IndexContext *meta) {
  ut_a(meta != nullptr);
  const vef_index_cap_t caps = meta->descriptor()->intf().capabilities;

  // TODO(villagesql-indexing):
  // 1. Custom index support:
  //    A. Predicate push down: HA_DO_INDEX_COND_PUSHDOWN
  //    B. For part key search: HA_ONLY_WHOLE_INDEX
  //    C. For storing NULL: HA_TABLE_SCAN_ON_NULL
  //    D. For row ID ordered scan: HA_KEY_SCAN_NOT_ROR
  //    E. For covered scan: HA_KEYREAD_ONLY
  ulong flags = HA_READ_NEXT | HA_ONLY_WHOLE_INDEX | HA_TABLE_SCAN_ON_NULL |
                HA_KEY_SCAN_NOT_ROR;

  // TODO(villagesql-indexing): Advertise HA_READ_RANGE and HA_READ_ORDER for
  // VEF_INDEX_CAP_RANGE_SCAN and VEF_INDEX_CAP_ORDER_BY once row_search
  // supports range matches and end range conditions.
  if (caps & VEF_INDEX_CAP_REVERSE_SCAN) flags |= HA_READ_PREV;
  if (caps & VEF_INDEX_CAP_KNN) flags |= HA_SUPPORT_KNN;

  return flags;
}

dberr_t Custom_index::attach(dict_index_t *index, const IndexContext *meta,
                             const dd::Index *dd_index) {
  if (meta == nullptr) {
    // Recovery: identify a custom index by its storage reference in DD.
    const char *store_key = dd_index_key_strings[DD_INDEX_EXTENDED_STORAGE_REF];
    index->is_custom_index =
        dd_index != nullptr && dd_index->se_private_data().exists(store_key);
    return DB_SUCCESS;
  }

  auto ic = AcquireIndexContextClientManaged(meta);
  if (ic == nullptr) {
    Report_error(Err_origin::DEFAULT, true)
        << "Failed to acquire custom index context for index " << index->name;
    return DB_VILLAGESQL_ERROR;
  }

  // mem_heap_alloc guarantees UNIV_MEM_ALIGNMENT-byte alignment; ensure that is
  // enough for placement-new of Custom_index.
  static_assert(alignof(Custom_index) <= UNIV_MEM_ALIGNMENT,
                "Custom_index over-aligned for mem_heap_alloc");
  void *mem = mem_heap_alloc(index->heap, sizeof(Custom_index));
  index->custom_index = new (mem) Custom_index(std::move(ic));
  // AHI (Adaptive Hash Index) is tightly coupled to B-tree. Custom index types
  // do not currently support AHI.
  index->disable_ahi = true;
  index->is_custom_index = true;

  if (dd_index == nullptr) return DB_SUCCESS;

  const char *store_key = dd_index_key_strings[DD_INDEX_EXTENDED_STORAGE_REF];
  if (!dd_index->se_private_data().exists(store_key)) {
    return DB_SUCCESS;
  }

  StorageRef storage_ref;
  dd_index->se_private_data().get(store_key, &storage_ref);

  index->custom_index->set_storage_ref(storage_ref);
  return DB_SUCCESS;
}

// Name of the key_pos'th field of the index, for error messages. The field is
// already added to the index when its profile is added.
static std::string key_column_name(const dict_index_t *index,
                                   uint32_t key_pos) {
  if (key_pos >= index->n_def) return "<unknown>";
  return index->get_field(key_pos)->name();
}

dberr_t Custom_index::add_profile(dict_index_t *index,
                                  const IndexProfileDescriptor *profile,
                                  uint32_t key_pos) {
  if (profile == nullptr || !is_custom(index)) return DB_SUCCESS;

  auto ipd = AcquireIndexProfileDescriptorClientManaged(profile);
  if (ipd == nullptr) {
    Report_error(Err_origin::DEFAULT, true)
        << "Failed to acquire custom index profile for index " << index->name
        << ", key column `" << key_column_name(index, key_pos) << "`";
    return DB_VILLAGESQL_ERROR;
  }

  Custom_index *custom_index = index->custom_index;
  ut_ad(key_pos == custom_index->key_profiles_.size());
  if (key_pos != custom_index->key_profiles_.size()) {
    Report_error(Err_origin::DEFAULT, true)
        << "Out-of-order custom index profile for index " << index->name
        << ", key column `" << key_column_name(index, key_pos)
        << "` at key position " << key_pos << ", expected "
        << custom_index->key_profiles_.size();
    return DB_VILLAGESQL_ERROR;
  }
  custom_index->key_profiles_.push_back(std::move(ipd));

  return DB_SUCCESS;
}

// Returns the number of trailing extra fields. These fields are not part
// of the table's column definitions.
static uint32_t trailing_extra_fields(const dict_index_t *index) {
  const dict_table_t *table = index->table;
  uint32_t n = 0;
  while (n < index->n_def) {
    const dict_col_t *col = index->get_field(index->n_def - 1 - n)->col;
    if (col->is_virtual() || &table->cols[col->ind] == col) break;
    n++;
  }
  return n;
}

// Removes trailing extra fields reserved at index creation but not needed
// by the actual index type.
static void trim_extra_fields(dict_index_t *index) {
  const uint32_t built = trailing_extra_fields(index);
  const uint32_t actual = Custom_index::n_extra_fields(index);
  // Missing fields cannot be added to an already built index.
  ut_a(actual <= built);
  const uint32_t surplus = built - actual;
  if (surplus == 0) return;

  ut_a(index->n_def >= surplus);
  index->n_def -= surplus;

  ut_a(index->n_fields >= surplus);
  index->n_fields -= surplus;

  ut_a(index->n_total_fields >= surplus);
  index->n_total_fields -= surplus;
}

dberr_t Custom_index::load(dict_index_t *new_index,
                           const dict_index_t *old_index) {
  if (!is_custom(old_index)) {
    // Opened without a custom index context (recovery, or a table opened only
    // to drop it): attach() set just the flag. Carry it to the cached index.
    new_index->is_custom_index = old_index->is_custom_index;
    return DB_SUCCESS;
  }
  Custom_index *old_custom_index = old_index->custom_index;

  dberr_t err =
      attach(new_index, old_custom_index->index_meta().get(), nullptr);
  if (err != DB_SUCCESS) return err;

  // The index is expected to be built with the exact number of extra fields.
  ut_ad(trailing_extra_fields(new_index) == n_extra_fields(new_index));
  trim_extra_fields(new_index);

  const auto &key_profiles = old_index->custom_index->key_profiles_;
  for (uint32_t i = 0; i < key_profiles.size(); i++) {
    dberr_t perr = add_profile(new_index, key_profiles[i].get(), i);
    if (perr != DB_SUCCESS) return perr;
  }

  dberr_t init_err = init_index_ctx(new_index);
  if (init_err != DB_SUCCESS) return init_err;

  Custom_index *custom_index = new_index->custom_index;

  // We proceed to load only if we have a storage reference from DD. It
  // means the index was already created and needs to be loaded.
  if (!custom_index->copy_storage_ref(old_custom_index)) return DB_SUCCESS;

  return load_storage(new_index);
}

dberr_t Custom_index::load_storage(dict_index_t *new_index) {
  Custom_index *custom_index = new_index->custom_index;

  auto arena_alloc = [](vef_storage_arena_t *actx, uint32_t sz) -> void * {
    return mem_heap_zalloc(reinterpret_cast<mem_heap_t *>(actx), sz);
  };

  const auto &intf = custom_index->interface();
  StorageCtx *storage = nullptr;
  char error_msg[ERROR_MSG_SIZE] = {};

  bool failed =
      intf.load(custom_index->index_ctx(), custom_index->storage_ref(),
                reinterpret_cast<vef_storage_arena_t *>(new_index->heap),
                arena_alloc, &storage, error_msg, sizeof(error_msg));

  // No dict_sys->size adjustment here: the index is not yet in the dictionary
  // cache, so dict_index_add_to_cache() will account for the heap growth.

  error_msg[sizeof(error_msg) - 1] = '\0';
  if (failed) {
    Report_error(Err_origin::BACKGROUND)
        << "Error loading custom index storage: " << error_msg;
    return DB_VILLAGESQL_ERROR;
  }
  storage->ref = custom_index->storage_ref();
  custom_index->set_storage_ctx(storage);
  return DB_SUCCESS;
}

// Recomputes fixed_len of custom column fields, as dict_index_add_col() does.
static void fix_index_fields(dict_index_t *index) {
  const dict_table_t *table = index->table;
  for (uint i = 0; i < index->n_def; i++) {
    dict_field_t *field = index->get_field(i);
    if (field->col->custom_column == nullptr) continue;

    field->fixed_len = static_cast<unsigned int>(
        field->col->get_fixed_size(dict_table_is_comp(table)));

    if (field->prefix_len && field->fixed_len > field->prefix_len) {
      field->fixed_len = (unsigned int)field->prefix_len;
    }

    if (field->fixed_len > DICT_MAX_FIXED_COL_LEN) {
      field->fixed_len = 0;
    }
  }
}

void Custom_index::load_all(dict_table_t *table, const dd::Table *dd_table,
                            const TABLE_SHARE *ts) {
  fix_index_fields(table->first_index());

  // Same key_info[] to DD index mapping as dd_fill_dict_index().
  const uint dd_offset = (ts->primary_key == MAX_KEY) ? 1 : 0;
  for (uint k = 0; k < ts->keys; k++) {
    const KEY *key = &ts->key_info[k];
    if (key->custom_index_context == nullptr) continue;

    const dd::Index *dd_index = dd_table->indexes()[k + dd_offset];
    dict_index_t *index = const_cast<dict_index_t *>(
        dd_find_index(table, const_cast<dd::Index *>(dd_index)));
    if (index == nullptr || is_custom(index)) continue;

    auto old_size = mem_heap_get_size(index->heap);

    fix_index_fields(index);
    dberr_t err = attach(index, key->custom_index_context, dd_index);
    if (err == DB_SUCCESS) trim_extra_fields(index);
    for (uint i = 0; err == DB_SUCCESS && i < key->user_defined_key_parts;
         i++) {
      err = add_profile(index, key->key_part[i].custom_index_profile, i);
    }
    if (err == DB_SUCCESS) err = init_index_ctx(index);
    // Load only if the index storage was already created.
    if (err == DB_SUCCESS && index->custom_index->storage_ref_initialized_) {
      err = load_storage(index);
    }

    // Heap grew after the index was added to the dictionary cache.
    auto new_size = mem_heap_get_size(index->heap);
    dict_sys_mutex_enter();
    dict_sys->size += new_size - old_size;
    dict_sys_mutex_exit();

    if (err != DB_SUCCESS) {
      LogVSQL(WARNING_LEVEL,
              "Cannot load custom index '%s' for table '%s' during recovery",
              index->name(), table->name.m_name);
    }
  }
}

bool Custom_index::check_for_ddl(const TABLE *table, bool compressed) {
  // Checks whether the key part references a column stored in a column store.
  auto has_extended = [table](const KEY_PART_INFO &key_part) {
    const Field *field = table->field[key_part.field->field_index()];
    const TypeContext *tc = field->get_type_context();
    return !field->is_virtual_gcol() && tc != nullptr && tc->storage_intf();
  };

  for (uint k = 0; k < table->s->keys; k++) {
    const KEY *key = &table->key_info[k];
    const IndexContext *context = key->custom_index_context;
    const KEY_PART_INFO *begin = key->key_part;
    const KEY_PART_INFO *end = begin + key->user_defined_key_parts;

    if (context == nullptr) {
      // TODO(villagesql-indexing): Support other indexes on column storage.
      if (std::any_of(begin, end, has_extended)) {
        villagesql_error(
            "Custom index: Indexing for types with column store is supported "
            "only with custom index.",
            MYF(0));
        return true;
      }
      continue;
    }
    // TODO(villagesql-indexing): Support custom indexes on partitioned tables.
    if (table->part_info != nullptr) {
      villagesql_error("Custom index: Not supported on partitioned tables",
                       MYF(0));
      return true;
    }
    if (compressed) {
      villagesql_error(
          "Custom index: ROW_FORMAT=COMPRESSED is not supported for index "
          "'%s'.",
          MYF(0), key->name);
      return true;
    }
    if ((context->descriptor()->intf().storage_props &
         VEF_INDEX_STORAGE_HAS_COLUMN_REF) == 0) {
      continue;
    }
    const KEY_PART_INFO *inline_part =
        std::find_if_not(begin, end, has_extended);
    if (inline_part != end) {
      villagesql_error(
          "Custom index: Index `%s` requires column store for key column "
          "`%s`",
          MYF(0), key->name,
          table->field[inline_part->field->field_index()]->field_name);
      return true;
    }
  }
  return false;
}

// Rows inserted by index builds with custom_index_build_insert_fail set.
IF_DEBUG(static std::atomic<int> n_build_rows{0};)

dberr_t Custom_index::create(dict_index_t *index, trx_id_t trx_id) {
  ut_a(is_custom(index));
  IF_DEBUG(n_build_rows = 0;)

  index->page = FIL_NULL;
  index->trx_id = trx_id;

  // Custom index must already have been initialized by ::load
  ut_ad(index->custom_index->index_ctx());

  auto arena_alloc = [](vef_storage_arena_t *actx, uint32_t sz) -> void * {
    return mem_heap_zalloc(reinterpret_cast<mem_heap_t *>(actx), sz);
  };

  const auto &intf = index->custom_index->interface();
  StorageCtx *storage = nullptr;
  char error_msg[ERROR_MSG_SIZE] = {};
  auto old_size = mem_heap_get_size(index->heap);

  bool failed =
      intf.create(index->custom_index->index_ctx(),
                  static_cast<vef_storage_space_ref_t>(index->space),
                  static_cast<vef_storage_trx_ref_t>(trx_id),
                  reinterpret_cast<vef_storage_arena_t *>(index->heap),
                  arena_alloc, &storage, error_msg, sizeof(error_msg));

  // dict_sys->size tracks the total memory occupied by dictionary heaps.
  auto new_size = mem_heap_get_size(index->heap);
  ut_a(new_size >= old_size);
  ut_ad(!dict_sys_mutex_own());
  dict_sys_mutex_enter();
  dict_sys->size += new_size - old_size;
  dict_sys_mutex_exit();

  if (failed) {
    error_msg[sizeof(error_msg) - 1] = '\0';
    Report_error() << "Error creating custom index storage: " << error_msg;
    return DB_VILLAGESQL_ERROR;
  }
  index->custom_index->set_storage_ctx(storage);
  return DB_SUCCESS;
}

dberr_t Custom_index::drop(dict_index_t *index, trx_id_t trx_id) {
  ut_a(is_custom(index));

  Custom_index *custom_index = index->custom_index;
  const auto &intf = custom_index->interface();
  char error_msg[ERROR_MSG_SIZE] = {};

  // Errors are ignored here, so they must not be raised to the client.
  Background_guard background;
  // TODO(villagesql-indexing): Return errors once drop no longer releases the
  // storage context.

  // An earlier drop that was rolled back leaves the context empty.
  if (!custom_index->storage_ctx()) {
    Report_error() << "Drop: Uninitialized custom index storage";
    return DB_SUCCESS;
  }

  bool failed = intf.drop(
      custom_index->index_ctx(), custom_index->storage_ctx(),
      static_cast<vef_storage_trx_ref_t>(trx_id), error_msg, sizeof(error_msg));
  custom_index->set_storage_ctx(nullptr);

  if (failed) {
    error_msg[sizeof(error_msg) - 1] = '\0';
    Report_error() << "Error dropping custom index storage: " << error_msg;
  }
  return DB_SUCCESS;
}

// Extracts a key column's data for the extension.
static vef_storage_col_data_t to_col_data(const dfield_t *field) {
  if (dfield_is_null(field)) {
    return {nullptr, 0};
  }
  // Pass ref_length=false to use total length for extended storage columns
  // while setting data length for index entries.
  return {static_cast<const unsigned char *>(dfield_get_data(field)),
          static_cast<uint32_t>(dfield_get_len(field, false))};
}

// Extracts the key and primary key columns of an index entry for the
// extension. Sets *is_key_null to true if all the key columns are NULL, and
// *has_empty_ref to true if any key column is an extended column with an empty
// column reference.
static void get_entry_columns(
    const dict_index_t *index, const dtuple_t *entry,
    std::array<vef_storage_col_data_t, MAX_REF_PARTS> &key_columns,
    std::array<vef_storage_col_data_t, MAX_REF_PARTS> &pkey_columns,
    bool *is_key_null, bool *has_empty_ref) {
  Custom_index *custom_index = index->custom_index;
  const auto &intf = custom_index->interface();
  const vef_index_ctx_t *index_ctx = custom_index->index_ctx();
  uint32_t num_key_columns = index_ctx->num_key_columns;
  uint32_t num_pk_columns = index_ctx->num_primary_key_columns;
  // Both are bounded by MAX_REF_PARTS: num_key_columns is the user-defined
  // key part count, and num_pk_columns is the clustered index's n_uniq
  // (either the primary key's part count, or 1 for the hidden DB_ROW_ID).
  ut_a(num_key_columns <= MAX_REF_PARTS);
  ut_a(num_pk_columns <= MAX_REF_PARTS);

  // entry holds the num_key_columns user-defined key columns at positions
  // [0, num_key_columns), followed by whichever PK columns dict_index_build_
  // internal_non_clust() didn't already find there (a PK column already
  // present among the key columns is not duplicated). So entry->n_fields is
  // between num_key_columns (all PK columns overlap) and num_key_columns +
  // num_pk_columns (no overlap).
  ut_a(entry->n_fields >= num_key_columns);
  ut_a(entry->n_fields <=
       num_key_columns + num_pk_columns + Custom_index::MAX_EXTRA_FIELDS);

  const dict_index_t *clust_index = index->table->first_index();
  ut_a(clust_index != nullptr);

  if (intf.storage_props & VEF_INDEX_STORAGE_HAS_ROW_REF) {
    // A PK column may already be one of the key columns above; find its actual
    // position in entry the same way row_build_row_ref() does for ordinary
    // secondary indexes.
    for (uint32_t i = 0; i < num_pk_columns; i++) {
      ulint pos = dict_index_get_nth_field_pos(index, clust_index, i);
      ut_a(pos != ULINT_UNDEFINED);
      pkey_columns[i] = to_col_data(dtuple_get_nth_field(entry, pos));
    }
  } else {
    ut_ad(intf.storage_props & VEF_INDEX_STORAGE_HAS_COLUMN_REF);
  }

  *is_key_null = true;
  *has_empty_ref = false;
  for (uint32_t i = 0; i < num_key_columns; i++) {
    dfield_t *dfield = dtuple_get_nth_field(entry, i);
    key_columns[i] = to_col_data(dfield);
    if (dfield_is_null(dfield)) {
      continue;
    }
    *is_key_null = false;
    // An extended column whose value was never stored has an empty reference.
    if (dfield->is_extended() &&
        dfield->get_extended_ref() == Custom_column::EMPTY_REF) {
      *has_empty_ref = true;
    }
  }
}

dberr_t Custom_index::insert(dict_index_t *index, trx_id_t trx_id,
                             const dtuple_t *entry, bool dup_chk_only,
                             bool *skip_index) {
  *skip_index = !index->has_mapping_btree();

  // Custom indexes are not supported on intrinsic tables, and dup_chk_only is
  // only used for intrinsic tables because they cannot be rolled back.
  ut_ad(!dup_chk_only);

  Custom_index *custom_index = index->custom_index;
  const auto &intf = custom_index->interface();
  auto *storage_ctx = custom_index->storage_ctx();

  if (!storage_ctx) {
    Report_error(Err_origin::DEFAULT, true)
        << "Custom index storage context is not initialized.";
    return DB_VILLAGESQL_ERROR;
  }

  vef_index_ctx_t *index_ctx = custom_index->index_ctx();

  std::array<vef_storage_col_data_t, MAX_REF_PARTS> key_columns;
  std::array<vef_storage_col_data_t, MAX_REF_PARTS> pkey_columns{};
  bool is_key_null = false;
  bool has_empty_ref = false;
  get_entry_columns(index, entry, key_columns, pkey_columns, &is_key_null,
                    &has_empty_ref);
  ut_ad(!has_empty_ref);

  // NULL keys are not inserted into the custom index, or into the mapping
  // B-tree when the index needs one. For example, an HNSW index neither indexes
  // nor returns NULL values.
  if (has_empty_ref || (is_key_null && index->has_mapping_btree())) {
    *skip_index = true;
    return DB_SUCCESS;
  }

  KeyRef key_ref{};
  char error_msg[ERROR_MSG_SIZE] = {};

  bool failed = intf.insert(index_ctx, storage_ctx,
                            static_cast<vef_storage_trx_ref_t>(trx_id),
                            key_columns.data(), pkey_columns.data(), &key_ref,
                            error_msg, sizeof(error_msg));

  error_msg[sizeof(error_msg) - 1] = '\0';
  if (failed) {
    Report_error() << "Error inserting into custom index storage: "
                   << error_msg;
    return DB_VILLAGESQL_ERROR;
  }

  // Crash with the extension entry durable but no mapping B-tree record.
  DBUG_EXECUTE_IF("villagesql_crash_after_custom_index_insert", {
    log_buffer_flush_to_disk();
    DBUG_SUICIDE();
  });

  // TODO(villagesql-indexing): Make the custom index insert and mapping B-tree
  // insert atomic. A crash between them would leave a stale entry in the
  // custom index.
  const uint32_t n_extra = n_extra_fields(index);
  if (n_extra > 0) {
    ut_a(entry->n_fields > n_extra);
    uint32_t key_ref_pos = entry->n_fields - n_extra;
    dfield_t *key_ref_field = dtuple_get_nth_field(entry, key_ref_pos);

    ut_a(!dfield_is_null(key_ref_field));
    ut_a(dfield_get_len(key_ref_field) == sizeof(KeyRef));
    mach_write_to_8(static_cast<byte *>(dfield_get_data(key_ref_field)),
                    key_ref);
  }
  return DB_SUCCESS;
}

dberr_t Custom_index::log_free_check(
    const std::function<dberr_t()> &release_latches) {
  IF_DEBUG(bool force_log_free_check{};)

  IF_ENABLED("ddl_instrument_log_check_flush", force_log_free_check = true;)

  if (log_free_check_is_required() IF_DEBUG(|| force_log_free_check)) {
    const dberr_t err = release_latches();
    if (err != DB_SUCCESS) return err;

    ::log_free_check();
  }
  return DB_SUCCESS;
}

bool Custom_index::supports_online(Alter_inplace_info *ha_alter_info,
                                   const dict_table_t *table) {
  // TODO(villagesql-indexing): Enable online DDL for custom index.
  bool custom = false;

  for (const dict_index_t *index = table->first_index();
       !custom && index != nullptr; index = index->next()) {
    custom = is_custom(index);
  }

  for (uint i = 0; !custom && i < ha_alter_info->index_add_count; i++) {
    const KEY *key =
        &ha_alter_info->key_info_buffer[ha_alter_info->index_add_buffer[i]];
    custom = key->custom_index_context != nullptr;
  }

  if (!custom) return true;

  ha_alter_info->unsupported_reason =
      "Online DDL is not supported with custom index";
  return false;
}

dberr_t Custom_index::insert_for_build(dict_index_t *index, trx_id_t trx_id,
                                       ddl::Key_sort_buffer *key_buffer,
                                       ulint n_fields, mem_heap_t *conv_heap,
                                       bool *skip_index) {
  ut_ad(trx_id != 0);

  dtuple_t entry{};
  entry.n_fields = n_fields;
  entry.n_fields_cmp = n_fields;
  entry.fields = key_buffer->m_dtuples.back();

  const uint32_t num_key_columns =
      index->custom_index->index_ctx()->num_key_columns;
  ut_a(num_key_columns <= MAX_REF_PARTS);

  // An extended storage key column holds only its reference in the row. Fetch
  // the value from the column store for the insert, to give the extension the
  // same entry as a DML insert.
  mem_heap_t *heap = nullptr;
  std::array<std::pair<const byte *, ulint>, MAX_REF_PARTS> saved{};
  dberr_t err = DB_SUCCESS;

  for (uint32_t i = 0; i < num_key_columns && err == DB_SUCCESS; i++) {
    dfield_t *field = dtuple_get_nth_field(&entry, i);
    if (!field->is_extended() || dfield_is_null(field)) continue;

    if (heap == nullptr) heap = mem_heap_create(1024, UT_LOCATION_HERE);

    const byte *data = static_cast<const byte *>(dfield_get_data(field));
    ulint len = dfield_get_len(field, false);
    saved[i] = {data, len};

    err = Custom_column::allocate_fetch(index->table, index->get_field(i)->col,
                                        data, len, heap);
    if (err == DB_SUCCESS) dfield_set_data(field, data, len);
  }

  // Fail the third row inserted while the debug point is set.
  IF_ENABLED(
      "custom_index_build_insert_fail",
      if (err == DB_SUCCESS && ++n_build_rows == 3) {
        err = DB_VILLAGESQL_ERROR;
      });

  if (err == DB_SUCCESS) {
    err = insert(index, trx_id, &entry, false, skip_index);
  }

  // Restore the references, as the entry is added to the key buffer as is.
  for (uint32_t i = 0; i < num_key_columns; i++) {
    if (saved[i].first != nullptr) {
      dfield_set_data(dtuple_get_nth_field(&entry, i), saved[i].first,
                      saved[i].second);
    }
  }
  if (heap != nullptr) mem_heap_free(heap);

  if (err != DB_SUCCESS || *skip_index) {
    if (key_buffer->empty()) {
      // Release the heap, as the buffer is not going to be flushed.
      key_buffer->clear();
    } else {
      key_buffer->pop_unfinished_tuple();
    }

    // The caller empties it only for a row that is added to the key buffer.
    if (conv_heap != nullptr) {
      mem_heap_empty(conv_heap);
    }
  }
  return err;
}

// Reads the entry reference, the last field of a mapping B-tree record.
static Custom_index::KeyRef read_key_ref(const dict_index_t *index,
                                         const rec_t *rec,
                                         const ulint *offsets) {
  ulint len;
  const byte *data = rec_get_nth_field(
      index, rec, offsets, dict_index_get_n_fields(index) - 1, &len);
  ut_a(len == sizeof(Custom_index::KeyRef));
  return mach_read_from_8(data);
}

Custom_index::KeyRef Custom_index::get_key_ref(const dict_index_t *index,
                                               const rec_t *rec,
                                               mem_heap_t **heap) {
  if (n_extra_fields(index) == 0) return EMPTY_KEY_REF;

  const ulint *offsets = rec_get_offsets(rec, index, nullptr, ULINT_UNDEFINED,
                                         UT_LOCATION_HERE, heap);
  return read_key_ref(index, rec, offsets);
}

dberr_t Custom_index::mark_delete_pre(dict_index_t *index, trx_id_t trx_id,
                                      const dtuple_t *entry, bool *skip_index) {
  return mark_delete(index, trx_id, entry, EMPTY_KEY_REF, skip_index);
}

dberr_t Custom_index::mark_delete_post(dict_index_t *index, trx_id_t trx_id,
                                       const dtuple_t *entry, KeyRef key_ref) {
  if (!needs_mapping_key(index)) return DB_SUCCESS;

  bool skip_index;
  return mark_delete(index, trx_id, entry, key_ref, &skip_index);
}

dberr_t Custom_index::mark_delete(dict_index_t *index, trx_id_t trx_id,
                                  const dtuple_t *entry, KeyRef key_ref,
                                  bool *skip_index) {
  *skip_index = !index->has_mapping_btree();

  Custom_index *custom_index = index->custom_index;
  const auto &intf = custom_index->interface();
  auto *storage_ctx = custom_index->storage_ctx();

  if (!storage_ctx) {
    Report_error(Err_origin::DEFAULT, true)
        << "Custom index storage context is not initialized.";
    return DB_VILLAGESQL_ERROR;
  }

  std::array<vef_storage_col_data_t, MAX_REF_PARTS> key_columns;
  std::array<vef_storage_col_data_t, MAX_REF_PARTS> pkey_columns{};
  bool is_key_null = false;
  bool has_empty_ref = false;
  get_entry_columns(index, entry, key_columns, pkey_columns, &is_key_null,
                    &has_empty_ref);
  ut_ad(!has_empty_ref);

  // NULL keys are not inserted into the mapping B-tree or the index. If the
  // entry reference is needed, it is only known after the mapping B-tree
  // lookup.
  if (index->has_mapping_btree()) {
    if (has_empty_ref || is_key_null) {
      *skip_index = true;
      return DB_SUCCESS;
    }
    if (needs_mapping_key(index) && key_ref == EMPTY_KEY_REF) {
      return DB_SUCCESS;
    }
  } else if (has_empty_ref) {
    *skip_index = true;
    return DB_SUCCESS;
  }

  char error_msg[ERROR_MSG_SIZE] = {};
  bool failed = intf.mark_delete(
      custom_index->index_ctx(), storage_ctx,
      static_cast<vef_storage_trx_ref_t>(trx_id), &key_ref, key_columns.data(),
      pkey_columns.data(), true, error_msg, sizeof(error_msg));
  if (failed) {
    error_msg[sizeof(error_msg) - 1] = '\0';
    Report_error() << "Error marking custom index entry as deleted: "
                   << error_msg;
    return DB_VILLAGESQL_ERROR;
  }
  return DB_SUCCESS;
}

// Looks up the entry reference of an index entry in the mapping B-tree. The
// record is searched by the key columns only. It is considered found only if
// the primary key fields that follow the key columns are equal to the entry's.
// The caller decides what to do with the delete mark of the record.
// @param[out] found false if the mapping B-tree has no matching record
// @param[out] delete_marked the delete mark of the found record
static void lookup_key_ref(dict_index_t *index, const dtuple_t *entry,
                           Custom_index::KeyRef *key_ref, bool *found,
                           bool *delete_marked) {
  Mtr_guard mtr_guard;
  mtr_t *mtr = mtr_guard.get();

  btr_pcur_t pcur;
  *found = row_search_index_entry(index, entry, BTR_SEARCH_LEAF, &pcur, mtr) ==
           ROW_FOUND;
  if (*found) {
    const rec_t *rec = pcur.get_rec();

    *delete_marked = static_cast<bool>(
        rec_get_deleted_flag(rec, dict_table_is_comp(index->table)));

    mem_heap_t *heap = nullptr;
    const ulint *offsets = rec_get_offsets(rec, index, nullptr, ULINT_UNDEFINED,
                                           UT_LOCATION_HERE, &heap);

    // The record is found by the key columns only. Compare the primary key
    // fields that follow them, excluding the trailing entry reference. A
    // different primary key is expected, but rare, e.g. when purge is
    // retried after a restart and the key column reference now belongs to
    // another row. The key columns are not compared, as they hold the column
    // reference and not the custom column data.
    const ulint n_unique = dict_index_get_n_unique(index);
    const ulint n_end =
        dict_index_get_n_fields(index) - Custom_index::n_extra_fields(index);
    for (ulint i = n_unique; i < n_end; i++) {
      const dict_field_t *field = index->get_field(i);
      const dict_col_t *col = field->col;
      ulint rec_len;
      const byte *rec_data =
          rec_get_nth_field(index, rec, offsets, i, &rec_len);
      const dfield_t *dfield = dtuple_get_nth_field(entry, i);
      if (cmp_data_data(col->mtype, col->prtype, field->is_ascending, rec_data,
                        rec_len,
                        static_cast<const byte *>(dfield_get_data(dfield)),
                        dfield_get_len(dfield), col->custom_column) != 0) {
        ib::info(ER_VILLAGESQL_GENERIC_MESSAGE)
            << "Skipped a custom index entry: the mapping B-tree record in"
            << " index " << index->name << " of table " << index->table->name
            << " has a different primary key, so it belongs to another row."
            << " This can happen when purge is retried after a restart.";
        *found = false;
        break;
      }
    }
    // Only an index with an entry reference stores it in the mapping record.
    if (*found) {
      *key_ref = Custom_index::needs_mapping_key(index)
                     ? read_key_ref(index, rec, offsets)
                     : Custom_index::EMPTY_KEY_REF;
    }
    if (heap != nullptr) mem_heap_free(heap);
  }
  pcur.close();
}

// Returns true if the mapping B-tree has a record for the column reference of
// the first key column.
static bool mapping_has_col_ref(dict_index_t *index, Custom_column::Ref ref) {
  ut_ad(index->has_mapping_btree());

  mem_heap_t *heap = mem_heap_create(256, UT_LOCATION_HERE);
  dtuple_t *tuple = dtuple_create(heap, 1);
  dict_index_copy_types(tuple, index, 1);
  dtuple_set_n_fields_cmp(tuple, 1);

  byte ref_data[sizeof(vef_storage_col_ref_t)];
  static_assert(sizeof(ref_data) == sizeof(ref));
  mach_write_to_8(ref_data, ref);
  dfield_set_data(dtuple_get_nth_field(tuple, 0), ref_data, sizeof(ref_data));

  Mtr_guard mtr_guard;
  mtr_t *mtr = mtr_guard.get();

  btr_pcur_t pcur;
  pcur.open_no_init(index, tuple, PAGE_CUR_LE, BTR_SEARCH_LEAF, 0, mtr,
                    UT_LOCATION_HERE);
  const rec_t *rec = pcur.get_rec();
  const bool found = page_rec_is_user_rec(rec) && pcur.get_low_match() >= 1;
  pcur.close();

  mem_heap_free(heap);
  return found;
}

bool Custom_index::has_pending_entry(const dict_table_t *table,
                                     const dict_col_t *col,
                                     Custom_column::Ref ref) {
  // The mapping B-tree search needs a mutable index; the table is not modified.
  auto *mutable_table = const_cast<dict_table_t *>(table);

  for (dict_index_t *index = mutable_table->first_index()->next();
       index != nullptr; index = index->next()) {
    if (!is_custom(index) || !index->has_mapping_btree()) continue;

    // Skip an uncommitted index.
    // TODO(villagesql-indexing): Also check the online status when online
    // custom index builds are supported.
    if (!index->is_committed()) continue;

    // The mapping record is found by the column reference only if the index
    // stores column references, in its first key column.
    const auto &intf = index->custom_index->interface();
    if ((intf.storage_props & VEF_INDEX_STORAGE_HAS_COLUMN_REF) == 0) continue;
    if (index->get_field(0)->col != col) continue;

    if (mapping_has_col_ref(index, ref)) return true;
  }
  return false;
}

dberr_t Custom_index::purge(dict_index_t *index, purge_node_t *node,
                            const dtuple_t *entry, bool *skip_index) {
  *skip_index = !index->has_mapping_btree();

  // An index that has not been committed is either being built or its build
  // failed. In the latter case, it remains in the cache until it can be dropped
  // after its pages are freed. Such an index has no entries to purge, either
  // in the extension or in the mapping B-tree.
  // TODO(villagesql-indexing): Also check the online status under the index
  // lock, as row_purge_remove_sec_if_poss_leaf does, when online custom index
  // builds are supported.
  if (!index->is_committed()) {
    *skip_index = true;
    return DB_SUCCESS;
  }

  Custom_index *custom_index = index->custom_index;
  const auto &intf = custom_index->interface();
  auto *storage_ctx = custom_index->storage_ctx();

  if (!storage_ctx) {
    uint64_t suppressed = 0;
    if (purge_error_log_allowed(suppressed)) {
      Report_error(Err_origin::BACKGROUND)
          << "Custom index storage context is not initialized."
          << purge_error_suppressed_note(suppressed);
    }
    return DB_VILLAGESQL_ERROR;
  }

  std::array<vef_storage_col_data_t, MAX_REF_PARTS> key_columns;
  std::array<vef_storage_col_data_t, MAX_REF_PARTS> pkey_columns{};
  bool is_key_null = false;
  bool has_empty_ref = false;
  get_entry_columns(index, entry, key_columns, pkey_columns, &is_key_null,
                    &has_empty_ref);
  ut_ad(!has_empty_ref);

  // NULL keys are not inserted into the mapping B-tree or the index.
  if (has_empty_ref || (index->has_mapping_btree() && is_key_null)) {
    *skip_index = true;
    return DB_SUCCESS;
  }

  KeyRef key_ref = EMPTY_KEY_REF;
  if (index->has_mapping_btree()) {
    // No matching mapping record means the entry was already purged, or the
    // record belongs to another entry. Either way the mapping B-tree record
    // must not be purged. No page latch of the mapping B-tree is held after
    // the lookup, as scans latch the extension storage before the mapping
    // B-tree.
    bool found = false;
    bool delete_marked = false;
    lookup_key_ref(index, entry, &key_ref, &found, &delete_marked);
    // A record that is not delete-marked belongs to a newer entry.
    if (found && !delete_marked) found = false;
    if (!found) {
      *skip_index = true;
      return DB_SUCCESS;
    }
  }

  char error_msg[ERROR_MSG_SIZE] = {};
  auto trx_ref = static_cast<vef_storage_trx_ref_t>(node->modifier_trx_id);
  bool failed = intf.purge(custom_index->index_ctx(), storage_ctx, trx_ref,
                           &key_ref, key_columns.data(), pkey_columns.data(),
                           error_msg, sizeof(error_msg));
  if (failed) {
    error_msg[sizeof(error_msg) - 1] = '\0';
    uint64_t suppressed = 0;
    if (purge_error_log_allowed(suppressed)) {
      Report_error(Err_origin::BACKGROUND)
          << "Error purging custom index entry: " << error_msg
          << purge_error_suppressed_note(suppressed);
    }
    return DB_VILLAGESQL_ERROR;
  }
  return DB_SUCCESS;
}

dberr_t Custom_index::rollback_inserted(dict_index_t *index, trx_id_t trx_id,
                                        const dtuple_t *entry,
                                        bool *skip_index) {
  *skip_index = false;
  if (!is_custom(index)) return DB_SUCCESS;

  return rollback(index, trx_id, entry, Rollback_op::REMOVE_INSERTED,
                  skip_index);
}

dberr_t Custom_index::rollback_deleted(dict_index_t *index, trx_id_t trx_id,
                                       const dtuple_t *entry,
                                       bool *skip_index) {
  *skip_index = false;
  if (!is_custom(index)) return DB_SUCCESS;

  return rollback(index, trx_id, entry, Rollback_op::UNMARK_DELETED,
                  skip_index);
}

dberr_t Custom_index::rollback_missing_entry(const dict_index_t *index,
                                             const dtuple_t *entry) {
  if (!is_custom(index)) return DB_SUCCESS;

  Report_error(Err_origin::BACKGROUND)
      << "Mapping B-tree record in index " << index->name << " of table "
      << index->table->name << " was not found on rollback: " << *entry;
  return DB_VILLAGESQL_ERROR;
}

dberr_t Custom_index::rollback(dict_index_t *index, trx_id_t trx_id,
                               const dtuple_t *entry, Rollback_op op,
                               bool *skip_index) {
  *skip_index = false;

  Custom_index *custom_index = index->custom_index;
  const auto &intf = custom_index->interface();
  auto *storage_ctx = custom_index->storage_ctx();

  if (!storage_ctx) {
    Report_error(Err_origin::BACKGROUND)
        << "Custom index storage context is not initialized.";
    return DB_VILLAGESQL_ERROR;
  }

  std::array<vef_storage_col_data_t, MAX_REF_PARTS> key_columns;
  std::array<vef_storage_col_data_t, MAX_REF_PARTS> pkey_columns{};
  bool is_key_null = false;
  bool has_empty_ref = false;
  get_entry_columns(index, entry, key_columns, pkey_columns, &is_key_null,
                    &has_empty_ref);
  ut_ad(!has_empty_ref || op == Rollback_op::REMOVE_INSERTED);

  // NULL keys are not inserted into the mapping B-tree or the index.
  if (has_empty_ref || (index->has_mapping_btree() && is_key_null)) {
    *skip_index = true;
    return DB_SUCCESS;
  }

  KeyRef key_ref = EMPTY_KEY_REF;
  if (index->has_mapping_btree()) {
    bool found = false;
    bool delete_marked = false;
    lookup_key_ref(index, entry, &key_ref, &found, &delete_marked);
    // A removed insert must not match a delete-marked record, which belongs to
    // an older entry.
    if (found && op == Rollback_op::REMOVE_INSERTED && delete_marked) {
      found = false;
    }
    // The custom index entry may have already been removed or never inserted.
    if (!found) {
      // Nothing to roll back when removing an inserted entry. A delete-marked
      // entry must have a mapping record, as it cannot be purged before the
      // transaction commits.
      *skip_index = true;
      return op == Rollback_op::UNMARK_DELETED
                 ? rollback_missing_entry(index, entry)
                 : DB_SUCCESS;
    }

    // The extension is marked after the mapping record. If the mapping record
    // is not delete-marked, the extension entry was never marked, e.g. when the
    // statement failed before the index was processed. Nothing to unmark.
    if (op == Rollback_op::UNMARK_DELETED && !delete_marked) {
      *skip_index = true;
      return DB_SUCCESS;
    }
  }

  char error_msg[ERROR_MSG_SIZE] = {};
  const auto trx_ref = static_cast<vef_storage_trx_ref_t>(trx_id);
  bool failed = true;
  switch (op) {
    case Rollback_op::REMOVE_INSERTED:
      failed = intf.purge(custom_index->index_ctx(), storage_ctx, trx_ref,
                          &key_ref, key_columns.data(), pkey_columns.data(),
                          error_msg, sizeof(error_msg));
      break;
    case Rollback_op::UNMARK_DELETED:
      failed =
          intf.mark_delete(custom_index->index_ctx(), storage_ctx, trx_ref,
                           &key_ref, key_columns.data(), pkey_columns.data(),
                           false, error_msg, sizeof(error_msg));
      break;
  }

  if (failed) {
    error_msg[sizeof(error_msg) - 1] = '\0';
    Report_error(Err_origin::BACKGROUND)
        << "Error rolling back custom index entry: " << error_msg;
    return DB_VILLAGESQL_ERROR;
  }

  // No mapping B-tree record to undo.
  *skip_index = !index->has_mapping_btree();
  return DB_SUCCESS;
}

dberr_t Custom_index::fill_profile(const row_prebuilt_t *prebuilt,
                                   vef_index_scan_desc_t *scan_desc,
                                   page_cur_mode_t) {
  // TODO(villagesql-indexing): Support scans for other types based on mode.
  if (!prebuilt->is_knn_query()) {
    Report_error() << "Custom index scan is supported only for KNN queries.";
    return DB_VILLAGESQL_ERROR;
  }

  // The scan ranks by the ORDER BY function, which the optimizer matched to
  // one of the profile's ORDER functions.
  const IndexProfileDescriptor *profile = profile_for_key(0);
  const uint32_t fn_id = prebuilt->m_knn_order_fn_id;
  const vef_index_profile_fn_binding_t *order_fn = nullptr;
  for (const auto &fn : profile->functions()) {
    if (fn.kind == VEF_INDEX_PROFILE_FN_KIND_ORDER && fn.fn_id == fn_id) {
      order_fn = &fn;
      break;
    }
  }
  if (order_fn == nullptr) {
    Report_error() << "Custom index profile '" << profile->extension_name()
                   << "." << profile->profile_name()
                   << "' has no ORDER function " << fn_id << ".";
    return DB_VILLAGESQL_ERROR;
  }

  scan_desc->keys[0].profile_function_id = order_fn->fn_id;
  // The scan descriptor holds a 32-bit limit. Use the largest 32 BIT limit
  // when limit exceeds that and set limit as inexact.
  constexpr ulonglong max_limit = std::numeric_limits<uint32_t>::max();
  const ulonglong limit = prebuilt->get_knn_limit();
  const bool saturated = limit > max_limit;
  scan_desc->limit = static_cast<uint32_t>(std::min(limit, max_limit));
  scan_desc->limit_is_exact = prebuilt->knn_limit_is_exact() && !saturated;
  return DB_SUCCESS;
}

dberr_t Custom_index::open_cursor(row_prebuilt_t *prebuilt, mtr_t *mtr,
                                  page_cur_mode_t mode, bool reverse, bool *eof,
                                  char *error_msg, uint32_t error_msg_len) {
  const auto &intf = interface();
  const dtuple_t *search_tuple = prebuilt->search_tuple;

  const ulint n_fields = dtuple_get_n_fields(search_tuple);
  ut_a(n_fields <= MAX_REF_PARTS);

  std::array<vef_storage_col_data_t, MAX_REF_PARTS> key_columns;
  for (ulint i = 0; i < n_fields; i++) {
    key_columns[i] = to_col_data(dtuple_get_nth_field(search_tuple, i));
  }

  vef_index_scan_key_t scan_key{};
  scan_key.num_key_columns = static_cast<uint32_t>(n_fields);
  scan_key.key_columns = key_columns.data();

  // Without a search tuple the scan covers the whole index and has no keys.
  vef_index_scan_desc_t scan_desc{};
  scan_desc.reverse = reverse;
  scan_desc.num_keys = n_fields > 0 ? 1 : 0;
  scan_desc.keys = n_fields > 0 ? &scan_key : nullptr;
  scan_desc.readview = nullptr;
  if (prebuilt->select_lock_type == LOCK_NONE) {
    ut_ad(prebuilt->trx != nullptr);
    scan_desc.readview = static_cast<vef_readview_ref_t>(prebuilt->trx);
  }
  if (n_fields > 0) {
    dberr_t err = fill_profile(prebuilt, &scan_desc, mode);
    if (err != DB_SUCCESS) return err;
  }

  if (!storage_ctx()) {
    Report_error(Err_origin::DEFAULT, true)
        << "Custom index storage context is not initialized.";
    return DB_VILLAGESQL_ERROR;
  }

  CursorRef cursor = nullptr;
  if (intf.scan_begin(index_ctx(), storage_ctx(),
                      static_cast<vef_storage_mtr_ref_t>(mtr), &scan_desc,
                      &cursor, eof, error_msg, error_msg_len)) {
    return DB_VILLAGESQL_ERROR;
  }

  // A custom scan does not position pcur, which may still hold the index and
  // position of an earlier scan. row_update_for_mysql() would then use that
  // stale position instead of clust_pcur, the cursor on the row fetched by
  // this scan.
  prebuilt->pcur->reset();
  // End the cursor of a previous scan that was not ended, if any.
  close_cursor(prebuilt);
  prebuilt->pcur->custom_cursor = cursor;
  return DB_SUCCESS;
}

dberr_t Custom_index::restore_cursor(row_prebuilt_t *prebuilt, mtr_t *mtr,
                                     bool *eof, char *error_msg,
                                     uint32_t error_msg_len) {
  const auto &intf = interface();
  CursorRef cursor = prebuilt->pcur->custom_cursor;
  ut_a(cursor != nullptr);

  if (intf.scan_restore(cursor, static_cast<vef_storage_mtr_ref_t>(mtr), eof,
                        error_msg, error_msg_len)) {
    return DB_VILLAGESQL_ERROR;
  }
  return DB_SUCCESS;
}

void Custom_index::close_cursor(row_prebuilt_t *prebuilt) {
  CursorRef cursor = prebuilt->pcur->custom_cursor;
  if (cursor == nullptr) return;
  interface().scan_end(&cursor);
  prebuilt->pcur->custom_cursor = nullptr;
}

// Locks the clustered index record of a locking read and decides whether the
// row qualifies. The record is locked with a no-gap lock because it is found
// by its full primary key. A delete-marked record is skipped without
// validating the index entry. Otherwise the extension validates that the entry
// is still current. The lock is released again for a row that is skipped, in
// lower isolation levels.
// @param[out] visible true if the record is live and the extension accepted
//             the index entry; false on error or if the row is skipped
// @param[out] error_msg error description if the extension validate fails
// @return DB_SUCCESS, DB_LOCK_WAIT (the caller must save the position and
// wait),
//         DB_DEADLOCK or another lock error, DB_VILLAGESQL_ERROR if the
//         extension validate fails
static dberr_t check_and_lock(row_prebuilt_t *prebuilt, const rec_t *rec,
                              dict_index_t *clust_index, const ulint *offsets,
                              vef_storage_trx_ref_t entry_trx,
                              vef_index_cursor_ref_t cursor, que_thr_t *thr,
                              bool *visible, char *error_msg,
                              uint32_t error_msg_len) {
  *visible = false;

  dberr_t err = lock_clust_rec_read_check_and_lock(
      lock_duration_t::REGULAR, prebuilt->clust_pcur->get_block(), rec,
      clust_index, offsets, prebuilt->select_mode,
      static_cast<lock_mode>(prebuilt->select_lock_type), LOCK_REC_NOT_GAP,
      thr);

  if (err == DB_SUCCESS_LOCKED_REC) {
    if (prebuilt->trx->releases_non_matching_rows()) {
      // Note that the clustered index record was locked.
      ut_ad(!prebuilt->new_rec_lock[row_prebuilt_t::LOCK_CLUST_PCUR]);
      prebuilt->new_rec_lock[row_prebuilt_t::LOCK_CLUST_PCUR] = true;
    }
    err = DB_SUCCESS;
  }
  if (err != DB_SUCCESS) return err;

  const auto &intf = prebuilt->index->custom_index->interface();
  bool valid = false;
  if (!rec_get_deleted_flag(rec, dict_table_is_comp(clust_index->table)) &&
      intf.scan_validate(cursor, entry_trx, &valid, error_msg, error_msg_len)) {
    return DB_VILLAGESQL_ERROR;
  }
  *visible = valid;

  // No need to keep the lock on a skipped record in lower isolation levels.
  // The clustered record is still latched by the caller's mini-transaction.
  if (!*visible) prebuilt->try_unlock(true);
  return DB_SUCCESS;
}

// Returns an empty heap kept in the prebuilt, creating it on first use. The
// heap is freed together with the prebuilt.
static mem_heap_t *get_empty_heap(mem_heap_t **heap, ulint size) {
  if (*heap == nullptr) {
    *heap = mem_heap_create(size, UT_LOCATION_HERE);
  } else {
    mem_heap_empty(*heap);
  }
  return *heap;
}

// Reads the clustered index row identified by the primary key columns and
// converts it to MySQL format into buf. For a locking read, the record is
// locked instead of building an old version, provided the extension validates
// the index entry for entry_trx.
// @param[out] found false if the row does not exist in the read view of the
//             transaction, is delete-marked, is not the version the index
//             entry was created for, or cannot be converted yet
static dberr_t fetch_cluster_row(
    byte *buf, row_prebuilt_t *prebuilt,
    const std::array<vef_storage_col_data_t, MAX_REF_PARTS> &pkey_columns,
    vef_storage_trx_ref_t entry_trx, vef_index_cursor_ref_t cursor,
    que_thr_t *thr, bool *found, char *error_msg, uint32_t error_msg_len) {
  dict_index_t *index = prebuilt->index;
  dict_index_t *clust_index = index->table->first_index();
  trx_t *trx = prebuilt->trx;
  const uint32_t n_pk = dict_index_get_n_unique(clust_index);

  dtuple_t *clust_ref = prebuilt->clust_ref;
  ut_ad(dtuple_get_n_fields(clust_ref) == n_pk);
  for (uint32_t i = 0; i < n_pk; i++) {
    dfield_t *field = dtuple_get_nth_field(clust_ref, i);
    if (pkey_columns[i].data == nullptr) {
      dfield_set_null(field);
    } else {
      dfield_set_data(field, pkey_columns[i].data, pkey_columns[i].length);
    }
  }

  mem_heap_t *heap = get_empty_heap(&prebuilt->custom_offset_heap, 256);
  ulint offsets_[REC_OFFS_NORMAL_SIZE];
  rec_offs_init(offsets_);
  ulint *offsets = offsets_;
  dberr_t err = DB_SUCCESS;

  *found = false;

  mtr_t mtr;
  mtr_start(&mtr);

  prebuilt->clust_pcur->open_no_init(clust_index, clust_ref, PAGE_CUR_LE,
                                     BTR_SEARCH_LEAF, 0, &mtr,
                                     UT_LOCATION_HERE);
  prebuilt->clust_pcur->m_trx_if_known = trx;

  const rec_t *rec = prebuilt->clust_pcur->get_rec();

  // The row can be missing when it was inserted after the read view or its
  // delete-marked record has been purged.
  if (page_rec_is_user_rec(rec) &&
      prebuilt->clust_pcur->get_low_match() >= n_pk) {
    offsets = rec_get_offsets(rec, clust_index, offsets, ULINT_UNDEFINED,
                              UT_LOCATION_HERE, &heap);

    bool visible = true;
    if (prebuilt->select_lock_type != LOCK_NONE) {
      err = check_and_lock(prebuilt, rec, clust_index, offsets, entry_trx,
                           cursor, thr, &visible, error_msg, error_msg_len);
      // Store the position for unlock_row() and a later update of the row.
      if (err == DB_SUCCESS) prebuilt->clust_pcur->store_position(&mtr);
    } else if (trx->isolation_level > TRX_ISO_READ_UNCOMMITTED &&
               !lock_clust_rec_cons_read_sees(rec, clust_index, offsets,
                                              trx_get_read_view(trx))) {
      if (prebuilt->old_vers_heap != nullptr) {
        mem_heap_empty(prebuilt->old_vers_heap);
      } else {
        prebuilt->old_vers_heap = mem_heap_create(200, UT_LOCATION_HERE);
      }

      rec_t *old_vers = nullptr;
      err = row_vers_build_for_consistent_read(
          rec, &mtr, clust_index, &offsets, trx->read_view, &heap,
          prebuilt->old_vers_heap, &old_vers, nullptr,
          prebuilt->get_lob_undo());
      visible = err == DB_SUCCESS && old_vers != nullptr;
      rec = old_vers;
    }

    if (visible &&
        !rec_get_deleted_flag(rec, dict_table_is_comp(index->table))) {
      if (prebuilt->clust_index_was_generated) {
        row_sel_store_row_id_to_prebuilt(prebuilt, rec, clust_index, offsets);
      }
      *found = row_sel_store_mysql_rec(
          buf, prebuilt, rec, nullptr, true, clust_index, index, offsets, false,
          prebuilt->get_lob_undo(), prebuilt->blob_heap);
    }
  }

  mtr_commit(&mtr);
  return err;
}

// Converts the index entry returned by the extension to MySQL format into buf,
// for scans that need no clustered index lookup. The entry holds the user key
// columns first, followed by the primary key columns that are not already key
// columns, the same layout used by Custom_index::insert().
static void store_index_entry_to_mysql(
    byte *buf, row_prebuilt_t *prebuilt,
    const std::array<vef_storage_col_data_t, MAX_REF_PARTS> &key_columns,
    const std::array<vef_storage_col_data_t, MAX_REF_PARTS> &pkey_columns) {
  const dict_index_t *index = prebuilt->index;
  const dict_index_t *clust_index = index->table->first_index();
  const vef_index_ctx_t *index_ctx = index->custom_index->index_ctx();
  const uint32_t n_key = index_ctx->num_key_columns;
  const uint32_t n_pk = index_ctx->num_primary_key_columns;

  if (prebuilt->blob_heap != nullptr) mem_heap_empty(prebuilt->blob_heap);

  for (ulint i = 0; i < prebuilt->n_template; i++) {
    const mysql_row_templ_t *templ = &prebuilt->mysql_template[i];
    if (templ->is_multi_val) continue;
    ut_ad(!templ->is_virtual);

    const ulint field_no = templ->rec_field_no;
    ut_ad(index->get_field(field_no)->prefix_len == 0);

    const vef_storage_col_data_t *col_data = nullptr;
    if (field_no < n_key) {
      col_data = &key_columns[field_no];
    } else {
      const dict_col_t *col = index->get_field(field_no)->col;
      for (uint32_t k = 0; k < n_pk; k++) {
        if (clust_index->get_field(k)->col == col) {
          col_data = &pkey_columns[k];
          break;
        }
      }
    }
    // A covering scan only requests columns present in the index entry.
    ut_ad(col_data != nullptr);

    if (col_data == nullptr || col_data->data == nullptr) {
      ut_ad(templ->mysql_null_bit_mask);
      buf[templ->mysql_null_byte_offset] |= (byte)templ->mysql_null_bit_mask;
      memcpy(buf + templ->mysql_col_offset,
             prebuilt->default_rec + templ->mysql_col_offset,
             templ->mysql_col_len);
      continue;
    }

    const byte *data = col_data->data;
    // The converted BLOB value keeps a pointer to the data, which is owned by
    // the extension cursor and can change on the next cursor move.
    if (DATA_LARGE_MTYPE(templ->type) || DATA_GEOMETRY_MTYPE(templ->type)) {
      if (prebuilt->blob_heap == nullptr) {
        prebuilt->blob_heap = mem_heap_create(UNIV_PAGE_SIZE, UT_LOCATION_HERE);
      }
      data = static_cast<byte *>(
          mem_heap_dup(prebuilt->blob_heap, data, col_data->length));
    }

    row_sel_field_store_in_mysql_format(buf + templ->mysql_col_offset, templ,
                                        index, field_no, data, col_data->length,
                                        ULINT_UNDEFINED);
    if (templ->mysql_null_bit_mask) {
      buf[templ->mysql_null_byte_offset] &= ~(byte)templ->mysql_null_bit_mask;
    }
  }
}

// Finds the primary key of an index entry that stores column references by
// looking up the entry in the mapping B-tree of the index.
// @param[in]  key_refs     column references of the entry returned by the
//                          extension
// @param[in]  btr_mtr      mini-transaction that latches the mapping B-tree
//                          page. The caller must keep it active while it uses
//                          pkey_columns, which point into that page.
// @param[out] pkey_columns primary key columns of the row
// @param[out] found        false if the mapping B-tree has no such entry
static void fetch_pkey_from_mapping_btree(
    row_prebuilt_t *prebuilt,
    const std::array<vef_storage_col_ref_t, MAX_REF_PARTS> &key_refs,
    mtr_t *btr_mtr,
    std::array<vef_storage_col_data_t, MAX_REF_PARTS> *pkey_columns,
    bool *found) {
  dict_index_t *index = prebuilt->index;
  const vef_index_ctx_t *index_ctx = index->custom_index->index_ctx();
  const uint32_t n_key = index_ctx->num_key_columns;
  const uint32_t n_pk = index_ctx->num_primary_key_columns;
  ut_ad(index->has_mapping_btree());

  *found = false;

  // The mapping B-tree is unique on the column reference of the first key
  // column.
  mem_heap_t *heap = get_empty_heap(&prebuilt->custom_pk_heap, 256);
  dtuple_t *tuple = dtuple_create(heap, 1);
  dict_index_copy_types(tuple, index, 1);
  dtuple_set_n_fields_cmp(tuple, 1);

  byte ref_data[sizeof(vef_storage_col_ref_t)];
  static_assert(sizeof(ref_data) == 8);
  mach_write_to_8(ref_data, key_refs[0]);
  dfield_set_data(dtuple_get_nth_field(tuple, 0), ref_data, sizeof(ref_data));

  btr_pcur_t pcur;
  pcur.open_no_init(index, tuple, PAGE_CUR_LE, BTR_SEARCH_LEAF, 0, btr_mtr,
                    UT_LOCATION_HERE);

  const rec_t *rec = pcur.get_rec();
  if (page_rec_is_user_rec(rec) && pcur.get_low_match() >= 1) {
    mem_heap_t *offsets_heap =
        get_empty_heap(&prebuilt->custom_offset_heap, 256);
    ulint offsets_[REC_OFFS_NORMAL_SIZE];
    rec_offs_init(offsets_);
    const ulint *offsets = rec_get_offsets(
        rec, index, offsets_, ULINT_UNDEFINED, UT_LOCATION_HERE, &offsets_heap);

    // The primary key columns follow the key columns in the mapping record.
    for (uint32_t i = 0; i < n_pk; i++) {
      ulint len;
      const byte *data =
          rec_get_nth_field(index, rec, offsets, n_key + i, &len);
      if (len == UNIV_SQL_NULL) {
        (*pkey_columns)[i] = {nullptr, 0};
      } else {
        (*pkey_columns)[i] = {static_cast<const unsigned char *>(data),
                              static_cast<uint32_t>(len)};
      }
    }
    *found = true;
  }
}

static dberr_t check_row_search_conditions(const row_prebuilt_t *prebuilt,
                                           ulint match_mode, bool is_mvcc) {
  auto unsupported = [](const char *what) {
    Report_error() << "Custom index doesn't support " << what << ".";
    return DB_VILLAGESQL_ERROR;
  };

  ut_ad(is_mvcc);
  if (!is_mvcc) {
    Report_error() << "Custom index is not supported for intrinsic tables.";
    return DB_VILLAGESQL_ERROR;
  }

  // A custom index cannot provide the range locks that SERIALIZABLE needs.
  // Under REPEATABLE READ, a custom index does not acquire the range (gap)
  // locks that InnoDB usually takes on a secondary index. Phantoms are then
  // possible, which differs from InnoDB's usual behavior but is allowed by
  // REPEATABLE READ in the ANSI SQL standard.
  if (prebuilt->trx->isolation_level == TRX_ISO_SERIALIZABLE) {
    return unsupported("SERIALIZABLE isolation level");
  }

  // TODO(villagesql-indexing): Support virtual column
  if (dict_index_has_virtual(prebuilt->index)) {
    return unsupported("Virtual column");
  }

  // TODO(villagesql-indexing): Support end range condition check
  if (prebuilt->m_mysql_handler != nullptr &&
      prebuilt->m_mysql_handler->end_range != nullptr) {
    return unsupported("End range condition");
  }

  // TODO(villagesql-indexing): Check exact match for supporting match_mode
  // ROW_SEL_EXACT and ROW_SEL_EXACT_PREFIX
  if (match_mode != 0) {
    return unsupported("Exact match or exact prefix match mode");
  }

  // TODO(villagesql-indexing): Check push down index condition.
  if (prebuilt->idx_cond) {
    return unsupported("Index condition pushdown");
  }

  // TODO(villagesql-indexing): Support ROW_MYSQL_DUMMY_TEMPLATE
  if (prebuilt->template_type == ROW_MYSQL_DUMMY_TEMPLATE) {
    return unsupported("Check table");
  }
  return DB_SUCCESS;
}

dberr_t Custom_index::row_search(byte *buf, page_cur_mode_t mode,
                                 row_prebuilt_t *prebuilt, ulint match_mode,
                                 ulint direction, bool scan_forward,
                                 bool is_mvcc) {
  que_thr_t *thr = que_fork_get_first_thr(prebuilt->sel_graph);
  trx_t *trx = prebuilt->trx;
  bool lock_failed = false;
  auto thr_guard = create_scope_guard([&]() {
    if (is_mvcc && !lock_failed) que_thr_stop_for_mysql_no_error(thr, trx);
  });

  dberr_t cond_err = check_row_search_conditions(prebuilt, match_mode, is_mvcc);
  if (cond_err != DB_SUCCESS) return cond_err;

  char error_msg[ERROR_MSG_SIZE] = {};

  auto failed = [&](const char *op, bool print_mesg = false) {
    error_msg[sizeof(error_msg) - 1] = '\0';
    Report_error() << "Custom index fetch operation: " << op << " :failed"
                   << (print_mesg ? ": " : ".")
                   << (print_mesg ? error_msg : "");
    return DB_VILLAGESQL_ERROR;
  };

  // We come here from row_search_mvcc after PHASE 1, PHASE 2, and part of
  // PHASE 3, before opening the cursor. Keep this functionally aligned with
  // PHASE 3, 4 nd 5 of row_search_mvcc. We cannot reuse the code directly
  // because it depends on the B-tree record format.

  dict_index_t *index = prebuilt->index;

  ut_ad(Custom_index::is_custom(index));
  Custom_index *custom_index = index->custom_index;

  dict_index_t *clust_index = index->table->first_index();
  ut_ad(!index->is_clustered());
  ut_ad(!dict_index_is_spatial(index));

  dtuple_t *search_tuple = prebuilt->search_tuple;

  // PHASE 3: Open or restore index cursor position
  Mtr_guard mtr_guard;
  mtr_t *mtr = mtr_guard.get();
  bool eof = false;

  if (direction != 0) {
    // Restore Cursor.
    dberr_t err = custom_index->restore_cursor(prebuilt, mtr, &eof, error_msg,
                                               sizeof(error_msg));
    if (err != DB_SUCCESS) return failed("Restore cursor", true);
  } else if (dtuple_get_n_fields(search_tuple) > 0) {
    // Open Cursor using search tuple and mode.
    dberr_t err = custom_index->open_cursor(prebuilt, mtr, mode, !scan_forward,
                                            &eof, error_msg, sizeof(error_msg));
    if (err != DB_SUCCESS) return failed("Open cursor at search key", true);
  } else {
    // Open cursor to read all.
    ut_ad(mode == PAGE_CUR_G || mode == PAGE_CUR_L);
    dberr_t err = custom_index->open_cursor(prebuilt, mtr, mode, !scan_forward,
                                            &eof, error_msg, sizeof(error_msg));
    if (err != DB_SUCCESS) return failed("Open cursor at end", true);
  }
  // PHASE 4: Look for matching records in a loop
  const auto &intf = custom_index->interface();
  const vef_index_ctx_t *index_ctx = custom_index->index_ctx();
  const uint32_t n_pk = index_ctx->num_primary_key_columns;
  ut_a(index_ctx->num_key_columns <= MAX_REF_PARTS);
  ut_a(n_pk <= MAX_REF_PARTS);
  ut_a(n_pk == dict_index_get_n_unique(clust_index));

  CursorRef cursor = prebuilt->pcur->custom_cursor;
  ut_a(cursor != nullptr);

  const vef_index_cursor_op_t advance_op =
      scan_forward ? VEF_INDEX_CURSOR_OP_NEXT : VEF_INDEX_CURSOR_OP_PREV;

  std::array<vef_storage_col_ref_t, MAX_REF_PARTS> key_column_refs{};
  std::array<vef_storage_col_data_t, MAX_REF_PARTS> key_columns{};
  std::array<vef_storage_col_data_t, MAX_REF_PARTS> pkey_columns{};
  dberr_t err = DB_SUCCESS;

  // The restored cursor sits on the row returned by the previous call.
  bool advance = direction != 0;

  for (;;) {
    // PHASE 5: Move the cursor to the next index record
    if (advance && !eof) {
      if (intf.scan_position(cursor, advance_op, &eof, error_msg,
                             sizeof(error_msg))) {
        err = failed("Position cursor", true);
        break;
      }
    }
    advance = true;

    // Forget the record locks of the previous index entry, so that only the
    // locks taken for this entry can be released early.
    prebuilt->new_rec_lock.reset();

    if (eof) {
      err = match_mode != 0 ? DB_RECORD_NOT_FOUND : DB_END_OF_INDEX;
      break;
    }

    prebuilt->lob_undo_reset();

    // Latches the mapping B-tree page for this index record. Latch order is
    // the custom index cursor, the mapping B-tree page, then the clustered
    // index page.
    Mtr_guard btr_mtr_guard;

    if (trx_is_interrupted(trx)) {
      err = DB_INTERRUPTED;
      break;
    }

    vef_storage_col_ref_t key_ref{};
    vef_storage_trx_ref_t entry_trx = 0;
    if (intf.scan_fetch(cursor, &key_ref, key_column_refs.data(),
                        key_columns.data(), pkey_columns.data(), &entry_trx,
                        error_msg, sizeof(error_msg))) {
      err = failed("Fetch index key", true);
      break;
    }
    bool record_found = true;

    // Get primary key if required.
    if ((intf.storage_props & VEF_INDEX_STORAGE_HAS_ROW_REF) == 0) {
      ut_ad((intf.storage_props & VEF_INDEX_STORAGE_HAS_COLUMN_REF) != 0);
      // Get primary Keys from col_ref using B-tree mapping index.
      bool mapped = false;
      fetch_pkey_from_mapping_btree(prebuilt, key_column_refs,
                                    btr_mtr_guard.get(), &pkey_columns,
                                    &mapped);
      // The entry was purged from the mapping B-tree after the scan read it.
      if (!mapped) continue;
    }

    // Column references are handed back as they are stored in the index
    // entry, in the big-endian format of the reference field.
    std::array<std::array<byte, sizeof(vef_storage_col_ref_t)>, MAX_REF_PARTS>
        key_ref_data;
    if (intf.storage_props & VEF_INDEX_STORAGE_HAS_COLUMN_REF) {
      for (uint32_t i = 0; i < index_ctx->num_key_columns; i++) {
        if (key_column_refs[i] == VEF_STORAGE_EMPTY_COLUMN_REF) {
          key_columns[i] = {nullptr, 0};
          continue;
        }
        auto &ref_data = key_ref_data[i];
        mach_write_to_8(ref_data.data(), key_column_refs[i]);
        key_columns[i] = {ref_data.data(), sizeof(vef_storage_col_ref_t)};
      }
    }

    // A locking read must lock the clustered index record, as the custom
    // index entry cannot be locked.
    ut_ad(prebuilt->select_lock_type == LOCK_NONE ||
          prebuilt->need_to_access_clustered);
    if (prebuilt->need_to_access_clustered) {
      // Get the clustered index record and store in MySQL format.
      err = fetch_cluster_row(buf, prebuilt, pkey_columns, entry_trx, cursor,
                              thr, &record_found, error_msg, sizeof(error_msg));
      if (err == DB_SKIP_LOCKED) {
        err = DB_SUCCESS;
        continue;
      }
      if (err == DB_VILLAGESQL_ERROR) {
        err = failed("Validate index entry", true);
        break;
      }
      if (err != DB_SUCCESS) {
        // Save the position and release the mini-transaction before waiting
        // for the lock.
        if (intf.scan_save(cursor, error_msg, sizeof(error_msg))) {
          err = failed("Save cursor position", true);
          break;
        }
        mtr_guard.commit();
        btr_mtr_guard.commit();

        trx->error_state = err;
        if (thr->is_active) que_thr_stop_for_mysql(thr);
        thr->lock_state = QUE_THR_LOCK_ROW;
        const bool lock_wait_over =
            row_mysql_handle_errors(&err, trx, thr, nullptr);
        thr->lock_state = QUE_THR_LOCK_NOLOCK;
        if (!lock_wait_over) {
          // Thread state is already handled by row_mysql_handle_errors().
          lock_failed = true;
          break;
        }

        mtr_start(mtr);
        if (custom_index->restore_cursor(prebuilt, mtr, &eof, error_msg,
                                         sizeof(error_msg)) != DB_SUCCESS) {
          err = failed("Restore cursor", true);
          break;
        }
        // Retry the row the cursor was saved on.
        err = DB_SUCCESS;
        advance = false;
        continue;
      }
    } else {
      ut_ad(prebuilt->select_lock_type == LOCK_NONE);
      store_index_entry_to_mysql(buf, prebuilt, key_columns, pkey_columns);
    }

    if (record_found) break;
  }

  if (eof || err != DB_SUCCESS) {
    // Check if we need to support scrollable cursor that could go back
    // after reaching EOF.
    custom_index->close_cursor(prebuilt);
    return err;
  }

  if (intf.scan_save(cursor, error_msg, sizeof(error_msg))) {
    return failed("Save cursor position", true);
  }
  return DB_SUCCESS;
}

void Custom_index::end_scan(row_prebuilt_t *prebuilt) {
  if (is_custom(prebuilt->index)) {
    prebuilt->index->custom_index->close_cursor(prebuilt);
  }
}

void Custom_index::free_all(dict_index_t *index) {
  if (index->custom_index != nullptr) {
    Custom_index *custom_index = index->custom_index;
    if (custom_index->storage_ctx()) {
      const auto &intf = custom_index->interface();
      char error_msg[ERROR_MSG_SIZE] = {};
      if (intf.unload != nullptr &&
          intf.unload(custom_index->index_ctx(), custom_index->storage_ctx(),
                      error_msg, sizeof(error_msg))) {
        error_msg[sizeof(error_msg) - 1] = '\0';
        Report_error(Err_origin::BACKGROUND)
            << "Error unloading custom index storage: " << error_msg;
      }
    }
    custom_index->~Custom_index();
    index->custom_index = nullptr;
  }
}

template <typename Index>
void Custom_index::save_ref(const dict_index_t *index, Index *dd_index) {
  if (!is_custom(index)) return;

  const char *store_key = dd_index_key_strings[DD_INDEX_EXTENDED_STORAGE_REF];
  Custom_index *custom_index = index->custom_index;
  dd_index->se_private_data().set(store_key, custom_index->storage_ctx_->ref);
}

template void Custom_index::save_ref<dd::Index>(const dict_index_t *,
                                                dd::Index *);
template void Custom_index::save_ref<dd::Partition_index>(
    const dict_index_t *, dd::Partition_index *);

}  // namespace innodb
}  // namespace villagesql
