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

#include "villagesql/types/util.h"

#include <algorithm>
#include <cctype>
#include <cerrno>
#include <cinttypes>
#include <cstdlib>
#include <map>
#include <optional>
#include <span>

#include "lex_string.h"
#include "my_alloc.h"
#include "my_base.h"
#include "my_dbug.h"
#include "mysql/components/services/log_builtins.h"
#include "mysql_com.h"
#include "mysqld_error.h"
#include "sql/create_field.h"
#include "sql/dd/cache/dictionary_client.h"
#include "sql/dd/types/column.h"
#include "sql/dd/types/table.h"
#include "sql/derror.h"
#include "sql/field.h"
#include "sql/handler.h"
#include "sql/item.h"
#include "sql/item_cmpfunc.h"
#include "sql/item_func.h"
#include "sql/item_sum.h"
#include "sql/key.h"
#include "sql/key_spec.h"
#include "sql/mysqld_cs.h"
#include "sql/parse_tree_column_attrs.h"
#include "sql/psi_memory_key.h"
#include "sql/sp_pcontext.h"
#include "sql/sql_alter.h"
#include "sql/sql_class.h"
#include "sql/sql_const.h"
#include "sql/sql_lex.h"
#include "sql/sql_list.h"
#include "sql/sql_show.h"  // append_identifier
#include "sql/sql_tmp_table.h"
#include "sql/sql_udf.h"
#include "sql/table.h"
#include "sql/visible_fields.h"
#include "template_utils.h"
#include "villagesql/include/bounded_message.h"
#include "villagesql/include/error.h"
#include "villagesql/schema/descriptor/index_context.h"
#include "villagesql/schema/descriptor/index_profile_descriptor.h"
#include "villagesql/schema/descriptor/index_type_descriptor.h"
#include "villagesql/schema/descriptor/type_context.h"
#include "villagesql/schema/descriptor/type_descriptor.h"
#include "villagesql/schema/identifier_names.h"
#include "villagesql/schema/schema_manager.h"
#include "villagesql/schema/systable/custom_columns.h"
#include "villagesql/schema/systable/custom_index_columns.h"
#include "villagesql/schema/systable/custom_indexes.h"
#include "villagesql/schema/systable/helpers.h"
#include "villagesql/schema/tmp_metadata.h"
#include "villagesql/schema/util.h"
#include "villagesql/schema/victionary_client.h"
#include "villagesql/types/type_decoder.h"
#include "villagesql/types/type_encoder.h"

namespace villagesql {

// Returns true if this is an ALTER TABLE #sql-xxx rebuild table. Requires both
// the INTERNAL_TMP_TABLE flag AND the #sql name prefix — the flag alone is too
// broad (DD system tables are also opened as INTERNAL_TMP_TABLE), and the name
// prefix alone is too broad (users can create tables named #sql... with
// backtick quoting).
static bool is_alter_rebuild_table(const TABLE_SHARE &share) {
  return share.tmp_table == INTERNAL_TMP_TABLE &&
         share.table_name.str != nullptr &&
         std::string_view(share.table_name.str).starts_with(tmp_file_prefix);
}

static const char *ER_INCOMPARABLE_TYPES =
    "Cannot compare values of custom and non-custom types in %s";
static const char *ER_INCOMPATIBLE_TYPES =
    "Cannot compare values of incompatible types '%s' and '%s'";

// The TypeContext key of a type with these parameters. The table-open, lookup
// and creation paths all build it here, so their keys cannot drift apart (a
// drifted key would make the lookup always miss and fall back to creating
// the context as a writer).
static TypeContextKey MakeTypeContextKey(const TypeDescriptor &descriptor,
                                         const TypeParameters &parameters) {
  TypeDescriptorKey type_descriptor_key(descriptor.type_name(),
                                        descriptor.extension_name(),
                                        descriptor.extension_version());
  return TypeContextKey(type_descriptor_key, parameters);
}

// Verify that the backing Field's length matches the TypeContext's
// field_buffer_length.
static bool CheckFieldLengthMatchesType(const Field *field,
                                        const TypeContext *tc) {
  if (should_assert_if_false(static_cast<int64_t>(field->field_length) ==
                             tc->field_buffer_length())) {
    LogVSQL(ERROR_LEVEL,
            "field_length (%u) != field_buffer_length (%" PRId64
            ") for column %s (type %s)",
            field->field_length, tc->field_buffer_length(), field->field_name,
            tc->qualified_name().c_str());
    villagesql_error(
        "Internal error: field length mismatch for column %s (type %s); "
        "check server log for details",
        MYF(0), field->field_name, tc->qualified_name().c_str());
    return true;
  }
  return false;
}

// Whether the statement drops db_name.table_name. DROP TABLE and DROP DATABASE
// never read the table's values; InnoDB loads its definition only to delete
// it, and does not cache what it loads.
static bool IsDroppingTable(const THD *thd, const std::string &db_name,
                            const std::string &table_name) {
  const LEX *lex = thd->lex;
  if (lex == nullptr) return false;
  if (lex->sql_command == SQLCOM_DROP_DB)
    return lex->name.str != nullptr &&
           my_strcasecmp(table_alias_charset, lex->name.str, db_name.c_str()) ==
               0;
  if (lex->sql_command != SQLCOM_DROP_TABLE) return false;
  for (const Table_ref *table = lex->query_tables; table != nullptr;
       table = table->next_global) {
    if (my_strcasecmp(table_alias_charset, table->db, db_name.c_str()) == 0 &&
        my_strcasecmp(table_alias_charset, table->table_name,
                      table_name.c_str()) == 0)
      return true;
  }
  return false;
}

bool MaybeInjectCustomType(THD *thd, TABLE_SHARE &share, Field *field) {
  if (should_assert_if_null(thd)) {
    LogVSQL(ERROR_LEVEL, "thd is null in MaybeInjectCustomType");
    return true;
  }
  if (should_assert_if_null(field)) {
    LogVSQL(ERROR_LEVEL, "field is null in MaybeInjectCustomType");
    return true;
  }

  // For ALTER TABLE #sql-xxx rebuild tables, inject from the session map
  // instead of the victionary.
  if (is_alter_rebuild_table(share)) {
    if (!thd->villagesql_alter_custom_fields.empty()) {
      auto it = thd->villagesql_alter_custom_fields.find(field->field_name);
      if (it != thd->villagesql_alter_custom_fields.end()) {
        field->set_type_context(it->second);
      }
    }
    return false;
  }

  // An earlier column of this table found that the victionary has no custom
  // columns for it, so there is nothing to look up for this one. Never set
  // for a user temporary table, which is not looked up in the victionary.
  if (share.vsql_custom_columns == CustomMetadataCheck::NONE) {
    return false;
  }

  // Extract identifiers directly. Some upstream paths pass a filesystem-shaped
  // "<db>/<table>" cache key into init_tmp_table_share() (e.g. InnoDB's
  // acquire_uncached_table on the DROP TABLE path). init_tmp_table_share sets
  // share.db from strlen(key), so we can observe "<db>/<table>" here instead
  // of "<db>". Strip anything from the first '/' onward. Schema names cannot
  // contain '/', so this is safe.
  // TODO(villagesql-back-to-mysql): fix upstream so share.db never carries the
  // "<db>/<table>" shape and remove this workaround.
  std::string db_name(share.db.str, share.db.length);
  const size_t slash = db_name.find('/');
  if (slash != std::string::npos) {
    db_name.resize(slash);
  }
  std::string table_name(share.table_name.str, share.table_name.length);

  // Skip special databases
  if (::villagesql::is_system_schema(db_name.c_str())) {
    share.vsql_custom_columns = CustomMetadataCheck::NONE;
    return false;
  }

  // User-created temporary tables are never in the victionary; their custom
  // columns live only in the session map. Consult only it, never the
  // victionary: the victionary is keyed on (db, table, column) and would return
  // a same-named base table's custom type for a shadowing temporary column.
  // share.tmp_table can't be used to detect this (still INTERNAL_TMP_TABLE
  // during the fill); see is_user_tmp_table.
  if (share.is_user_tmp_table) {
    if (thd->villagesql_tmp_metadata == nullptr) return false;
    const ColumnKey tmp_col_key(db_name, table_name, field->field_name);
    const TypeContext *tc =
        thd->villagesql_tmp_metadata->get(tmp_col_key.str());
    if (tc == nullptr) return false;
    field->set_type_context(tc);
    return CheckFieldLengthMatchesType(field, tc);
  }

  auto &vclient = VictionaryClient::instance();
  if (!vclient.is_initialized()) {
    // Too early to perform a lookup. We must be starting up.
    return false;
  }

  auto guard = vclient.get_read_guard();
  const auto &columns = guard.columns();

  // The first column of the table to get here checks the table as a whole,
  // which for a table without custom columns saves building a key and
  // looking it up for every column. The session's uncommitted columns count
  // too: during DDL, the table's own are not committed yet.
  if (share.vsql_custom_columns == CustomMetadataCheck::UNCHECKED) {
    const bool maybe =
        columns.has_uncommitted(thd) ||
        columns.has_prefix_committed(ColumnKeyPrefix(db_name, table_name));
    share.vsql_custom_columns =
        maybe ? CustomMetadataCheck::MAYBE : CustomMetadataCheck::NONE;
    if (!maybe) return false;
  }

  std::string column_name(field->field_name);
  ColumnKey col_key(db_name, table_name, column_name);
  const ColumnEntry *column_entry = columns.get(thd, col_key.str());
  if (!column_entry) return false;

  // This is a custom type - cross-reference with TypeDescriptor.
  TypeDescriptorKey type_descriptor_key(column_entry->type_name,
                                        column_entry->extension_name,
                                        column_entry->extension_version);
  // Note: the TypeDescriptor must already be committed.
  const TypeDescriptor *type_descriptor =
      guard.type_descriptors().get_committed(type_descriptor_key);
  if (should_assert_if_null(type_descriptor)) {
    LogVSQL(ERROR_LEVEL,
            "Failed to find type %s in extension %s, version %s when looking "
            "up column %s in table %s.%s",
            column_entry->type_name.c_str(),
            column_entry->extension_name.c_str(),
            column_entry->extension_version.c_str(), column_name.c_str(),
            db_name.c_str(), table_name.c_str());
    return true;
  }

  TypeParameters parameters = TypeParameters::from_json(
      column_entry->type_parameters, type_descriptor->extension_protocol());
  const std::string validation_error = parameters.validation_error();
  if (!validation_error.empty()) {
    // Dropping the table is the only way to remove a column whose stored
    // parameters are invalid, so let the drop go ahead without its type.
    if (IsDroppingTable(thd, db_name, table_name)) return false;
    villagesql_error("Invalid stored type parameters: %s", MYF(0),
                     validation_error.c_str());
    return true;
  }
  TypeContextKey type_context_key =
      MakeTypeContextKey(*type_descriptor, parameters);

  const TypeContext *tc = guard.acquire_or_create_type_context(
      type_context_key, share.mem_root, type_descriptor);
  if (should_assert_if_null(tc)) {
    if (thd->is_error()) return true;
    // The size required (3rd param) could be wrong, but we have no way of
    // knowing because acquire_or_create performed other allocations and thus we
    // can't be sure of what the shortfall is (e.g. TypeContext or shared_ptr).
    // However, these allocations are small.
    my_error(ER_OUTOFMEMORY, MYF(ME_FATALERROR), sizeof(TypeContext));
    return true;
  }

  field->set_type_context(tc);
  return CheckFieldLengthMatchesType(field, tc);
}

bool MaybeInjectCustomIndex(THD *thd, TABLE_SHARE &share, KEY *keyinfo,
                            bool use_alter_target) {
  if (should_assert_if_null(thd)) {
    LogVSQL(ERROR_LEVEL, "thd is null in MaybeInjectCustomIndex");
    return true;
  }
  if (should_assert_if_null(keyinfo)) {
    LogVSQL(ERROR_LEVEL, "keyinfo is null in MaybeInjectCustomIndex");
    return true;
  }
  if (!keyinfo->name) return false;

  // Whether the index is resolved under the ALTER's target table instead of
  // the share's own; see below. What the share knows about its own table
  // does not apply then.
  const bool uses_alter_target =
      (use_alter_target || is_alter_rebuild_table(share)) &&
      !thd->villagesql_alter_target_table.empty();

  // An earlier index of this table found that the victionary has no custom
  // indexes for it, so there is nothing to look up for this one.
  if (!uses_alter_target &&
      share.vsql_custom_indexes == CustomMetadataCheck::NONE) {
    return false;
  }

  std::string db_name(share.db.str, share.db.length);

  if (::villagesql::is_system_schema(db_name.c_str())) {
    if (!uses_alter_target) {
      share.vsql_custom_indexes = CustomMetadataCheck::NONE;
    }
    return false;
  }

  std::string table_name(share.table_name.str, share.table_name.length);

  // An ALTER TABLE rebuild opens the table under a #sql-xxx name that matches
  // nothing in the victionary, and an in-place ALTER's keys (use_alter_target)
  // come with the old name, which a RENAME has moved the entries away from.
  // Resolve against the real target table instead;
  // its entries (unchanged ones committed, or staged under the new name when
  // the ALTER renames the table; added/redefined ones staged uncommitted) are
  // all keyed under the real name and visible to get() below.
  // TODO(villagesql-general): investigate a cleaner way to bridge the #sql-xxx
  // temp name, e.g. staging the rebuild table's victionary entries uncommitted
  // and unstaging them before commit, as explored for custom-type ALTER.
  if (uses_alter_target) {
    db_name = thd->villagesql_alter_target_db;
    table_name = thd->villagesql_alter_target_table;
  }

  auto &vclient = VictionaryClient::instance();
  if (!vclient.is_initialized()) return false;

  auto guard = vclient.get_read_guard();
  const auto &custom_indexes = guard.custom_indexes();

  // As for the columns in MaybeInjectCustomType(): the first index of the
  // table to get here checks the table as a whole.
  if (!uses_alter_target &&
      share.vsql_custom_indexes == CustomMetadataCheck::UNCHECKED) {
    const bool maybe = custom_indexes.has_uncommitted(thd) ||
                       custom_indexes.has_prefix_committed(
                           IndexKeyPrefix(db_name, table_name));
    share.vsql_custom_indexes =
        maybe ? CustomMetadataCheck::MAYBE : CustomMetadataCheck::NONE;
    if (!maybe) return false;
  }

  std::string index_name(keyinfo->name);
  IndexKey idx_key(db_name, table_name, index_name);
  const IndexEntry *index_entry = custom_indexes.get(thd, idx_key.str());
  if (!index_entry) return false;

  // Resolve IndexTypeDescriptor.
  IndexTypeDescriptorKey type_key(index_entry->index_type_name,
                                  index_entry->extension_name,
                                  index_entry->extension_version);
  const IndexTypeDescriptor *type_descriptor =
      guard.index_type_descriptors().get_committed(type_key);
  if (should_assert_if_null(type_descriptor)) {
    LogVSQL(ERROR_LEVEL,
            "Failed to find index type %s in extension %s, version %s when "
            "loading index %s in table %s.%s",
            index_entry->index_type_name.c_str(),
            index_entry->extension_name.c_str(),
            index_entry->extension_version.c_str(), index_name.c_str(),
            db_name.c_str(), table_name.c_str());
    return true;
  }

  // Custom index types are a preview capability, so their parameters follow
  // the current protocol.
  TypeParameters parameters =
      TypeParameters::from_json(index_entry->index_type_parameters);
  const std::string validation_error = parameters.validation_error();
  if (!validation_error.empty()) {
    villagesql_error("Invalid stored type parameters: %s", MYF(0),
                     validation_error.c_str());
    return true;
  }
  IndexContextKey ctx_key(type_key, std::move(parameters));

  const IndexContext *ic = guard.acquire_or_create_index_context(
      ctx_key, share.mem_root, type_descriptor);
  if (should_assert_if_null(ic)) {
    if (thd->is_error()) return true;
    my_error(ER_OUTOFMEMORY, MYF(ME_FATALERROR), sizeof(IndexContext));
    return true;
  }

  keyinfo->custom_index_context = ic;

  // Inject per-column profile into each KEY_PART_INFO.
  std::vector<const IndexColumnEntry *> col_entries =
      guard.GetColumnsForIndex(thd, index_entry->index_id);
  for (const IndexColumnEntry *col_entry : col_entries) {
    uint32_t pos = col_entry->key_position();
    if (pos >= keyinfo->user_defined_key_parts) {
      LogVSQL(ERROR_LEVEL,
              "Invalid key_position %u (>= user_defined_key_parts %u) for "
              "index %s in table %s.%s",
              pos, keyinfo->user_defined_key_parts, index_name.c_str(),
              db_name.c_str(), table_name.c_str());
      return true;
    }
    if (col_entry->profile_name.empty()) continue;

    IndexProfileDescriptorKey profile_key(col_entry->profile_name,
                                          col_entry->profile_extension_name,
                                          col_entry->profile_extension_version);
    const IndexProfileDescriptor *profile_desc =
        guard.index_profile_descriptors().get_committed(profile_key);
    if (should_assert_if_null(profile_desc)) {
      LogVSQL(ERROR_LEVEL,
              "Failed to find profile %s in extension %s, version %s for "
              "column %s (position %u) of index %s in table %s.%s",
              col_entry->profile_name.c_str(),
              col_entry->profile_extension_name.c_str(),
              col_entry->profile_extension_version.c_str(),
              col_entry->column_name.c_str(), pos, index_name.c_str(),
              db_name.c_str(), table_name.c_str());
      return true;
    }

    keyinfo->key_part[pos].custom_index_profile = profile_desc;
  }

  return false;
}

namespace {

// Look up the TypeDescriptor for a (possibly extension-qualified) type name,
// through view, the caller's victionary guard.
// Returns true on internal failure. A type that simply isn't found returns
// false with result set to nullptr.
bool resolve_type_descriptor(const VictionaryReadView &view,
                             std::string_view extension_name,
                             std::string_view type_name,
                             const TypeDescriptor *&result) {
  result = nullptr;

  if (should_assert_if_false(VictionaryClient::instance().is_initialized())) {
    if (!current_thd->is_error()) {
      villagesql_error(
          "Failed to resolve type %.*s; VictionaryClient not initialized",
          MYF(0), static_cast<int>(type_name.size()), type_name.data());
    }
    return true;
  }

  TypeDescriptorKeyPrefix prefix{std::string(type_name),
                                 std::string(extension_name)};
  std::vector<const TypeDescriptor *> results =
      view.type_descriptors().get_prefix_committed(prefix);

  // An unqualified name matches several types when more than one installed
  // extension registers a type with that name. That is a user error.
  if (results.size() > 1) {
    if (!current_thd->is_error()) {
      std::vector<std::string> extensions;
      extensions.reserve(results.size());
      for (const auto *descriptor : results) {
        extensions.emplace_back(descriptor->extension_name());
      }
      const std::string head = "Ambiguous type '" + std::string(type_name) +
                               "' - provided by multiple extensions: ";
      villagesql_error(
          "%s", MYF(0),
          bounded_list_message(head, extensions,
                               ". Use qualified name (extension.type).")
              .c_str());
    }
    return true;
  }

  if (results.empty()) return false;
  result = results[0];
  return false;
}

// Acquire (create if necessary) the cached TypeContext for a descriptor and
// its parameters, through guard, the caller's victionary read guard.
// Returns true on error (and sets the SQL error).
bool acquire_or_create_type_context(VictionaryReadGuard &guard,
                                    const TypeDescriptor *descriptor,
                                    const TypeParameters &parameters,
                                    MEM_ROOT &mem_root,
                                    const TypeContext *&result) {
  if (should_assert_if_null(descriptor)) {
    if (!current_thd->is_error()) {
      villagesql_error(
          "A type failed to initialize; cannot acquire or create "
          "TypeContext for null descriptor",
          MYF(0));
    }
    return true;
  }

  TypeContextKey type_context_key = MakeTypeContextKey(*descriptor, parameters);

  result = guard.acquire_or_create_type_context(type_context_key, mem_root,
                                                descriptor);
  if (result == nullptr) {
    // nullptr means OOM (SQL error already set), TypeContext initialization
    // failure, or that the type's extension was uninstalled meanwhile (both
    // only logged to error log). Set the SQL error if not already set.
    if (!current_thd->is_error()) {
      villagesql_error(
          "Type '%s' failed to initialize; check the error log for details",
          MYF(0), descriptor->qualified_base_name().c_str());
    }
    return true;
  }
  assert(result->descriptor() == descriptor);
  return false;
}

}  // namespace

bool ResolveTypeDescriptor(std::string_view extension_name,
                           std::string_view type_name, MEM_ROOT &mem_root,
                           const TypeDescriptor *&result) {
  auto &vclient = VictionaryClient::instance();
  auto guard = vclient.get_read_guard();
  if (resolve_type_descriptor(guard, extension_name, type_name, result))
    return true;
  if (result == nullptr) return false;

  // The caller uses the descriptor after the guard ends, so take a
  // reference that UNINSTALL EXTENSION's in-use check sees.
  const TypeDescriptor *found = result;
  result = guard.type_descriptors().acquire(found->key(), mem_root);
  if (result == nullptr) {
    if (!current_thd->is_error()) {
      villagesql_error("Failed to acquire type '%s'", MYF(0),
                       found->qualified_base_name().c_str());
    }
    return true;
  }
  return false;
}

bool AcquireOrCreateTypeContext(const TypeDescriptor *descriptor,
                                const TypeParameters &parameters,
                                MEM_ROOT &mem_root,
                                const TypeContext *&result) {
  result = nullptr;
  assert(descriptor != nullptr);
  auto &vclient = VictionaryClient::instance();
  auto guard = vclient.get_read_guard();
  return acquire_or_create_type_context(guard, descriptor, parameters, mem_root,
                                        result);
}

// Documented in util.h.
bool ResolveTypeToContext(std::string_view extension_name,
                          std::string_view type_name,
                          const TypeParameters &parameters, MEM_ROOT &mem_root,
                          const TypeContext *&result) {
  result = nullptr;

  auto &vclient = VictionaryClient::instance();
  const TypeDescriptor *type_descriptor = nullptr;

  auto guard = vclient.get_read_guard();
  if (resolve_type_descriptor(guard, extension_name, type_name,
                              type_descriptor)) {
    return true;
  }

  // The type didn't resolve, which isn't a failure here. It probably is to the
  // caller, but they will see result is nullptr.
  if (type_descriptor == nullptr) return false;

  // A TypeContext is created once per (type, parameters) and afterwards only
  // looked up, which takes no lock. Creating it is the one step that waits
  // for other writers.
  return acquire_or_create_type_context(guard, type_descriptor, parameters,
                                        mem_root, result);
}

std::string BuildQualifiedName(const TypeDescriptor &descriptor,
                               const TypeParameters &parameters) {
  // When int_to_params is available, try each integer-valued parameter and,
  // after filling defaults via resolve_params, check if the result reproduces
  // our exact params. If so, use the shorter TYPE(N) form. Otherwise fall back
  // to TYPE('k=v,...').
  std::string name = descriptor.qualified_base_name();
  if (parameters.empty()) return name;
  if (descriptor.int_to_params_fn().has_value()) {
    for (unsigned int i = 0; i < parameters.count(); i++) {
      const char *val = parameters.value_data()[i];
      char *end = nullptr;
      errno = 0;
      int64_t n = strtoll(val, &end, 10);
      if (errno != 0 || end == val || *end != '\0') continue;
      std::string result;
      char err[VEF_MAX_ERROR_LEN] = {0};
      if (!descriptor.int_to_params_fn()->invoke(n, &result, err)) {
        // Check whether TYPE(N) reproduces the stored params. Responsibility
        // for filling in defaults is now split between int_to_params and
        // resolve_params: int_to_params (should) emits only the pair derived
        // from N, so we run resolve_params on its output here to fill the
        // rest before comparing. A type providing int_to_params must also
        // provide resolve_params (enforced at registration), so it is always
        // present here.
        assert(descriptor.resolve_params_fn().has_value());
        // Validate and normalize int_to_params output before resolving
        // defaults. Missing parameters are allowed; malformed entries are
        // not.
        TypeParameters initial =
            TypeParameters::from_raw(result, descriptor.extension_protocol());
        if (initial.has_error()) continue;
        ResolvedTypeParams tmp = {};
        char rerr[VEF_MAX_ERROR_LEN] = {0};
        if (descriptor.resolve_params_fn()->invoke(initial.str(), &tmp, rerr,
                                                   &result))
          continue;
        TypeParameters candidate =
            TypeParameters::from_raw(result, descriptor.extension_protocol());
        if (!candidate.has_error() && candidate == parameters) {
          name += "(";
          name += std::to_string(n);
          name += ")";
          return name;
        }
      }
    }
  }
  name += "('";
  name += parameters.str();
  name += "')";
  return name;
}

bool GetCustomTypeName(const std::string &extension_name,
                       const std::string &type_name,
                       const std::string &extension_version,
                       const std::string &parameters_json, std::string *out) {
  auto guard = VictionaryClient::instance().get_read_guard();
  const TypeDescriptor *descriptor = guard.type_descriptors().get_committed(
      TypeDescriptorKey(type_name, extension_name, extension_version));
  if (descriptor == nullptr) return true;

  TypeParameters parameters = TypeParameters::from_json(
      parameters_json, descriptor->extension_protocol());
  if (!parameters.validation_error().empty()) return true;

  // Take the name from the TypeContext if it is in the type cache. Otherwise
  // build the name here rather than create the TypeContext. Creating it would
  // publish a new victionary snapshot and since this function is used to fill
  // INFORMATION_SCHEMA.COLUMNS, a single query could do that for all the
  // custom columns in the database.
  const TypeContext *tc = guard.type_contexts().get_committed(
      MakeTypeContextKey(*descriptor, parameters));
  *out = tc != nullptr ? tc->qualified_name()
                       : BuildQualifiedName(*descriptor, parameters);
  return false;
}

bool HasCustomTypeColumns(const List<Create_field> &create_list) {
  for (const Create_field &field : create_list) {
    if (field.custom_type_context != nullptr) {
      return true;
    }
  }
  return false;
}

// Lazily allocate a TypeEncoder for field, reused for all subsequent encodes
// within the table's lifetime.
//
// For regular tables (NO_TMP_TABLE), TABLE::mem_root has the same lifetime as
// the Field clone that caches the encoder pointer, so both are freed together
// when the TABLE is evicted from the table open cache.
//
// For any kind of tmp table use TABLE_SHARE::mem_root, this is where the
// Fields are allocated for most uses of tmp tables. The one exception is
// INTERNAL_TMP_TABLE where the initial Table object's fields are allocated
// from the THD::mem_root, but for these tables the share is destroyed at the
// end of the statement, so the lifetime is correct.
//
// This requires that a field which allocates here lives as long as its TABLE.
// A short-lived copy of a regular table's field (new_field, new_key_field, a
// store_key) does not: each copy would allocate its own encoder on
// TABLE::mem_root, which is freed only when the table leaves the cache, so
// memory grows with every statement. Before storing a value without a custom
// type into such a copy, call EnsureTypeEncoder() on the table's own field, so
// the copy shares its encoder.
static TypeEncoder *GetTypeEncoderFor(Field *field) {
  TypeEncoder *encoder = field->get_type_encoder();
  if (encoder == nullptr) {
    // Only the table's own fields may allocate on TABLE::mem_root (see above).
    assert(field->table->s->tmp_table != NO_TMP_TABLE ||
           field->table->field == nullptr ||
           field->field_index() >= field->table->s->fields ||
           field->table->field[field->field_index()] == field);
    MEM_ROOT &mem_root = (field->table->s->tmp_table == NO_TMP_TABLE)
                             ? field->table->mem_root
                             : field->table->s->mem_root;
    encoder = new (&mem_root) TypeEncoder(field->get_type_context(), mem_root);
    if (encoder == nullptr) {
      my_error(ER_OUTOFMEMORY, MYF(ME_FATALERROR), sizeof(TypeEncoder));
      return nullptr;
    }
    if (encoder->Init()) return nullptr;
    field->set_type_encoder(encoder);
  }
  return encoder;
}

bool EnsureTypeEncoder(Field *field) {
  return GetTypeEncoderFor(field) == nullptr;
}

// Lazily allocate an TypeEncoder for an Item from thd->mem_root. The encoder
// is reused for all subsequent encodes on the same Item within a query.
// Item::cleanup() nulls type_encoder_ between executions (e.g. PS re-exec),
// so the next call after cleanup will allocate a fresh encoder on the new
// thd->mem_root.
static TypeEncoder *GetTypeEncoderFor(Item *item) {
  TypeEncoder *encoder = item->get_type_encoder();
  if (encoder == nullptr) {
    encoder = new (current_thd->mem_root)
        TypeEncoder(item->get_type_context(), *current_thd->mem_root);
    if (encoder == nullptr) {
      my_error(ER_OUTOFMEMORY, MYF(ME_FATALERROR), sizeof(TypeEncoder));
      return nullptr;
    }
    if (encoder->Init()) return nullptr;
    item->set_type_encoder(encoder);
  }
  return encoder;
}

// Put from into utf8mb4 for a type's encode, which parses text and so
// needs to know which charset the bytes are in. Returns from itself when it
// is already utf8mb4, the usual case since that is the default connection
// charset, and otherwise converts it into *converted and returns that.
// Converting does not decide validity: the type still accepts or rejects the
// value.
//
// Returns nullptr with status set on failure: kOom (my_error already called),
// or kBadValue when from is not valid in its own charset. For kBadValue,
// *converted holds what the conversion made of it, to quote in the error.
static const String *ConvertToUtf8mb4(const String &from, String *converted,
                                      EncodeStatus &status) {
  // Already utf8mb4 under any collation, which is the usual case. The encode
  // reads the bytes as text and never consults the collation, so only the
  // character set has to match, and every utf8mb4 collation shares one
  // handler. Asked before needs_conversion(), which compares character sets
  // by name and so reaches a strcmp for any collation other than the
  // utf8mb4_bin converted to.
  if (from.charset()->cset == my_charset_utf8mb4_bin.cset) return &from;
  if (!from.needs_conversion(&my_charset_utf8mb4_bin)) return &from;
  uint errors = 0;
  if (converted->copy(from.ptr(), from.length(), from.charset(),
                      &my_charset_utf8mb4_bin, &errors)) {
    status = EncodeStatus::kOom;  // my_error already called
    return nullptr;
  }
  if (errors != 0) {
    // Malformed in the charset it claims to be; nothing valid to parse.
    status = EncodeStatus::kBadValue;
    return nullptr;
  }
  return converted;
}

// Whether from is in the binary charset. That alone does not make it a value's
// binary form (ValueForm): clients send text in the binary charset too.
static bool InBinaryCharset(const String &from) {
  return from.charset() == &my_charset_bin;
}

// Whether tc's type reads a value's binary form apart from its text form. A
// type from an extension built before VEF_PROTOCOL_5 cannot declare an encode
// from its binary form, so such a value still goes to its encode from text, as
// its bytes, as it did before.
static bool ReadsBinaryForm(const TypeContext &tc) {
  return tc.descriptor()->extension_protocol() >= VEF_PROTOCOL_5;
}

// Raise the error for a value's binary form given to a type that has no encode
// from it. The bytes are not read as text instead, so that a type adding a
// binary form never changes what existing input means.
static void ReportNoBinaryForm(const TypeContext &tc) {
  villagesql_error(
      "Type '%s' has no binary form; pass the value as a character string",
      MYF(0), tc.qualified_name().c_str());
}

// Raise the error for a string in a text charset given to a type whose binary
// form is primary. Such a type reads a string only as its binary form, so text
// goes in only through TYPE::from_string(), as for MySQL's VECTOR.
static void ReportTextForBinaryPrimary(const TypeContext &tc) {
  villagesql_error(
      "Type '%s' takes its binary form; to give text, use %s::from_string()",
      MYF(0), tc.qualified_name().c_str(), tc.type_name().c_str());
}

// How an error message shows a value: a value in the binary charset as the hex
// literal that writes it, so it cannot be mistaken for text; any other value as
// MySQL shows a string. As in MySQL's own messages, a long value shows only its
// start.
static ErrConvString ErrValue(const String &value) {
  if (!InBinaryCharset(value)) return ErrConvString(&value);
  constexpr size_t kMaxBytes = 16;
  char hex[2 + kMaxBytes * 2 + 4] = "0x";
  const size_t len = std::min<size_t>(value.length(), kMaxBytes);
  size_t n = 2 + bin_to_hex_str(hex + 2, sizeof(hex) - 2, value.ptr(), len);
  if (len < value.length()) n += snprintf(hex + n, sizeof(hex) - n, "...");
  return ErrConvString(hex, n);
}

// Which of a type's encodes reads a value. Only a hex or bit literal
// (Item::HEX_BIN_ITEM) is a value's binary form, since its syntax writes the
// bytes themselves; a value is read from its binary form otherwise only through
// TYPE::from_binary(). Any other value is text, also in the binary charset: a
// _binary string, a literal under SET NAMES binary, a parameter bound as a BLOB
// and a VARBINARY column all carry text from clients that send it so. A type
// whose binary form is its primary form (TypeDescriptor::binary_primary())
// reads every value in the binary charset as its binary form instead, and
// rejects a value in any other charset (EncodeByForm()).
enum class ValueForm { kText, kBinary };

// After the warning or error for a bad value of tc's type, push a note naming
// TYPE::from_binary() when the value was text in the binary charset that is not
// valid UTF-8, and the type has a binary form. Such a value was most likely
// meant as the binary form, which is read only from a hex or bit literal or
// through TYPE::from_binary().
static void NoteBinaryFormHint(const TypeContext &tc, const String &value,
                               ValueForm form) {
  if (form != ValueForm::kText || !InBinaryCharset(value) ||
      !ReadsBinaryForm(tc) || !tc.from_binary_op().has_value() ||
      tc.descriptor()->binary_primary()) {
    return;
  }
  push_warning_printf(current_thd, Sql_condition::SL_NOTE,
                      ER_VILLAGESQL_GENERIC_ERROR,
                      "To give the binary form of a %s value, use "
                      "%s::from_binary()",
                      tc.type_name().c_str(), tc.type_name().c_str());
}

// Encode from for owner's custom type, an Item or a Field, in the given form:
// the binary form with the type's encode from it when the type reads that form
// (ReadsBinaryForm()), any other value converted to utf8mb4 first. For a type
// whose binary form is primary (TypeDescriptor::binary_primary()), a value in
// the binary charset is the binary form and a value in any other charset is an
// error; for any other type a value in the binary charset is text, must be
// valid UTF-8, and is never read as the binary form.
// Returns the encoded String*, or nullptr with status saying why, and outcome
// how the encode itself ended. *given is set to the value the type was given,
// held in from or *converted, so an error message can quote the value as the
// user wrote it.
template <typename Owner>
static String *EncodeByForm(Owner *owner, const String &from, ValueForm form,
                            String *converted, const String **given,
                            EncodeOutcome &outcome, EncodeStatus &status) {
  *given = &from;
  TypeEncoder *encoder = GetTypeEncoderFor(owner);
  if (encoder == nullptr) {
    status = EncodeStatus::kOom;  // my_error already called
    return nullptr;
  }
  const TypeContext &tc = *owner->get_type_context();
  const bool reads_binary_form = ReadsBinaryForm(tc);
  if (form == ValueForm::kText && tc.descriptor()->binary_primary()) {
    if (!InBinaryCharset(from)) {
      ReportTextForBinaryPrimary(tc);
      status = EncodeStatus::kErrorRaised;
      return nullptr;
    }
    form = ValueForm::kBinary;
  }
  String *encoded;
  if (form == ValueForm::kBinary && reads_binary_form) {
    if (!encoder->has_binary_encode()) {
      ReportNoBinaryForm(tc);
      status = EncodeStatus::kErrorRaised;
      return nullptr;
    }
    encoded = encoder->encode_binary(from, outcome);
  } else {
    const String *value;
    if (InBinaryCharset(from) && reads_binary_form) {
      // Converting from binary would read each byte as its own character, so
      // the bytes must already be UTF-8. Relabelled so an error message shows
      // them as text.
      if (!from.is_valid_string(&my_charset_utf8mb4_bin)) {
        status = EncodeStatus::kBadValue;
        return nullptr;
      }
      converted->set(from.ptr(), from.length(), &my_charset_utf8mb4_bin);
      value = converted;
    } else {
      value = ConvertToUtf8mb4(from, converted, status);
      if (value == nullptr) {
        if (status == EncodeStatus::kBadValue) *given = converted;
        return nullptr;
      }
    }
    *given = value;
    encoded = encoder->encode(*value, outcome);
  }
  if (encoded == nullptr) {
    if (outcome.invalid_length) {
      villagesql_error("%s", MYF(0), outcome.message);
      status = EncodeStatus::kErrorRaised;
    } else {
      status = EncodeStatus::kBadValue;
    }
  }
  return encoded;
}

// Encode from for item's custom type, as EncodeByForm() does.
static String *EncodeForItem(Item *item, const String &from, ValueForm form,
                             String *converted, const String **given,
                             EncodeStatus &status) {
  EncodeOutcome outcome;
  return EncodeByForm(item, from, form, converted, given, outcome, status);
}

// Push the warning for a value the type would not accept. Consistent with
// MySQL built-in types: the caller decides whether to promote it to an error.
// 'value' is what the converter was given, so the message names what the user
// wrote rather than the bytes their charset encoded it as.
static void ReportBadCustomFieldValue(const Field *field, const String &value) {
  const TypeContext *tc = field->get_type_context();
  THD *thd = current_thd;
  const ErrConvString errmsg = ErrValue(value);
  const Diagnostics_area *da = thd->get_stmt_da();
  push_warning_printf(
      thd, Sql_condition::SL_WARNING, ER_TRUNCATED_WRONG_VALUE_FOR_FIELD,
      ER_THD(thd, ER_TRUNCATED_WRONG_VALUE_FOR_FIELD), tc->type_name().c_str(),
      errmsg.ptr(), field->field_name, da->current_row_for_condition());
}

// Encode from in the given form for field's custom type, as
// EncodeStringForField() does.
static String *EncodeForField(Field *field, const String &from, ValueForm form,
                              EncodeStatus &status) {
  assert(field->has_type_context());

  EncodeOutcome outcome;
  String converted;
  const String *given = nullptr;
  String *encoded =
      EncodeByForm(field, from, form, &converted, &given, outcome, status);
  if (encoded != nullptr) return encoded;
  if (status == EncodeStatus::kOom || status == EncodeStatus::kErrorRaised) {
    return nullptr;
  }

  // set_null() states a value rather than reporting a bad one.
  if (outcome.is_null()) {
    status = EncodeStatus::kNull;
    return nullptr;
  }

  // error() aborts the statement with the extension's own message.
  if (outcome.result_type == VEF_RESULT_ERROR && outcome.has_message()) {
    villagesql_error("%s", MYF(0), outcome.message);
    status = EncodeStatus::kErrorRaised;
    return nullptr;
  }

  // Encoding failed - invalid value for custom type
  // Always push a warning (consistent with MySQL built-in types)
  // Caller decides whether to also promote to error
  // TODO(villagesql-general): an extension's own warning() message is dropped
  // here; only the standard ER_TRUNCATED_WRONG_VALUE_FOR_FIELD (1366) reaches
  // the user.
  ReportBadCustomFieldValue(field, *given);
  NoteBinaryFormHint(*field->get_type_context(), *given, form);
  status = EncodeStatus::kBadValue;
  return nullptr;
}

String *EncodeStringForField(Field *field, const String &from,
                             EncodeStatus &status) {
  return EncodeForField(field, from, ValueForm::kText, status);
}

// Lazily allocate a TypeDecoder for field, reused for all subsequent decodes.
// The decoder pointer is cached on the Field, so it must be freed no later
// than the Field. We pick a MEM_ROOT accordingly:
//
// - NO_TMP_TABLE: use TABLE::mem_root. For cache-managed base tables this is
//   freed with the Field when the TABLE is evicted from the table cache.
//   WARNING: this does not hold for every NO_TMP_TABLE. A caller that builds
//   its own TABLE (e.g. the Item_func_sp result dummy table) is responsible
//   for freeing table->mem_root itself -- see Item_func_sp::cleanup().
// - Tmp tables: use TABLE_SHARE::mem_root. User/CREATE TEMPORARY tables put
//   their Fields there too; optimizer-internal tmp tables put Fields on
//   thd->mem_root instead, but its share and thd->mem_root are both freed at
//   end of statement, so the cached pointer never dangles.
static TypeDecoder *GetTypeDecoderFor(const Field *field) {
  TypeDecoder *decoder = field->get_type_decoder();
  if (decoder == nullptr) {
    MEM_ROOT &mem_root = (field->table->s->tmp_table == NO_TMP_TABLE)
                             ? field->table->mem_root
                             : field->table->s->mem_root;
    decoder = new (&mem_root) TypeDecoder(*field->get_type_context(), mem_root);
    if (decoder == nullptr) {
      my_error(ER_OUTOFMEMORY, MYF(ME_FATALERROR), sizeof(TypeDecoder));
      return nullptr;
    }
    if (decoder->Init()) return nullptr;
    field->set_type_decoder(decoder);
  }
  return decoder;
}

// Lazily allocate a TypeDecoder for an Item from thd->mem_root. The context
// is reused for all subsequent decodes on the same Item within a query.
// Item::cleanup() nulls type_decoder_ between executions (e.g. PS re-exec),
// so the next call after cleanup will allocate a fresh context on the new
// thd->mem_root.
static TypeDecoder *GetTypeDecoderFor(Item *item) {
  TypeDecoder *decoder = item->get_type_decoder();
  if (decoder == nullptr) {
    decoder = new (current_thd->mem_root)
        TypeDecoder(*item->get_type_context(), *current_thd->mem_root);
    if (decoder == nullptr) {
      my_error(ER_OUTOFMEMORY, MYF(ME_FATALERROR), sizeof(TypeDecoder));
      return nullptr;
    }
    if (decoder->Init()) return nullptr;
    item->set_type_decoder(decoder);
  }
  return decoder;
}

bool DecodeStringUncached(const TypeContext &tc, const String &from,
                          String *out) {
  TypeDecoder decoder(tc, *current_thd->mem_root);
  if (decoder.Init()) return true;
  return decoder.decode(pointer_cast<const uchar *>(from.ptr()), from.length(),
                        out, current_thd->variables.max_allowed_packet) !=
         DecodeResult::kSuccess;
}

// Logs a decode failure and reports an error (or warning in IGNORE mode) to
// the client. result must be kInvalidData or kExtensionError.
static void ReportDecodeError(DecodeResult result, const char *column_name,
                              const char *type_name, const uchar *data,
                              size_t len, const char *decoder_error_msg) {
  const ErrConvString value_prefix(pointer_cast<const char *>(data), len,
                                   &my_charset_bin);
  ha_rows row = current_thd->get_stmt_da()->current_row_for_condition();
  const char *label = (result == DecodeResult::kInvalidData)
                          ? "Invalid value in column"
                          : "Extension error decoding column";
  LogVSQL(WARNING_LEVEL, "%s '%s' of type '%s' at row %llu (value: %s): %s",
          label, column_name, type_name, static_cast<unsigned long long>(row),
          value_prefix.ptr(), decoder_error_msg);
  // TODO(villagesql-general): say the decode failed instead of "Invalid value
  // ... check server log for details".
  villagesql_error(
      "%s '%s' of type '%s' at row %llu: check server log for details", MYF(0),
      label, column_name, type_name, static_cast<unsigned long long>(row));
}

bool DecodeStringForField(const Field *field, String *out) {
  if (should_assert_if_false(field->has_type_context())) {
    return true;
  }
  TypeDecoder *decoder = GetTypeDecoderFor(field);
  if (decoder == nullptr) {
    return true;  // OOM, my_error already called
  }
  DecodeResult result =
      decoder->decode(field->data_ptr(), field->data_length(), out,
                      current_thd->variables.max_allowed_packet);
  if (result == DecodeResult::kSuccess) return false;
  ReportDecodeError(result, field->field_name,
                    field->get_type_context()->qualified_name().c_str(),
                    field->data_ptr(), field->data_length(),
                    decoder->last_error_msg());
  return true;
}

bool DecodeStringForItem(Item *item, const String &from, String *out) {
  if (should_assert_if_false(item->has_type_context())) {
    return true;
  }
  TypeDecoder *decoder = GetTypeDecoderFor(item);
  if (decoder == nullptr) {
    return true;  // OOM, my_error already called
  }
  // Extract ptr/len before decode() writes to out: from and *out may alias.
  const uchar *data = pointer_cast<const uchar *>(from.ptr());
  size_t len = from.length();
  DecodeResult result = decoder->decode(
      data, len, out, current_thd->variables.max_allowed_packet);
  if (result == DecodeResult::kSuccess) return false;
  ReportDecodeError(result, item->full_name(),
                    item->get_type_context()->qualified_name().c_str(), data,
                    len, decoder->last_error_msg());
  return true;
}

void AppendFullyQualifiedName(const TypeContext &tc, String *out) {
  const std::string &name = tc.qualified_name();
  // Convert to the output charset. MySQL's dictionary type description uses
  // utf8mb3; the separately stored parameter JSON keeps the full UTF-8 text.
  out->append(name.c_str(), name.length(), type_parameter_collation());
  // A converting append NUL-terminates its worst-case reservation, not the
  // text, so terminate here for callers that use c_ptr().
  (void)out->c_ptr_quick();
}

// Appends "extension_name.name", quoting each half.
static void AppendQualifiedIndexName(const THD *thd,
                                     const std::string &extension,
                                     const std::string &name, String *out) {
  append_identifier(thd, out, extension.c_str(), extension.length());
  out->append('.');
  append_identifier(thd, out, name.c_str(), name.length());
}

static void AppendIndexParamValue(const char *value, String *out) {
  const size_t len = strlen(value);
  bool numeric = len > 0;
  // std::isdigit() takes an int that must be representable as unsigned char;
  // a plain char is signed here, so a non-ASCII byte would pass a negative
  // value and the behavior would be undefined.
  for (size_t i = 0; i < len && numeric; i++)
    numeric = std::isdigit(static_cast<unsigned char>(value[i]));

  if (numeric)
    out->append(value, len);
  else
    append_unescaped(out, value, len);
}

void AppendCustomIndexProfile(const THD *thd,
                              const IndexProfileDescriptor *profile,
                              String *out) {
  if (profile == nullptr) return;

  out->append(' ');
  AppendQualifiedIndexName(thd, profile->extension_name(),
                           profile->profile_name(), out);
}

void AppendCustomIndexType(const THD *thd, const IndexContext *index_ctx,
                           String *out) {
  if (index_ctx == nullptr) return;

  out->append(STRING_WITH_LEN(" USING EXTENDED("));
  AppendQualifiedIndexName(thd, index_ctx->extension_name(),
                           index_ctx->index_type_name(), out);
  out->append(')');

  const TypeParameters &params = index_ctx->parameters();
  if (params.empty()) return;

  out->append(STRING_WITH_LEN(" WITH ("));
  for (unsigned int i = 0; i < params.count(); i++) {
    if (i != 0) out->append(STRING_WITH_LEN(", "));
    const char *key = params.key_data()[i];
    append_identifier(thd, out, key, strlen(key));
    out->append(STRING_WITH_LEN(" = "));
    AppendIndexParamValue(params.value_data()[i], out);
  }
  out->append(')');
}

void SetItemCustomType(Item *item, const TypeContext *tc) {
  item->set_type_context(tc);
  if (tc == nullptr) return;
  item->set_data_type(tc->field_type());
  item->max_length = static_cast<uint32>(tc->field_buffer_length());
}

bool InjectAndEncodeCustomType(Item *item, const TypeContext &tc) {
  if (item->has_type_context()) {
    // We already got one, you see?
    // Make sure they are compatible!
    return !item->get_type_context()->is_compatible_with(tc);
  }

  // Set the type context
  item->set_type_context(const_cast<TypeContext *>(&tc));

  // The rest of the function is for string, hex and bit literals only, since
  // we may need to re-encode them to the custom type's representation.
  if (item->type() != Item::STRING_ITEM && item->type() != Item::HEX_BIN_ITEM)
    return false;

  // Encode the literal's value
  auto *literal = down_cast<Item_basic_constant *>(item);
  String tmp_buf;
  String *str_val = literal->val_str(&tmp_buf);
  if (str_val == nullptr) {
    return false;  // NULL value, nothing to encode
  }

  EncodeStatus status = EncodeStatus::kBadValue;
  String converted;
  const String *given = nullptr;
  const ValueForm form = item->type() == Item::HEX_BIN_ITEM ? ValueForm::kBinary
                                                            : ValueForm::kText;
  String *encoded =
      EncodeForItem(item, *str_val, form, &converted, &given, status);
  if (encoded == nullptr) {
    if (status == EncodeStatus::kBadValue) {
      const ErrConvString errmsg = ErrValue(*given);
      my_error(ER_WRONG_VALUE, MYF(0), tc.type_name().c_str(), errmsg.ptr());
      NoteBinaryFormHint(tc, *given, form);
    }
    return true;
  }

  // The rewritten literal contains opaque bytes, not its original text.
  literal->set_str_value(encoded);
  literal->collation.set(&my_charset_bin, literal->collation.derivation);
  literal->max_length = encoded->length();
  return false;
}

// Append binary as a hex literal, as Item_hex_string::print does: "0x...", or
// X'' when empty, which "0x" alone would not parse as.
static bool AppendHexLiteral(const String &binary, String *out) {
  if (binary.length() == 0) return out->append(STRING_WITH_LEN("X''"));
  const size_t start = out->length();
  const size_t hex_len = binary.length() * 2;
  if (out->reserve(2 + hex_len + 1)) return true;  // my_error already called
  out->append(STRING_WITH_LEN("0x"));
  bin_to_hex_str(out->ptr() + start + 2, hex_len + 1, binary.ptr(),
                 binary.length());
  out->length(start + 2 + hex_len);
  return false;
}

bool CustomValueToHexLiteral(const Field *field, String *value) {
  // A failed decode leaves value empty in the field's charset, which is binary.
  if (current_thd->is_error()) return false;
  // In the binary charset means in the binary form (PrimaryFormCharset()).
  if (!field->has_type_context() || value->charset() != &my_charset_bin) {
    return false;
  }
  String hex;
  if (AppendHexLiteral(*value, &hex) || value->copy(hex)) value->length(0);
  return true;
}

void PrintEncodedLiteral(const TypeContext &tc, const String &encoded,
                         enum_query_type query_type, String *out) {
  String decoded;
  if (DecodeStringUncached(tc, encoded, &decoded)) {
    //  TODO(villagesql-general): Make this error observable.
    out->append("'<error decoding value>'");
    return;
  }
  // In the binary charset means in the binary form (PrimaryFormCharset()).
  if (decoded.charset() == &my_charset_bin) {
    if (AppendHexLiteral(decoded, out)) {
      out->append("'<error decoding value>'");
    }
    return;
  }
  out->append('\'');
  if (query_type & QT_TO_SYSTEM_CHARSET) {
    // Escaped and converted as Item_string::print does for a literal without
    // an introducer.
    convert_and_print(&decoded, out, system_charset_info);
  } else if (query_type & QT_TO_ARGUMENT_CHARSET) {
    convert_and_print(&decoded, out, out->charset());
  } else {
    decoded.print(out);
  }
  out->append('\'');
}

int CustomMemCompare(const Item *item, const uchar *data1, size_t len1,
                     const uchar *data2, size_t len2, size_t min_len,
                     bool reverse) {
  int res;

  // Use custom comparison for custom types
  if (item != nullptr && item->has_type_context()) {
    auto *tc = item->get_type_context();
    auto result = CompareCustomType(*tc, data1, len1, data2, len2);
    res = reverse ? -result : result;
  } else {
    res = memcmp(data1, data2, min_len);
  }

  return res;
}

std::optional<size_t> TryComputeHash(const TypeContext &tc, const uchar *data,
                                     size_t len) {
  const auto &hash_op = tc.hash_op();
  if (!hash_op.has_value()) return std::nullopt;
  return hash_op->invoke(data, len);
}

// LEX::has_udf() is what makes Prepared_statement::execute_loop prepare a
// statement again at every EXECUTE. A classic UDF sets it while parsing; a VDF
// sets it through here only when the statement needs it.
void MarkVdfStatementForReprepare(THD *thd) { thd->lex->set_has_udf(); }

bool DeferUntilReprepare(THD *thd) {
  if (!thd->stmt_arena->is_stmt_prepare() || thd->stmt_arena->is_repreparing)
    return false;
  MarkVdfStatementForReprepare(thd);
  return true;
}

// At the first PREPARE we might not yet know all the type params of the custom
// types in the statement. That's OK: they are resolved at EXECUTE, when the
// statement is prepared again with the bound values. So at the first PREPARE,
// when one side's params are unknown, it is enough that the base types
// match. E.g. in `WHERE v = TVECTOR::from_string(?)`, with `v` a
// TVECTOR(3) column, the right side is a TVECTOR with unknown params until
// EXECUTE. It is accepted at PREPARE, and at EXECUTE a value of another
// dimension, e.g. '[1,2]', is rejected.
// Params can also be unknown without a ?, e.g. TVECTOR::from_string(s) with a
// column s. Accepting those at PREPARE too is deliberate: EXECUTE prepares the
// statement again and rejects them there, with the same error as without a
// prepared statement.
static bool CompatibleWhileResolving(const TypeContext &a,
                                     const TypeContext &b) {
  if (a.is_compatible_with(b)) return true;
  return (a.is_unknown() || b.is_unknown()) &&
         a.key().descriptor_key() == b.key().descriptor_key() &&
         DeferUntilReprepare(current_thd);
}

bool MaybeValidateUnionTypeCompatibility(Item *accumulator, Item *item) {
  const TypeContext *accumulator_tc = accumulator->get_type_context();
  const TypeContext *item_tc = item->get_type_context();

  // If neither has a custom type, no validation needed
  if (accumulator_tc == nullptr && item_tc == nullptr) {
    return false;
  }

  if (accumulator_tc == nullptr && item_tc != nullptr) {
    // First join: accumulator has no custom type yet, but incoming item does
    // Copy type context to accumulator for next join
    accumulator->set_type_context(item_tc);
  } else if (item_tc == nullptr && accumulator_tc != nullptr) {
    // Accumulated type has custom, but incoming doesn't
    // Allow NULL items (they are compatible with any type including custom)
    if (item->type() == Item::NULL_ITEM) {
      return false;
    }
    // Other non-custom types are incompatible
    villagesql_error("Cannot use UNION with mixed custom and non-custom types",
                     MYF(0));
    return true;
  } else if (accumulator_tc != nullptr && item_tc != nullptr &&
             !CompatibleWhileResolving(*accumulator_tc, *item_tc)) {
    // Both have custom types but they're incompatible
    villagesql_error(
        "Cannot use UNION with different custom types '%s' and '%s'", MYF(0),
        accumulator_tc->qualified_name().c_str(),
        item_tc->qualified_name().c_str());
    return true;
  }
  // Otherwise: both have same custom type - OK

  return false;  // success
}

bool MaybeValidateAndCastCustomTypeComparison(Item &left, Item &right,
                                              const char *operation_name) {
  const TypeContext *lhs_tc = left.get_type_context();
  const TypeContext *rhs_tc = right.get_type_context();

  // If neither has a custom type, no validation needed
  if (lhs_tc == nullptr && rhs_tc == nullptr) {
    return false;
  }

  // Case 1: Both sides have custom types
  if (lhs_tc != nullptr && rhs_tc != nullptr) {
    if (!CompatibleWhileResolving(*lhs_tc, *rhs_tc)) {
      villagesql_error("Cannot compare types %s and %s in %s", MYF(0),
                       lhs_tc->qualified_name().c_str(),
                       rhs_tc->qualified_name().c_str(), operation_name);
      return true;
    }
    return false;
  }

  // Case 2: One side is custom, the other is not
  const TypeContext *tc = (lhs_tc != nullptr) ? lhs_tc : rhs_tc;
  Item *non_custom_arg = (lhs_tc != nullptr) ? &right : &left;

  // Try to cast string/null literals to custom type
  if (TryImplicitCastToCustom(non_custom_arg, *tc)) {
    return true;  // Error during cast
  }

  // If still not custom after trying to cast, it's incompatible
  if (!non_custom_arg->has_type_context()) {
    villagesql_error(
        "Unable to implicitly cast a non-custom type during compare with a "
        "custom type in %s",
        MYF(0), operation_name);
    return true;
  }

  return false;
}

const TypeContext *GetCompatibleCustomType(const Item &item1,
                                           const Item &item2) {
  bool has_custom1 = item1.has_type_context();
  bool has_custom2 = item2.has_type_context();

  // If neither has custom types, no custom comparison needed
  if (!has_custom1 && !has_custom2) {
    return nullptr;
  }

  // If only one has custom type, return that one's context for comparison
  if (has_custom1 && !has_custom2) {
    return item1.get_type_context();
  }
  if (!has_custom1 && has_custom2) {
    return item2.get_type_context();
  }

  // Both have custom types - check compatibility
  auto *tc1 = item1.get_type_context();
  auto *tc2 = item2.get_type_context();

  if (tc1->is_compatible_with(*tc2)) {
    return tc1;  // Compatible - return either one
  }

  return nullptr;  // Incompatible custom types
}

bool CanStoreInCustomField(const Item *item, const Field *field) {
  assert(field->has_type_context());

  // If item also has custom type context, check compatibility
  if (item->has_type_context()) {
    return item->get_type_context()->is_compatible_with(
        *field->get_type_context());
  }

  // For non-custom items storing into custom fields:
  // Allow string literals and simple values - let the custom type's encoding
  // function validate the actual format
  switch (item->type()) {
    case Item::STRING_ITEM:
    // A hex or bit literal is a binary string;
    // Item_hex_string::save_in_field_inner encodes it.
    case Item::HEX_BIN_ITEM:
    case Item::NULL_ITEM:
    case Item::DEFAULT_VALUE_ITEM:
      return true;
    case Item::PARAM_ITEM: {
      // Only a parameter carrying string bytes can be encoded; an integer,
      // real, decimal or temporal value would reach the field in its own
      // representation, never the type's. Bytes streamed with
      // mysql_stmt_send_long_data() arrive as one string value, and NULL is
      // stored as NULL, subject to the column's nullability.
      switch (down_cast<const Item_param *>(item)->param_state()) {
        case Item_param::NULL_VALUE:
        case Item_param::STRING_VALUE:
        case Item_param::LONG_DATA_VALUE:
          return true;
        default:
          return false;
      }
    }
    case Item::FUNC_ITEM: {
      // Block functions, mostly, but let some through.
      auto *func = down_cast<const Item_func *>(item);
      switch (func->functype()) {
        case Item_func::GUSERVAR_FUNC:
          // Allow user variables (@var) to be converted from string to custom
          // Note: they are treated as FUNC_ITEMs
          // Sample: INSERT INTO t1 (complex_val) VALUES (@var)
          return true;
        default:
          return false;
      }
      return false;
    }
    case Item::FIELD_ITEM: {
      // Allow string fields without custom type context to be implicitly cast.
      // This enables CTEs and subqueries with string literals to work:
      // INSERT INTO t1 WITH cte AS (SELECT '(1,2)' AS val) SELECT * FROM cte
      if (!item->has_type_context() && item->result_type() == STRING_RESULT) {
        return true;
      }
      return false;
    }
    default:
      // Block expressions, and other complex item types
      // These should be caught and result in ER_WRONG_VALUE_FOR_TYPE
      return false;
  }

  return false;
}

// Report that a value of custom type tc, shown as value, cannot be stored in
// field without an explicit conversion.
static void ReportTypeMismatch(const TypeContext &tc, const String &value,
                               const Field *field) {
  // Reading the value failed and has already reported why.
  if (current_thd->is_error()) return;
  const ErrConvString errmsg = ErrValue(value);
  villagesql_error(
      "Type mismatch. Use explicit conversion of %s value '%s' for column "
      "'%s' at row %ld",
      MYF(0), tc.type_name().c_str(), errmsg.ptr(), field->field_name,
      current_thd->get_stmt_da()->current_row_for_condition());
}

type_conversion_status StoreCustomValueInNonCustomField(Item *item,
                                                        Field *field,
                                                        bool no_conversions) {
  assert(item->has_type_context() && !field->has_type_context());
  String str_value;
  String *value = item->val_external_str(&str_value);
  if (current_thd->is_error()) return TYPE_ERR_BAD_VALUE;
  if (value == nullptr) {
    return set_field_to_null_with_conversions(field, no_conversions);
  }
  ReportTypeMismatch(*item->get_type_context(), *value, field);
  return TYPE_ERR_BAD_VALUE;
}

bool ValidateAndReportCustomFieldStore(const Item *item, const Field *field) {
  assert(field->has_type_context());

  // Check if the item can be stored in the custom field
  if (CanStoreInCustomField(item, field)) {
    return false;  // Success
  }

  // Validation failed - generate appropriate error message
  // Use val_external_str() to get a human-readable value: for custom type items
  // this decodes the binary representation; for others it behaves like val_str.
  String str_value;
  String *item_str = const_cast<Item *>(item)->val_external_str(&str_value);
  ErrConvString errmsg("<null>", 6);
  if (item_str != nullptr) {
    // val_str() gives a number's digits in the binary charset, so only a
    // string's value can be a binary value to show as hex.
    if (item->result_type() == STRING_RESULT)
      errmsg = ErrValue(*item_str);
    else
      errmsg = ErrConvString(item_str->ptr(), item_str->length());
  }
  const THD *thd = current_thd;
  const Diagnostics_area *da = thd->get_stmt_da();

  // Check if this is a string-returning function (not a VDF)
  bool is_string_function = false;
  if (item->type() == Item::FUNC_ITEM || item->type() == Item::COND_ITEM ||
      item->type() == Item::SUM_FUNC_ITEM) {
    if (item->result_type() == STRING_RESULT) {
      // Check if it's a VDF/UDF (which are allowed)
      bool is_vdf = false;
      if (item->type() == Item::FUNC_ITEM) {
        const Item_func *func = down_cast<const Item_func *>(item);
        is_vdf = (func->functype() == Item_func::UDF_FUNC);
      }
      if (!is_vdf) {
        is_string_function = true;
      }
    }
  }

  if (is_string_function) {
    // Better error for string expressions like CONCAT
    villagesql_error(
        "Incorrect %s value: cannot implicitly cast string expression. Use "
        "explicit conversion for column '%s' at row %ld",
        MYF(0), field->get_type_context()->type_name().c_str(),
        field->field_name, da->current_row_for_condition());
  } else if (item->has_type_context() ||
             item->type() == Item::INSERT_VALUE_ITEM) {
    StringBuffer<SchemaManager::kMaxQualifiedTypeNameLen> src_type_str;
    if (item->has_type_context()) {
      src_type_str.append(item->get_type_context()->qualified_name().c_str());
    } else {
      down_cast<const Item_field *>(item)->field->sql_type(src_type_str);
    }
    villagesql_error(
        "Cannot implicitly cast from %s to %s for column '%s' at row %ld",
        MYF(0), src_type_str.c_ptr(),
        field->get_type_context()->qualified_name().c_str(), field->field_name,
        da->current_row_for_condition());
  } else {
    // Generic error for other cases (invalid format, etc.)
    villagesql_error("Incorrect %s value: '%s' for column '%s' at row %ld",
                     MYF(0), field->get_type_context()->type_name().c_str(),
                     errmsg.ptr(), field->field_name,
                     da->current_row_for_condition());
  }

  return true;  // Error
}

// Returns true, without writing to `to`, if `to` is not a VARCHAR field.
static bool CopyCustomToCustomField(const Field *from, Field *to) {
  // Both fields have the same custom type. Copy binary data directly.
  // Handle potential length_bytes differences (VARCHAR(255) vs VARCHAR(65535)).
  // Note: from->data_length() decodes the length and from->data_ptr() returns
  // a pointer to the data (skipping the length prefix). But to->field_ptr()
  // returns the start of the field including the length prefix area, so we must
  // manually encode the length prefix.
  assert(from->get_type_context()->is_compatible_with(*to->get_type_context()));
  assert(from->get_type_context()->descriptor()->implementation_type() ==
         MYSQL_TYPE_VARCHAR);
  assert(to->get_type_context()->descriptor()->implementation_type() ==
         MYSQL_TYPE_VARCHAR);
  // A custom value is only ever copied into a VARCHAR field. Any other field,
  // e.g. a BLOB in an internal temp table, has a different layout and would be
  // corrupted by the writes below.
  // TODO(villagesql-blob): handle BLOB fields once custom types can use blobs
  // as their underlying storage.
  if (should_assert_if_true(to->real_type() != MYSQL_TYPE_VARCHAR)) {
    LogVSQL(ERROR_LEVEL,
            "Cannot copy custom type %s value into field '%s' of type %d",
            to->get_type_context()->type_name().c_str(), to->field_name,
            static_cast<int>(to->real_type()));
    return true;
  }
  const size_t data_len = from->data_length();
  const uint32 to_length_bytes =
      down_cast<const Field_varstring *>(to)->get_length_bytes();
  const uchar *from_data = from->data_ptr();
  uchar *to_ptr = to->field_ptr();

  // Write length prefix (1 or 2 bytes) to destination
  if (to_length_bytes == 1) {
    to_ptr[0] = static_cast<uchar>(data_len);
  } else {
    int2store(to_ptr, static_cast<uint16>(data_len));
  }

  // Ensure data fits in destination field. Compatible TypeContexts share the
  // same persisted_length (parameters are part of the key), so from and to
  // have matching field_length, and data_len <= from->field_length holds by
  // construction.
  assert(data_len <= to->field_length);
  // Copy the binary data
  memcpy(to_ptr + to_length_bytes, from_data, data_len);
  return false;
}

static void do_field_custom_to_custom(Copy_field *, const Field *from,
                                      Field *to) {
  if (CopyCustomToCustomField(from, to)) {
    villagesql_check_error_log();
  }
}

static void do_field_custom_to_string(Copy_field *, const Field *from,
                                      Field *to) {
  assert(from->has_type_context());
  // Custom → non-custom string: decode to string representation.
  // NULL is handled outside this function
  // TODO(villagesql-performance): evaluate something more performant
  String buf;
  from->val_external_str(&buf);
  to->store(buf.ptr(), buf.length(), buf.charset());
}

FieldCopyFunc *GetCopyFunc(const Field *from [[maybe_unused]],
                           const Field *to) {
  assert(from->has_type_context());
  if (to->has_type_context()) {
    // TODO(villagesql-performance): split to targeted copy functions
    return do_field_custom_to_custom;
  }
  return do_field_custom_to_string;
}

bool TryCopyCustomTypeField(const Field *from, Field *to) {
  assert(from->has_type_context());

  // If target doesn't have a custom type, or custom types do not match,
  // this is an incompatible conversion.
  if (!to->has_type_context() ||
      !from->get_type_context()->is_compatible_with(*to->get_type_context())) {
    StringBuffer<MAX_FIELD_WIDTH> result(from->charset());
    result.length(0U);
    from->val_external_str(&result);
    ReportTypeMismatch(*from->get_type_context(), result, to);
    return false;
  }
  if (CopyCustomToCustomField(from, to)) {
    villagesql_check_error_log();
  }
  return false;
}

type_conversion_status HandleFailedEncode(Field *field, EncodeStatus status,
                                          bool no_conversions) {
  switch (status) {
    case EncodeStatus::kNull:
      return set_field_to_null_with_conversions(field, no_conversions);
    case EncodeStatus::kOom:
      return TYPE_ERR_OOM;
    case EncodeStatus::kErrorRaised:
      return TYPE_ERR_BAD_VALUE;
    case EncodeStatus::kBadValue:
      break;
  }
  // A warning for the bad value is already pushed. Store the type's intrinsic
  // default so the row reads back if it survives, as a built-in stores 0 or ''
  // for a value it cannot parse; nullability does not enter into it. A failure
  // here has reported itself, so pass its status on.
  const type_conversion_status store_stat =
      StoreCustomFieldIntrinsicDefault(field);
  return store_stat != TYPE_OK ? store_stat : TYPE_ERR_BAD_VALUE;
}

type_conversion_status TryEncodeStringFieldToCustom(Field *from_field,
                                                    Field *to_field) {
  assert(!from_field->has_type_context());
  assert(to_field->has_type_context());

  String str_buffer;
  String *str = from_field->val_str(&str_buffer);
  if (str == nullptr) {
    return set_field_to_null_with_conversions(to_field, false);
  }

  EncodeStatus status = EncodeStatus::kBadValue;
  String *encoded = EncodeStringForField(to_field, *str, status);
  if (encoded == nullptr) {
    return HandleFailedEncode(to_field, status, false);
  }

  to_field->set_notnull();
  return to_field->store(encoded->ptr(), encoded->length(), &my_charset_bin);
}

// The charset a parameter's bytes are in. set_str() labels them binary, and
// convert_value() relabels them (converting if needed) only for a
// string-typed parameter. Bytes still labelled binary are in the charset they
// arrived in, collation_source(). A custom type's encode reads them as text,
// so it needs that charset.
static const String ParamValueInItsCharset(const Item_param *param,
                                           const String &str_value) {
  const CHARSET_INFO *cs = str_value.charset() == &my_charset_bin
                               ? param->collation_source()
                               : str_value.charset();
  return String(str_value.ptr(), str_value.length(), cs);
}

// Encode value in the given form and store it in field, a custom type field.
static type_conversion_status EncodeAndStoreToCustomField(const String &value,
                                                          ValueForm form,
                                                          Field *field) {
  EncodeStatus status = EncodeStatus::kBadValue;
  String *encoded = EncodeForField(field, value, form, status);
  if (encoded == nullptr) {
    return HandleFailedEncode(field, status, false);
  }
  return field->store(encoded->ptr(), encoded->length(), &my_charset_bin);
}

type_conversion_status EncodeAndStoreBinaryFormToCustomField(
    const String &value, Field *field) {
  return EncodeAndStoreToCustomField(value, ValueForm::kBinary, field);
}

type_conversion_status ParamEncodeAndStoreCustomField(const Item_param *param,
                                                      const String &str_value,
                                                      Field *field) {
  return EncodeAndStoreToCustomField(ParamValueInItsCharset(param, str_value),
                                     ValueForm::kText, field);
}

String *EncodeStringForCustomParam(Item_param *param, const String &str_value,
                                   bool &null_value) {
  const String value = ParamValueInItsCharset(param, str_value);
  EncodeStatus status = EncodeStatus::kBadValue;
  String converted;
  const String *given = nullptr;
  String *encoded =
      EncodeForItem(param, value, ValueForm::kText, &converted, &given, status);
  if (encoded == nullptr) {
    if (status == EncodeStatus::kBadValue) {
      // Invalid value for custom type
      const TypeContext *tc = param->get_type_context();
      const ErrConvString errmsg = ErrValue(*given);
      villagesql_error("Incorrect %s value: '%s' for parameter '%s'", MYF(0),
                       tc->qualified_name().c_str(), errmsg.ptr(),
                       param->item_name.ptr());
      NoteBinaryFormHint(*tc, *given, ValueForm::kText);
    }
    // kErrorRaised has already raised its own diagnostic.
    // Signal "no string" to val_str() the usual way.
    null_value = true;
    return nullptr;
  }
  return encoded;
}

bool MaybeSetOutParamCustomType(THD *thd, Item_param *param, Item *proc_var,
                                const CHARSET_INFO *text_cs) {
  const TypeContext *tc = proc_var->get_type_context();
  if (tc == nullptr) return false;

  // set_str() labelled the text binary, and collation_source() reflects what
  // the user variable held before the CALL (not set if it was not a string),
  // so put the text's real charset back for the encode in val_str().
  // TODO(villagesql-general): with the binary protocol (C API), OUT params go
  // to the client through Protocol_binary::send_parameters(), and the ? now
  // has the custom type. Check with a binary-protocol client test whether the
  // client gets the text or the encoded bytes.
  param->str_value_ptr.set_charset(text_cs);
  param->collation.set(text_cs, DERIVATION_COERCIBLE);

  // The procedure's own reference to the type ends with the procedure, so
  // take one that lasts until the end of the statement.
  auto &vclient = VictionaryClient::instance();
  auto guard = vclient.get_read_guard();
  const TypeContext *held =
      guard.type_contexts().acquire(tc->key(), *thd->mem_root);
  if (held == nullptr) {
    if (!thd->is_error()) {
      villagesql_error("Type '%s' is not available", MYF(0),
                       tc->qualified_name().c_str());
    }
    return true;
  }
  param->set_type_context(held);
  return false;
}

void MaybeClearOutParamTypeContext(Item_param *param) {
  // Only a CALL's OUT or INOUT `?` has the info, and its type comes only from
  // MaybeSetOutParamCustomType.
  if (param->get_out_param_info() != nullptr) param->set_type_context(nullptr);
}

type_conversion_status StoreCustomFieldIntrinsicDefault(Field *field) {
  assert(field->has_type_context());
  const TypeContext &tc = *field->get_type_context();
  const unsigned char *cached_buffer = tc.intrinsic_default_buffer();
  if (cached_buffer == nullptr) {
    // Protocol-1 types have no intrinsic default; callers should not reach
    // here.
    villagesql_error("Type '%s' has no intrinsic default", MYF(0),
                     tc.qualified_name().c_str());
    return TYPE_ERR_BAD_VALUE;
  }
  const size_t cached_size = tc.intrinsic_default_size();
  // Fixed-length types store exactly persisted_length bytes; variable-length
  // types store any non-empty value up to the field's max capacity.
  assert(tc.is_variable_length()
             ? cached_size > 0 &&
                   cached_size <= static_cast<size_t>(tc.field_buffer_length())
             : cached_size == static_cast<size_t>(tc.persisted_length()));

  field->set_notnull();
  return field->store(reinterpret_cast<const char *>(cached_buffer),
                      cached_size, &my_charset_bin);
}

bool LoadEncodeAndStoreCustomField(THD *thd, Field *field,
                                   const String &input_str) {
  EncodeStatus status = EncodeStatus::kBadValue;
  String *encoded = EncodeStringForField(field, input_str, status);
  if (encoded != nullptr) {
    field->store(encoded->ptr(), encoded->length(), &my_charset_bin);
    return false;
  }
  switch (status) {
    case EncodeStatus::kNull:
      // Mirror a literal \N in the input: mark the field NULL so the
      // row-level check reports ER_WARN_NULL_TO_NOTNULL once the row is
      // complete. Storing a value here instead would satisfy that check and
      // let a NOT NULL column through.
      //
      // Report it here instead when that check will not: under IGNORE, which
      // keeps the row whatever the check finds, and when the field is not
      // tmp-nullable. LOAD XML arrives that way, since it runs no row-level
      // check and marks nothing tmp-nullable.
      if (!field->is_nullable() &&
          (thd->lex->is_ignore() || !field->is_tmp_nullable())) {
        // Warn and default the column, as the row-level check would have.
        if (StoreCustomFieldIntrinsicDefault(field) != TYPE_OK) return true;
        field->set_warning(Sql_condition::SL_WARNING, ER_WARN_NULL_TO_NOTNULL,
                           1);
        return false;
      }
      field->set_null();
      return false;
    case EncodeStatus::kOom:
    case EncodeStatus::kErrorRaised:
      return true;
    case EncodeStatus::kBadValue:
      break;
  }
  // EncodeStringForField pushed ER_TRUNCATED_WRONG_VALUE_FOR_FIELD as a
  // warning. In strict mode the statement's Strict_error_handler raised it as
  // an error, so the row fails here.
  if (thd->is_error()) return true;
  // Otherwise the row survives, so store the intrinsic default, mirroring the
  // 0 or '' a built-in stores for a bad value.
  return StoreCustomFieldIntrinsicDefault(field) != TYPE_OK;
}

bool CanImplicitlyCastToCustom(const Item *item) {
  if (item->has_type_context()) return false;

  // Allow string, hex or bit, and null literals
  if (item->type() == Item::STRING_ITEM || item->type() == Item::HEX_BIN_ITEM ||
      item->type() == Item::NULL_ITEM) {
    return true;
  }

  // Allow prepared statement parameters (needed for PS support)
  if (item->type() == Item::PARAM_ITEM) {
    return true;
  }

  // Block everything else
  return false;
}

bool TryImplicitCastToCustom(Item *item, const TypeContext &tc) {
  if (CanImplicitlyCastToCustom(item)) {
    return InjectAndEncodeCustomType(item, tc);
  }
  return false;
}

static bool AllArgsCompatible(Item_func *func) {
  // Only check that all custom-typed args are mutually compatible. Non-custom
  // args (string literals, integers, etc.) are left for the comparison
  // function's own fix_fields to cast or reject with the proper error message.
  const TypeContext *any_tc = nullptr;
  for (uint i = 0; i < func->arg_count; i++) {
    if (func->get_arg(i)->has_type_context()) {
      any_tc = func->get_arg(i)->get_type_context();
      break;
    }
  }
  for (uint i = 1; any_tc && i < func->arg_count; i++) {
    auto *tc = func->get_arg(i)->get_type_context();
    if (!tc) continue;  // not yet custom-typed, skip
    if (!CompatibleWhileResolving(*any_tc, *tc)) {
      villagesql_error("Cannot compare types %s and %s in %s", MYF(0),
                       any_tc->qualified_name().c_str(),
                       tc->qualified_name().c_str(), func->func_name());
      return false;
    }
  }
  return true;
}

// Check that THEN/ELSE args of CASE are compatible custom types.
// CASE args are: WHEN at even indices (0, 2, ...), THEN at odd indices (1, 3,
// ...) plus optional first_expr and else_expr. We only check THEN/ELSE result
// values.
static bool CaseArgsCompatible(Item_func *func) {
  auto *case_func = down_cast<Item_func_case *>(func);
  uint ncases = case_func->get_ncases();
  int else_expr_num = case_func->get_else_expr_num();

  // Collect THEN args (odd indices) and ELSE arg
  std::vector<Item *> result_args;
  for (uint i = 1; i < ncases; i += 2) {
    result_args.push_back(func->get_arg(i));
  }
  if (else_expr_num != -1) {
    result_args.push_back(func->get_arg(else_expr_num));
  }

  if (result_args.empty()) {
    return true;
  }

  // Check if any THEN/ELSE has a custom type. If none do, we're just
  // switching on a custom type (simple CASE) with non-custom results - allowed.
  bool has_custom_result = false;
  for (Item *arg : result_args) {
    if (arg->has_type_context()) {
      has_custom_result = true;
      break;
    }
  }
  if (!has_custom_result) {
    return true;  // No custom types in results, allow
  }

  // If returning custom type, all THEN/ELSE must be compatible custom types
  if (!result_args.back()->has_type_context()) {
    villagesql_error(ER_INCOMPARABLE_TYPES, MYF(0), func->func_name());
    return false;
  }
  for (size_t i = result_args.size() - 1; i >= 1; --i) {
    auto *tc0 = result_args[i - 1]->get_type_context();
    auto *tc1 = result_args[i]->get_type_context();
    if (!tc0) {
      villagesql_error(ER_INCOMPARABLE_TYPES, MYF(0), func->func_name());
      return false;
    }
    if (!CompatibleWhileResolving(*tc0, *tc1)) {
      villagesql_error(ER_INCOMPATIBLE_TYPES, MYF(0),
                       tc0->qualified_name().c_str(),
                       tc1->qualified_name().c_str());
      return false;
    }
  }
  return true;
}

bool IsFuncAllowedWithCustom(THD *thd [[maybe_unused]], Item_func *func,
                             const TypeContext &tc) {
  // Allow comparison between same custom types
  switch (func->functype()) {
    case Item_func::EQ_FUNC:
    case Item_func::NE_FUNC:
    case Item_func::LT_FUNC:
    case Item_func::LE_FUNC:
    case Item_func::GE_FUNC:
    case Item_func::GT_FUNC:
    case Item_func::EQUAL_FUNC:
      assert(2 == func->arg_count);
      return AllArgsCompatible(func);
    case Item_func::BETWEEN:
      assert(3 == func->arg_count);
      return AllArgsCompatible(func);
    case Item_func::CASE_FUNC:
      return CaseArgsCompatible(func);
    case Item_func::IN_FUNC:
      return AllArgsCompatible(func);
    case Item_func::UDF_FUNC: {
      // VDFs (VillageSQL Defined Functions) explicitly declare their parameter
      // types in the function signature, so we allow mixed custom/non-custom
      // types. The VDF handler validates types at invocation time.
      auto *udf_func_item = down_cast<Item_udf_func *>(func);
      if (udf_func_item->is_vdf()) {
        return true;  // VDFs handle their own type validation
      }
      // Regular UDFs cannot handle custom types - only VDFs can
      my_error(ER_WRONG_USAGE, MYF(0), func->func_name(),
               tc.type_name().c_str());
      return false;
    }
    case Item_func::FUNC_SP:
      // A stored function's parameters are typed: each argument is checked
      // when it is stored into its parameter, as for a procedure.
      return true;
    // Allow pass-through functions that don't interpret the custom value
    case Item_func::ISNULL_FUNC:
    case Item_func::ISNOTNULL_FUNC:
    case Item_func::ISNOTNULLTEST_FUNC:  // internal, used in ALL/ANY subqueries
    case Item_func::SUSERVAR_FUNC:       // SET @var := custom_value
    case Item_func::GUSERVAR_FUNC:       // GET @var
      return true;
    default:
      // Block everything else for now
      my_error(ER_WRONG_USAGE, MYF(0), func->func_name(),
               tc.type_name().c_str());
      return false;
  }

  return false;
}

bool CheckCustomTypeUsage(Item *item, THD *thd) {
  // Check functions operating on custom types
  if (item->type() == Item::FUNC_ITEM) {
    Item_func *func = down_cast<Item_func *>(item);

    // Check if any arg is custom type
    for (uint i = 0; i < func->arg_count; i++) {
      if (func->get_arg(i)->has_type_context()) {
        if (!IsFuncAllowedWithCustom(thd, func,
                                     *func->get_arg(i)->get_type_context())) {
          return true;  // Abort walk
        }
        break;  // Already checked this function
      }
    }
  } else if (item->type() == Item::SUM_FUNC_ITEM) {
    // Check aggregate functions operating on custom types
    Item_sum *sum_func = down_cast<Item_sum *>(item);

    // Check if any arg is custom type
    for (uint i = 0; i < sum_func->arg_count; i++) {
      if (sum_func->get_arg(i)->has_type_context()) {
        // Some aggregates work automatically via the type's compare/decode
        // functions
        switch (sum_func->sum_func()) {
          case Item_sum::MIN_FUNC:
          case Item_sum::MAX_FUNC:
          case Item_sum::COUNT_DISTINCT_FUNC:
          case Item_sum::FIRST_LAST_VALUE_FUNC:
          case Item_sum::NTH_VALUE_FUNC:
          case Item_sum::LEAD_LAG_FUNC:
          case Item_sum::GROUP_CONCAT_FUNC:
            continue;  // Allow these aggregates on custom types
          default:
            // Block all other aggregate functions on custom types
            my_error(
                ER_WRONG_USAGE, MYF(0), sum_func->func_name(),
                sum_func->get_arg(i)->get_type_context()->type_name().c_str());
            return true;  // Abort walk
        }
      }
    }
  }

  return false;  // Continue walking
}

// Returns true on error (acquire failed, meaning the extension was uninstalled
// concurrently). Reports the error before returning.
static bool insert_tmp_metadata_for_thd(THD *thd, const ColumnKey &key,
                                        const TypeContextKey &source_key,
                                        Field *field = nullptr) {
  auto &vclient = VictionaryClient::instance();
  auto guard = vclient.get_read_guard();
  auto tc_owner = guard.type_contexts().acquire_client_managed(source_key);
  if (tc_owner == nullptr) {
    villagesql_error(
        "Custom type '%s.%s' is no longer available; the extension may have "
        "been uninstalled",
        MYF(0), source_key.descriptor_key().extension_name().c_str(),
        source_key.descriptor_key().type_name().c_str());
    return true;
  }
  if (field != nullptr) {
    const TypeContext *tc = tc_owner.get();
    field->set_type_context(tc);
    if (CheckFieldLengthMatchesType(field, tc)) return true;
  }
  if (!thd) return false;
  if (!thd->villagesql_tmp_metadata) {
    thd->villagesql_tmp_metadata = std::make_unique<TmpMetadata>();
  }
  thd->villagesql_tmp_metadata->insert(key, std::move(tc_owner));
  return false;
}

bool EnsureEngineIsInnodb(const handlerton *hton, const char *operation) {
  assert(hton);
  if (hton && hton->db_type != DB_TYPE_INNODB) {
    villagesql_error(
        "Custom types are only supported with InnoDB storage engine. "
        "Cannot %s with %s storage engine.",
        MYF(0), operation, ha_resolve_storage_engine_name(hton));
    return true;
  }
  return false;
}

// Check that the tmp table is InnoDB if any column or index is custom-typed.
static bool EnsureInnodbEngineForTmpTable(const HA_CREATE_INFO *create_info,
                                          const Alter_info *alter_info,
                                          const char *operation) {
  assert(create_info->options & HA_LEX_CREATE_TMP_TABLE);

  bool has_custom = false;
  for (const Create_field &cdef : alter_info->create_list) {
    if (cdef.custom_type_context != nullptr) {
      has_custom = true;
      break;
    }
  }
  for (const Key_spec *key : alter_info->key_list) {
    if (has_custom) break;
    has_custom = key->key_create_info.is_custom_index();
  }

  return has_custom && EnsureEngineIsInnodb(create_info->db_type, operation);
}

bool PrepareTmpTableCustomColumns(THD *thd, const char *db,
                                  const char *table_name,
                                  Alter_info *alter_info,
                                  const HA_CREATE_INFO *create_info) {
  assert(create_info->options & HA_LEX_CREATE_TMP_TABLE);
  if (EnsureInnodbEngineForTmpTable(create_info, alter_info, "create table"))
    return true;
  List_iterator_fast<Create_field> it(alter_info->create_list);
  Create_field *cdef;
  while ((cdef = it++) != nullptr) {
    if (cdef->custom_type_context == nullptr) continue;
    ColumnKey key(db, table_name, cdef->field_name);
    if (insert_tmp_metadata_for_thd(thd, key, cdef->custom_type_context->key()))
      return true;
  }
  return false;
}

bool AnnotateCustomColumnsInTmpTable(THD *thd, TABLE *table,
                                     List<Create_field> &create_fields) {
  assert(table->s->tmp_table != NO_TMP_TABLE);
  List_iterator_fast<Create_field> it(create_fields);
  Create_field *cdef;
  [[maybe_unused]] uint annotated = 0;
  for (uint i = 0; i < table->s->fields && (cdef = it++); i++) {
    if (cdef->custom_type_context == nullptr) continue;
    // Fails on the second custom column, after the first one is annotated.
    DBUG_EXECUTE_IF("villagesql_annotate_tmp_table_fail", {
      if (annotated > 0) {
        villagesql_error("Injected failure annotating a temporary table",
                         MYF(0));
        return true;
      }
    });
    ColumnKey key(table->s->db.str, table->s->table_name.str,
                  table->field[i]->field_name);
    if (insert_tmp_metadata_for_thd(thd, key, cdef->custom_type_context->key(),
                                    table->field[i]))
      return true;
    annotated++;
  }
  return false;
}

void RemoveTmpTableMetadata(THD *thd, const std::string &db,
                            const std::string &table_name) {
  if (!thd || thd->villagesql_tmp_metadata == nullptr) return;
  thd->villagesql_tmp_metadata->delete_table(db, table_name);
}

void RemoveTmpTableMetadata(THD *thd, TABLE *table) {
  if (!table) return;
  RemoveTmpTableMetadata(thd, table->s->db.str, table->s->table_name.str);
}

void RenameTmpTableMetadata(THD *thd, const char *db, const char *from_name,
                            TABLE *table) {
  if (thd->villagesql_tmp_metadata == nullptr) return;
  TmpMetadata::Columns columns =
      thd->villagesql_tmp_metadata->extract_table(db, from_name);
  for (uint i = 0; i < table->s->fields; i++) {
    const char *field_name = table->field[i]->field_name;
    auto it = columns.find(ColumnKey(db, from_name, field_name).str());
    if (it == columns.end()) continue;
    thd->villagesql_tmp_metadata->insert(
        ColumnKey(table->s->db.str, table->s->table_name.str, field_name),
        std::move(it->second));
  }
}

TmpMetadata::Columns TakeTmpTableMetadata(THD *thd, TABLE *table) {
  if (thd->villagesql_tmp_metadata == nullptr) return {};
  return thd->villagesql_tmp_metadata->extract_table(table->s->db.str,
                                                     table->s->table_name.str);
}

void RestoreTmpTableMetadata(THD *thd, TmpMetadata::Columns &&columns) {
  if (columns.empty()) return;
  if (!thd->villagesql_tmp_metadata) {
    thd->villagesql_tmp_metadata = std::make_unique<TmpMetadata>();
  }
  thd->villagesql_tmp_metadata->restore(std::move(columns));
}

bool PrepareAlterCustomFields(THD *thd, const Alter_info *alter_info,
                              const HA_CREATE_INFO *create_info) {
  thd->villagesql_alter_custom_fields.clear();

  if ((create_info->options & HA_LEX_CREATE_TMP_TABLE) &&
      EnsureInnodbEngineForTmpTable(create_info, alter_info, "alter table"))
    return true;

  for (const Create_field &cdef : alter_info->create_list) {
    if (cdef.custom_type_context != nullptr)
      thd->villagesql_alter_custom_fields.emplace(cdef.field_name,
                                                  cdef.custom_type_context);
  }
  return false;
}

void SetAlterTargetForCustomIndexes(THD *thd, const char *db,
                                    const char *table_name) {
  if (should_assert_if_null(thd) || should_assert_if_null(db) ||
      should_assert_if_null(table_name)) {
    LogVSQL(ERROR_LEVEL, "null argument in SetAlterTargetForCustomIndexes");
    return;
  }
  thd->villagesql_alter_target_db.assign(db);
  thd->villagesql_alter_target_table.assign(table_name);
}

bool MaybeCarryCustomIndexForRebuild(THD *thd, const KEY *key_info,
                                     KEY_CREATE_INFO *key_create_info) {
  const IndexContext *cic = key_info->custom_index_context;
  if (cic == nullptr) return false;

  char *type = strmake_root(thd->mem_root, cic->index_type_name().c_str(),
                            cic->index_type_name().length());
  char *ext = strmake_root(thd->mem_root, cic->extension_name().c_str(),
                           cic->extension_name().length());
  // On allocation failure, fail rather than leave custom_index_type with a null
  // str and nonzero length: is_custom_index() would read it as null and rebuild
  // the index as an ordinary one -- the exact loss this carry prevents.
  if (type == nullptr || ext == nullptr) {
    my_error(ER_OUTOFMEMORY, MYF(ME_FATALERROR),
             cic->index_type_name().length() + cic->extension_name().length());
    return true;
  }
  key_create_info->custom_index_type = {type, cic->index_type_name().length()};
  key_create_info->custom_index_extension = {ext,
                                             cic->extension_name().length()};
  // TODO(villagesql-indexing): also carry the index's WITH parameters. The
  // rebuilt key keeps its type and extension but not custom_index_params, so a
  // CREATE TABLE ... LIKE of a custom index loses its WITH clause (the ALTER
  // rebuild path is unaffected, as it does not re-register the index).
  return false;
}

bool MaybeCarryCustomKeyPartProfileForRebuild(
    THD *thd, const KEY_PART_INFO *key_part, LEX_CSTRING *out_profile,
    LEX_CSTRING *out_profile_extension) {
  *out_profile = {nullptr, 0};
  *out_profile_extension = {nullptr, 0};
  const IndexProfileDescriptor *profile = key_part->custom_index_profile;
  if (profile == nullptr) return false;

  const std::string &name = profile->profile_name();
  const std::string &ext = profile->extension_name();
  char *name_copy = strmake_root(thd->mem_root, name.c_str(), name.length());
  char *ext_copy = strmake_root(thd->mem_root, ext.c_str(), ext.length());
  if (name_copy == nullptr || ext_copy == nullptr) {
    my_error(ER_OUTOFMEMORY, MYF(ME_FATALERROR), name.length() + ext.length());
    return true;
  }
  *out_profile = {name_copy, name.length()};
  *out_profile_extension = {ext_copy, ext.length()};
  return false;
}

void ClearAlterCustomContext(THD *thd) {
  thd->villagesql_alter_custom_fields.clear();
  thd->villagesql_alter_target_db.clear();
  thd->villagesql_alter_target_table.clear();
}

// Params observed for one qualified base name, plus the index of the argument
// they came from, so conflicts can name both argument positions.
struct KnownEntry {
  const TypeParameters *params;
  uint arg_index;
};

// Does pass 1 over arguments: validate the argument count and each argument's
// base type, and collect the type parameters observed per qualified base name.
//
// out_known_params == nullptr means a bind_and_check_types hook decides the
// parameters: nothing is collected and differing sibling params are not an
// error.
//
// expected_types is what each argument is required to be: signature->params
// for a fixed-arity function, or the types a bind_and_check_types hook
// declared for a varargs one.
// Returns true on error (error already raised).
static bool ValidateVDFArguments(
    const char *func_name, std::string_view extension_name, uint arg_count,
    Item **args, std::span<const vef_type_t> expected_types,
    std::map<std::string, KnownEntry> *out_known_params) {
  // Passing nullptr switches off parameter sharing between arguments: nothing
  // is collected for pass 2 to propagate, and two arguments of the same custom
  // type are no longer required to agree.
  const bool collect_shared_params = (out_known_params != nullptr);

  // Validate argument count matches signature
  if (arg_count != expected_types.size()) {
    villagesql_error(
        "Cannot initialize function '%s': wrong number of arguments "
        "(expected %u, got %u)",
        MYF(0), func_name, static_cast<uint>(expected_types.size()), arg_count);
    return true;
  }

  // Pass 1: Validate base type matches for args that already have a
  // TypeContext, and collect known TypeParameters per qualified base name.
  // Args of the same custom type must have the same params, so known params
  // from one arg propagate to args of that type that lack params.
  //
  // known_params maps qbn -> (TypeParameters*, first_arg_index) so that
  // conflicts can be reported with both argument positions.
  std::map<std::string, KnownEntry> known_params;

  for (uint i = 0; i < arg_count; i++) {
    const vef_type_t &expected_type = expected_types[i];
    if (expected_type.id != VEF_TYPE_CUSTOM) continue;
    if (args[i]->type() == Item::NULL_ITEM) continue;

    assert(expected_type.custom_type != nullptr);
    const std::string expected_qbn =
        make_qualified_base_name(extension_name, expected_type.custom_type);

    auto *tc = args[i]->get_type_context();
    if (tc == nullptr) continue;  // String constants handled in pass 2

    // Validate the base type matches.
    if (tc->qualified_base_name() != expected_qbn) {
      villagesql_error(
          "Cannot initialize function '%s': argument %u type mismatch "
          "(expected %s, got %s)",
          MYF(0), func_name, i + 1, expected_qbn.c_str(),
          tc->qualified_base_name().c_str());
      return true;
    }

    // Record this argument's parameters so pass 2 can give them to an argument
    // of the same custom type that has none of its own.
    if (!tc->is_unknown() && collect_shared_params) {
      auto it = known_params.find(expected_qbn);
      if (it != known_params.end()) {
        // Another argument of this type already supplied parameters, so the
        // two must agree. (A bind_and_check_types hook skips this block
        // altogether and may give same-typed arguments differing parameters,
        // because it decides what they mean.)
        if (!(tc->parameters() == *it->second.params)) {
          villagesql_error(
              "Cannot initialize function '%s': conflicting type parameters "
              "for %s in arguments %u and %u",
              MYF(0), func_name, expected_qbn.c_str(), it->second.arg_index + 1,
              i + 1);
          return true;
        }
      } else {
        known_params[expected_qbn] = {&tc->parameters(), i};
      }
    }
  }

  if (out_known_params != nullptr) {
    *out_known_params = std::move(known_params);
  }
  return false;
}

// Pass 2: Resolve unknown params and convert string constants, applying the
// parameters pass 1 collected. This never decides parameters itself -- an empty
// known_params simply means there is nothing to propagate, so a parameterized
// type that needs them errors out.
static bool ConvertVDFArguments(
    THD *thd, const char *func_name, std::string_view extension_name,
    uint arg_count, Item **args, std::span<const vef_type_t> expected_types,
    const std::map<std::string, KnownEntry> &known_params,
    const std::vector<TypeParameters> &hook_arg_params) {
  // The two sources are alternatives: the server fills known_params when it
  // works the parameters out itself, a bind_and_check_types hook fills
  // hook_arg_params when it does, and the caller only ever runs one of them.
  // They are keyed differently because of how each is decided, i.e.
  // known_params by type name, since one answer is shared across every argument
  // of that type; hook_arg_params by argument index, since the hook is asked
  // about each argument separately.
  assert(known_params.empty() || hook_arg_params.empty());

  // The hook's answer for one argument, or null if the hook did not supply one
  // (either because there is no hook, or because it left this argument alone).
  auto params_for_arg = [&](uint i) -> const TypeParameters * {
    if (i < hook_arg_params.size() && !hook_arg_params[i].empty()) {
      return &hook_arg_params[i];
    }
    return nullptr;
  };

  for (uint i = 0; i < arg_count; i++) {
    const vef_type_t &expected_type = expected_types[i];
    if (expected_type.id != VEF_TYPE_CUSTOM) continue;
    if (args[i]->type() == Item::NULL_ITEM) continue;

    assert(expected_type.custom_type != nullptr);
    const std::string expected_qbn =
        make_qualified_base_name(extension_name, expected_type.custom_type);

    auto *tc = args[i]->get_type_context();

    // Case 1: Arg already has a TypeContext with known params — nothing to do.
    if (tc != nullptr && !tc->is_unknown()) continue;

    // Case 2: Arg has a TypeContext but with unknown params (e.g., from an
    // inner VDF that returned an unknown-params type). Re-acquire using
    // whichever source is in play -- the hook's answer for this argument, or
    // the answer shared across arguments of its type (the server's built-in
    // disambiguation rules).
    if (tc != nullptr && tc->is_unknown()) {
      const TypeParameters *params{nullptr};
      if (!hook_arg_params.empty()) {
        params = params_for_arg(i);
      } else {
        auto it = known_params.find(expected_qbn);
        if (it != known_params.end()) params = it->second.params;
      }
      if (params != nullptr) {
        const TypeContext *resolved_tc = nullptr;
        if (ResolveTypeToContext(extension_name, expected_type.custom_type,
                                 *params, *thd->mem_root, resolved_tc)) {
          return true;
        }
        if (resolved_tc == nullptr) {
          // Defensive. The name was resolved in BuildVarargsExpectedTypes
          // (varargs) or comes from the compiled signature (fixed arity), and
          // pass 1 matched it against this argument's own type, so it should
          // always resolve here.
          villagesql_error(
              "Cannot initialize function '%s': custom type '%s' not found for "
              "argument %u",
              MYF(0), func_name, expected_type.custom_type, i + 1);
          return true;
        }
        args[i]->set_type_context(resolved_tc);
      } else if (!DeferUntilReprepare(thd)) {
        // Neither the hook nor the built-in rules could supply params. At a
        // first PREPARE they may depend on a parameter value, so don't error
        // out just yet.
        villagesql_error(
            "Cannot initialize function '%s': cannot determine type parameters "
            "for %s in argument %u",
            MYF(0), func_name, expected_qbn.c_str(), i + 1);
        return true;
      }
      continue;
    }

    // Case 3: Arg is a constant string, hex or bit literal, or a
    // prepared-statement parameter — implicit conversion.
    //
    // A parameter has no value here, so only its type context is set:
    // InjectAndEncodeCustomType encodes a constant literal in place and leaves
    // any other Item alone, and Item_param::val_str encodes whatever value
    // each EXECUTE supplies.
    if (args[i]->type() == Item::PARAM_ITEM ||
        ((args[i]->type() == Item::STRING_ITEM ||
          args[i]->type() == Item::HEX_BIN_ITEM) &&
         args[i]->const_for_execution())) {
      // Take the params from whichever source is in play -- the hook's answer
      // for this argument, or the answer shared across arguments of its type
      // (the server's built-in disambiguation rules). Neither supplying any
      // leaves them empty, which is the complete and correct answer for a
      // non-parameterized type.
      TypeParameters resolved_params;
      if (const TypeParameters *hook_params = params_for_arg(i)) {
        resolved_params = *hook_params;
      } else {
        auto it = known_params.find(expected_qbn);
        if (it != known_params.end()) {
          resolved_params = *it->second.params;
        }
      }

      const TypeContext *type_ctx = nullptr;
      if (ResolveTypeToContext(extension_name, expected_type.custom_type,
                               resolved_params, *thd->mem_root, type_ctx)) {
        return true;
      }

      if (type_ctx == nullptr) {
        villagesql_error(
            "Cannot initialize function '%s': custom type '%s' not found for "
            "argument %u",
            MYF(0), func_name, expected_type.custom_type, i + 1);
        return true;
      }

      // If the resolved type is still unknown (parameterized type, no known
      // params from other args), error, unless the params may depend on a
      // parameter value at a first PREPARE. The argument is then left as it is
      // until the statement is prepared again. The params are not always
      // unknown because of a ?, e.g. with TVECTOR::from_string(s) and a column
      // s. Skipping the error for those too is deliberate: EXECUTE prepares the
      // statement again and reports the error there.
      if (type_ctx->is_unknown()) {
        if (DeferUntilReprepare(thd)) continue;
        villagesql_error(
            "Cannot initialize function '%s': cannot determine type parameters "
            "for %s in argument %u",
            MYF(0), func_name, expected_qbn.c_str(), i + 1);
        return true;
      }

      if (InjectAndEncodeCustomType(args[i], *type_ctx)) {
        return true;
      }
      continue;
    }

    // Case 4: Argument is not a custom type and not a constant string
    villagesql_error(
        "Cannot initialize function '%s': argument %u must be a custom type "
        "or string constant",
        MYF(0), func_name, i + 1);
    return true;
  }

  return false;
}

// The built-in disambiguation rule for the return type: if the return type is
// a parameterized custom type, its params are copied from an argument of the
// same type.
static void InferVDFReturnParams(
    std::string_view extension_name, const vef_signature_t &signature,
    const std::map<std::string, KnownEntry> &known_params,
    TypeParameters *out_return_params) {
  if (signature.return_type.id != VEF_TYPE_CUSTOM ||
      signature.return_type.custom_type == nullptr) {
    return;
  }
  const std::string return_qbn = make_qualified_base_name(
      extension_name, signature.return_type.custom_type);
  auto it = known_params.find(return_qbn);
  if (it != known_params.end()) {
    *out_return_params = *it->second.params;
  }
}

// Buffer for one canonical "k=v,k=v" params string.
static constexpr size_t kBindParamsBufLen = VEF_MAX_TYPE_PARAMS_STRING_LEN;

bool HasPSParamWithoutValue(Item *item) {
  return WalkItem(item, enum_walk::SUBQUERY_PREFIX, [](Item *sub) {
    return sub->type() == Item::PARAM_ITEM &&
           down_cast<Item_param *>(sub)->param_state() == Item_param::NO_VALUE;
  });
}

// Invokes a function's bind_and_check_types hook.
// Fills out_arg_params[i] for each argument the hook resolved (left empty where
// it had nothing to say) and *out_return_params for the return type. Returns
// true on error (error already raised).
//
// declared_params is the signature's parameter types, or nullptr for a varargs
// call, which has none and reads each argument as its own type. It decides
// only how a constant string argument is read; each argument's type is what
// the caller passed.
static bool CallBindTypesHook(
    const vef_bind_types_func_t bind_and_check, vef_context_t &ctx,
    const char *func_name, vef_protocol_t protocol, uint arg_count, Item **args,
    const vef_type_t *declared_params,
    std::vector<TypeParameters> *out_arg_params,
    TypeParameters *out_return_params,
    std::vector<std::string> *out_arg_type_names = nullptr) {
  std::vector<vef_type_t> arg_types(arg_count);
  std::vector<char *> const_values(arg_count, nullptr);
  std::vector<size_t> const_lengths(arg_count, 0);
  std::vector<vef_type_params_t> arg_params(arg_count, vef_type_params_t{});
  std::vector<String> const_store(arg_count);

  // The ABI passes both of these as arrays of pointers rather than as the
  // structs themselves.
  std::vector<const vef_type_t *> arg_type_slots(arg_count);
  std::vector<const vef_type_params_t *> arg_param_slots(arg_count);
  for (uint i = 0; i < arg_count; i++) {
    arg_type_slots[i] = &arg_types[i];
    arg_param_slots[i] = &arg_params[i];
  }

  for (uint i = 0; i < arg_count; i++) {
    const auto *tc = args[i]->get_type_context();
    if (tc != nullptr) {
      arg_types[i].id = VEF_TYPE_CUSTOM;
      arg_types[i].custom_type = tc->type_name().c_str();
      // Expose this argument's resolved params so the hook can implement its
      // own params/return type disambiguation logic. The arrays live on the
      // TypeContext and stay valid for this call.
      if (!tc->is_unknown()) {
        arg_params[i] = tc->parameters().abi_params();
      }
    } else {
      arg_types[i].id = InferArgTypeId(args[i]);
      arg_types[i].custom_type = nullptr;
    }
    // Provide constant string values where available, in the charset of the
    // parameter they are passed to: utf8mb4 for a STRING parameter, the bytes
    // unconverted for any other. A bare ? is read only when it holds a string
    // (see PsParamValueLoan). A ? with no value, possibly nested,
    // is not expected here: ValidateAndConvertVDFArguments postpones the hook.
    const bool bare_param_without_string =
        args[i]->type() == Item::PARAM_ITEM &&
        down_cast<Item_param *>(args[i])->param_state() !=
            Item_param::STRING_VALUE;
    if (args[i]->const_for_execution() && !bare_param_without_string &&
        !should_assert_if_true(HasPSParamWithoutValue(args[i])) &&
        arg_types[i].id == VEF_TYPE_STRING) {
      const vef_type_id param_id =
          declared_params != nullptr ? declared_params[i].id : arg_types[i].id;
      String *v = ReadVdfValue(param_id, args[i], &const_store[i]);
      if (v == nullptr && !args[i]->null_value) return true;
      if (v != nullptr && !args[i]->null_value) {
        const_values[i] = const_cast<char *>(v->ptr());
        const_lengths[i] = v->length();
      }
    }
  }

  // One output slot per argument, plus one for the return type. The ABI hands
  // the hook an array of pointers rather than the slots themselves.
  std::vector<vef_inferred_type_params_t> out_args(arg_count);
  std::vector<vef_inferred_type_params_t *> out_arg_slots(arg_count);
  std::vector<char> arg_bufs(arg_count * kBindParamsBufLen);
  for (uint i = 0; i < arg_count; i++) {
    out_args[i] = {};
    out_args[i].buf = arg_bufs.data() + i * kBindParamsBufLen;
    out_args[i].max_buf_len = kBindParamsBufLen;
    out_arg_slots[i] = &out_args[i];
  }

  // The type-name channel is offered only for a varargs call:
  // a fixed-arity signature already says what each argument
  // must be.
  const bool offer_arg_types = out_arg_type_names != nullptr && arg_count > 0;
  std::vector<vef_inferred_type_params_t> out_names;
  std::vector<vef_inferred_type_params_t *> out_name_slots;
  std::vector<char> name_bufs;
  if (offer_arg_types) {
    out_names.resize(arg_count);
    out_name_slots.resize(arg_count);
    name_bufs.resize(arg_count * VEF_MAX_TYPE_NAME_LEN);
    for (uint i = 0; i < arg_count; i++) {
      out_names[i].buf = name_bufs.data() + i * VEF_MAX_TYPE_NAME_LEN;
      out_names[i].max_buf_len = VEF_MAX_TYPE_NAME_LEN;
      out_name_slots[i] = &out_names[i];
    }
  }

  char return_buf[kBindParamsBufLen];
  char err_msg[VEF_MAX_ERROR_LEN] = {0};
  vef_inferred_type_params_t out_return{};

  vef_bind_types_args_t bt_args{};
  bt_args.arg_count = arg_count;
  bt_args.arg_types = arg_type_slots.data();
  bt_args.const_values = const_values.data();
  bt_args.const_lengths = const_lengths.data();
  bt_args.arg_params = arg_param_slots.data();

  vef_bind_types_result_t bt_result{};
  bt_result.type = VEF_RESULT_VALUE;
  bt_result.error_msg = err_msg;
  out_return.buf = return_buf;
  out_return.max_buf_len = sizeof(return_buf);
  bt_result.out_return_params = &out_return;
  bt_result.out_arg_params = arg_count > 0 ? out_arg_slots.data() : nullptr;
  bt_result.out_arg_types = offer_arg_types ? out_name_slots.data() : nullptr;

  bind_and_check(&ctx, &bt_args, &bt_result);

  // Only VEF_RESULT_VALUE is success.
  if (bt_result.type != VEF_RESULT_VALUE) {
    villagesql_error("Cannot initialize function '%s': %s", MYF(0), func_name,
                     err_msg[0] ? err_msg : "bind_and_check_types failed");
    return true;
  }
  if (out_return.overflow) {
    villagesql_error(
        "Cannot initialize function '%s': bind_and_check_types return params "
        "buffer overflow",
        MYF(0), func_name);
    return true;
  }
  if (out_return.actual_len > 0 && out_return_params != nullptr) {
    *out_return_params = TypeParameters::from_raw(
        std::string_view(return_buf, out_return.actual_len), protocol);
    const std::string validation_error = out_return_params->validation_error();
    if (!validation_error.empty()) {
      villagesql_error("Invalid inferred return parameters: %s", MYF(0),
                       validation_error.c_str());
      return true;
    }
  }

  for (uint i = 0; i < arg_count; i++) {
    if (out_args[i].overflow) {
      villagesql_error(
          "Cannot initialize function '%s': bind_and_check_types params "
          "buffer overflow for argument %u",
          MYF(0), func_name, i + 1);
      return true;
    }
    if (out_args[i].actual_len > 0) {
      (*out_arg_params)[i] = TypeParameters::from_raw(
          std::string_view(out_args[i].buf, out_args[i].actual_len), protocol);
      const std::string validation_error =
          (*out_arg_params)[i].validation_error();
      if (!validation_error.empty()) {
        villagesql_error("Invalid inferred argument parameters: %s", MYF(0),
                         validation_error.c_str());
        return true;
      }
    }

    if (!offer_arg_types) continue;
    if (out_names[i].overflow) {
      villagesql_error(
          "Cannot initialize function '%s': bind_and_check_types type name too "
          "long for argument %u",
          MYF(0), func_name, i + 1);
      return true;
    }
    if (out_names[i].actual_len > 0) {
      (*out_arg_type_names)[i] =
          std::string(out_names[i].buf, out_names[i].actual_len);
    }
  }
  return false;
}

vef_type_id InferArgTypeId(const Item *item) {
  if (item->get_type_context() != nullptr) return VEF_TYPE_CUSTOM;
  switch (item->result_type()) {
    case REAL_RESULT:
      return VEF_TYPE_REAL;
    case INT_RESULT:
      return VEF_TYPE_INT;
    default:
      return VEF_TYPE_STRING;
  }
}

const CHARSET_INFO *VdfValueCharset(vef_type_id id) {
  return id == VEF_TYPE_STRING ? &my_charset_utf8mb4_bin : &my_charset_bin;
}

void ReportInvalidCharacterString(const CHARSET_INFO *cs, const char *s,
                                  size_t length) {
  size_t valid_length = 0;
  bool length_error = false;
  if (validate_string(cs, s, length, &valid_length, &length_error)) {
    // As MySQL does for this error, show up to 3 bytes from the first invalid
    // one.
    char hex[7];
    octet2hex(
        hex, s + valid_length,
        static_cast<unsigned>(std::min<size_t>(length - valid_length, 3)));
    my_error(ER_INVALID_CHARACTER_STRING, MYF(0), cs->csname, hex);
    return;
  }
  // Well formed, but with a character that has no utf8mb4 equivalent.
  const ErrConvString err(s, length, cs);
  my_error(ER_INVALID_CHARACTER_STRING, MYF(0), cs->csname, err.ptr());
}

String *ReadVdfValue(vef_type_id id, Item *arg, String *buffer) {
  // eval_string_arg() labels a value it does not convert with the charset
  // asked for, and that value can be a constant's own: reading a text literal
  // as binary would leave the literal labelled binary for everything after.
  if (id != VEF_TYPE_STRING) return arg->val_str(buffer);
  const CHARSET_INFO *to_cs = VdfValueCharset(id);
  // In any other charset, eval_string_arg() either converts the value into
  // buffer or returns it with at most its collation changed to utf8mb4_bin;
  // only a binary value would be relabelled to another charset.
  if (arg->collation.collation != &my_charset_bin) {
    return eval_string_arg(to_cs, arg, buffer);
  }
  // The same steps for a binary value, with the relabelled value copied into
  // buffer. It is read into local, not buffer, because a value such as
  // SUBSTRING()'s can be a view into the buffer it is given, which the copy
  // would overwrite.
  StringBuffer<STRING_BUFFER_USUAL_SIZE> local(nullptr, 0, &my_charset_bin);
  String *res = arg->val_str(&local);
  if (res == nullptr) return nullptr;
  if (!res->is_valid_string(to_cs)) {
    report_conversion_error(to_cs, res->ptr(), res->length(), res->charset());
    return nullptr;
  }
  if (buffer->copy(res->ptr(), res->length(), to_cs)) return nullptr;
  return buffer;
}

void MaybeReportVdfResultTruncation(Item *item, Field *field,
                                    type_conversion_status status) {
  if (status != TYPE_WARN_TRUNCATED) return;
  THD *thd = current_thd;
  // Field::store() already reported the truncation.
  if (thd->check_for_truncated_fields != CHECK_FIELD_IGNORE) return;
  // Only internal temporary tables, the ones MySQL builds for a query
  // (derived tables and CTEs included): a store into any other table reports
  // its own truncations. table_category tells them apart:
  // TABLE_CATEGORY_TEMPORARY for internal tables, and TABLE_CATEGORY_USER for
  // user temporary tables.
  if (field->table == nullptr ||
      field->table->s->table_category != TABLE_CATEGORY_TEMPORARY) {
    return;
  }
  // Walk the tree, including subqueries, to catch built-in functions and scalar
  // subqueries sized from a VDF result, such as UPPER(vdf(...)). A truncation
  // caused only by a classic UDF in the same expression is reported too; MySQL
  // queries contain no VDFs, so none relies on the silent truncation.
  const bool has_vdf =
      WalkItem(item, enum_walk::SUBQUERY_PREFIX, [](Item *sub) {
        if (sub->type() == Item::FUNC_ITEM &&
            down_cast<Item_func *>(sub)->functype() == Item_func::UDF_FUNC) {
          return down_cast<Item_udf_func *>(sub)->is_vdf();
        }
        if (sub->type() == Item::SUM_FUNC_ITEM &&
            down_cast<Item_sum *>(sub)->sum_func() == Item_sum::UDF_SUM_FUNC) {
          return down_cast<Item_udf_sum *>(sub)->is_vdf();
        }
        return false;
      });
  if (!has_vdf) return;
  const ulong row = thd->get_stmt_da()->current_row_for_condition();
  if (thd->is_strict_mode() && !thd->lex->is_ignore()) {
    my_error(ER_DATA_TOO_LONG, MYF(0), field->field_name, row);
  } else {
    push_warning_printf(thd, Sql_condition::SL_WARNING, WARN_DATA_TRUNCATED,
                        ER_THD(thd, WARN_DATA_TRUNCATED), field->field_name,
                        row);
  }
}

// Turns a varargs hook's answers into the expected-type array the two passes
// consume. A type the hook named is looked up rather than trusted; an
// argument the hook stayed silent about keeps the type it already carries.
//
// name_store owns the names, and out_expected points into it. Each named
// type's descriptor is referenced on mem_root.
// Returns true on error (already raised).
static bool BuildVarargsExpectedTypes(
    const char *func_name, std::string_view extension_name, uint arg_count,
    Item **args, const std::vector<std::string> &hook_names, MEM_ROOT &mem_root,
    std::vector<std::string> *name_store,
    std::vector<vef_type_t> *out_expected) {
  for (uint i = 0; i < arg_count; i++) {
    if (hook_names[i].empty()) {
      // The hook said nothing, so the argument stands as the server already
      // typed it.
      const auto *tc = args[i]->get_type_context();
      if (tc != nullptr) (*name_store)[i] = tc->type_name();
      continue;
    }

    // The name is extension-supplied, so look it up rather than trust it.
    const TypeDescriptor *td = nullptr;
    if (ResolveTypeDescriptor(extension_name, hook_names[i], mem_root, td))
      return true;
    if (td == nullptr) {
      villagesql_error(
          "Cannot initialize function '%s': bind_and_check_types named unknown "
          "custom type '%s' for argument %u",
          MYF(0), func_name, hook_names[i].c_str(), i + 1);
      return true;
    }
    (*name_store)[i] = td->type_name();
  }

  for (uint i = 0; i < arg_count; i++) {
    if ((*name_store)[i].empty()) {
      // Not a custom argument, so record what it actually is.
      (*out_expected)[i] = {InferArgTypeId(args[i]), nullptr};
    } else {
      (*out_expected)[i] = {VEF_TYPE_CUSTOM, (*name_store)[i].c_str()};
    }
  }
  return false;
}

// Returns true if any argument is of a custom type whose params are unknown.
// They are not always unknown because of a ?, e.g. TVECTOR::from_string(s)
// with a column s. Postponing the hook for those too is deliberate: EXECUTE
// prepares the statement again, and the error is reported there.
static bool UnknownCustomTypeParamsPresent(uint arg_count, Item **args) {
  for (uint i = 0; i < arg_count; i++) {
    const TypeContext *tc = args[i]->get_type_context();
    if (tc != nullptr && tc->is_unknown()) return true;
  }
  return false;
}

bool ValidateAndConvertVDFArguments(
    THD *thd, const char *func_name, std::string_view extension_name,
    vef_protocol_t protocol, uint arg_count, Item **args,
    const vef_signature_t *signature, TypeParameters *out_return_params,
    const vef_bind_types_func_t bind_and_check, vef_context_t &ctx,
    bool *out_bind_hook_postponed) {
  const bool has_bind_hook = nullptr != bind_and_check;
  const bool varargs = signature->param_count == VEF_PARAM_VARARGS;
  *out_bind_hook_postponed = false;

  // At a first PREPARE an argument may have a ? with no value yet, passed
  // directly or inside an expression like CONCAT(?, ''), or be of a custom
  // type whose params depend on one. The bind_and_check_types hook (and pass
  // 2) then waits until the statement is prepared again at EXECUTE with the
  // values bound, so that it judges the call with them. fix_fields defers
  // prerun on the same condition for a ?.
  const bool postpone_bind_hook =
      has_bind_hook &&
      (std::any_of(args, args + arg_count, HasPSParamWithoutValue) ||
       UnknownCustomTypeParamsPresent(arg_count, args)) &&
      DeferUntilReprepare(thd);

  // Varargs without a hook: skip both arg-count and per-arg type validation.
  // The function's prerun hook is responsible for inspecting arg_count and
  // arg_types and rejecting calls it does not accept.
  if (varargs && !has_bind_hook) return false;

  // Backing store for a varargs expected-type array.
  std::vector<std::string> name_store;
  std::vector<vef_type_t> varargs_expected;

  // One slot per argument for whatever the hook resolves; left empty when
  // there is no hook.
  std::vector<TypeParameters> hook_arg_params;
  if (has_bind_hook) hook_arg_params.resize(arg_count);

  if (varargs) {
    // Varargs runs the hook first, because there is no signature to check
    // arguments against and the hook supplies what signature->params would
    // have. Postponing the hook thus postpones every check.
    if (postpone_bind_hook) {
      *out_bind_hook_postponed = true;
      return false;
    }
    std::vector<std::string> hook_arg_type_names(arg_count);
    if (CallBindTypesHook(bind_and_check, ctx, func_name, protocol, arg_count,
                          args, nullptr, &hook_arg_params, out_return_params,
                          &hook_arg_type_names)) {
      return true;
    }
    // Parameters are only ever applied to an argument that has a type, and a
    // varargs call has no signature to take one from. Thus, a hook cannot
    // supply parameters without also naming the type.
    for (uint i = 0; i < arg_count; i++) {
      if (hook_arg_params[i].empty() || !hook_arg_type_names[i].empty()) {
        continue;
      }
      villagesql_error(
          "Cannot initialize function '%s': bind_and_check_types supplied type "
          "parameters for argument %u without naming its type",
          MYF(0), func_name, i + 1);
      return true;
    }

    name_store.resize(arg_count);
    varargs_expected.resize(arg_count);
    if (BuildVarargsExpectedTypes(func_name, extension_name, arg_count, args,
                                  hook_arg_type_names, *thd->mem_root,
                                  &name_store, &varargs_expected)) {
      return true;
    }
  }

  // What each argument is required to be.
  const std::span<const vef_type_t> expected_types =
      varargs ? std::span<const vef_type_t>{varargs_expected}
              : std::span<const vef_type_t>{signature->params,
                                            signature->param_count};

  // A bind_and_check_types hook replaces the built-in type disambiguation
  // rules. Passing nullptr is the off switch: known_params stays empty, so
  // pass 1 collects nothing and no longer requires arguments of the same
  // custom type to agree, and pass 2 has nothing to propagate between them.
  // Pass 2 still does the rest of its job -- encoding string literals,
  // rejecting arguments that are neither a custom value nor a literal, and
  // applying whatever the hook decided below.
  std::map<std::string, KnownEntry> known_params;
  if (ValidateVDFArguments(func_name, extension_name, arg_count, args,
                           expected_types,
                           has_bind_hook ? nullptr : &known_params)) {
    return true;
  }

  if (postpone_bind_hook) {
    *out_bind_hook_postponed = true;
    return false;
  }

  // Fixed arity runs the hook here. The hook sits between the passes:
  // it sees what pass 1 resolved, and the params it decides are what
  // pass 2 applies.
  if (has_bind_hook && !varargs) {
    // The type-name argument is left at its default: a fixed-arity signature
    // already declares every argument's type, so the hook has nothing to name.
    if (CallBindTypesHook(bind_and_check, ctx, func_name, protocol, arg_count,
                          args, signature->params, &hook_arg_params,
                          out_return_params)) {
      return true;
    }
  }

  if (ConvertVDFArguments(thd, func_name, extension_name, arg_count, args,
                          expected_types, known_params, hook_arg_params)) {
    return true;
  }

  // Nothing left to work out: the hook already supplied the return type's
  // params, so skip the built-in rule below. A varargs call always has a hook
  // by the time it reaches here, so what follows is fixed-arity only.
  if (has_bind_hook) return false;

  if (out_return_params != nullptr) {
    InferVDFReturnParams(extension_name, *signature, known_params,
                         out_return_params);
  }

  return false;
}

void SetVDFReturnTypeContext(THD *thd, std::string_view extension_name,
                             const vef_signature_t *signature,
                             Item *result_item,
                             const TypeParameters *return_params) {
  const char *return_type_name = signature->return_type.custom_type;
  if (return_type_name == nullptr) {
    return;
  }

  const TypeContext *return_type_ctx = nullptr;
  if (!ResolveTypeToContext(extension_name, return_type_name,
                            return_params ? *return_params : TypeParameters{},
                            *thd->mem_root, return_type_ctx) &&
      return_type_ctx != nullptr) {
    result_item->set_type_context(return_type_ctx);
  }
}

std::shared_ptr<const TypeContext> AcquireTypeContextClientManaged(
    const TypeContext *source_tc) {
  if (source_tc == nullptr) {
    return std::shared_ptr<const TypeContext>();
  }

  auto &vclient = VictionaryClient::instance();
  auto guard = vclient.get_read_guard();
  return guard.type_contexts().acquire_client_managed(source_tc->key());
}

std::shared_ptr<const IndexContext> AcquireIndexContextClientManaged(
    const IndexContext *source_ic) {
  if (source_ic == nullptr) {
    return std::shared_ptr<const IndexContext>();
  }

  auto &vclient = VictionaryClient::instance();
  auto guard = vclient.get_read_guard();
  return guard.index_contexts().acquire_client_managed(source_ic->key());
}

std::shared_ptr<const IndexProfileDescriptor>
AcquireIndexProfileDescriptorClientManaged(
    const IndexProfileDescriptor *source_ipd) {
  if (source_ipd == nullptr) {
    return std::shared_ptr<const IndexProfileDescriptor>();
  }

  auto &vclient = VictionaryClient::instance();
  auto guard = vclient.get_read_guard();
  return guard.index_profile_descriptors().acquire_client_managed(
      source_ipd->key());
}

namespace {
// The injection of InjectCustomSpParams. injected_field_idx receives the field
// index of each TypeContext appended to type_refs, in the same order;
// generation receives the victionary generation of the snapshot that the
// params were looked up in (CustomSpParamsCache keeps both).
bool InjectCustomSpParamsImpl(
    const char *db_name, const char *sp_name, const sp_pcontext *pctx,
    Field **fields, Bounds_checked_array<Item *> var_items,
    std::vector<std::shared_ptr<const TypeContext>> &type_refs,
    bool *had_custom_params, std::vector<uint> &injected_field_idx,
    uint64_t &generation) {
  assert(had_custom_params != nullptr);

  // Null db/sp_name means there is nothing to inject — not an error.
  if (!db_name || !sp_name) {
    *had_custom_params = false;
    return false;
  }

  auto &vclient = VictionaryClient::instance();
  // Called during startup before VictionaryClient is ready (e.g. system SPs);
  // nothing to inject yet, so treat as a no-op rather than an error.
  if (!vclient.is_initialized()) {
    *had_custom_params = false;
    return false;
  }

  // Background: SP params and DECLARE variables have no persistent table share
  // to cache their TypeContext on (unlike table columns). MySQL also normalizes
  // their types in the DD (e.g. COMPLEX -> varbinary(16)), so the TypeContext
  // must be re-attached to the freshly-created sp_rcontext fields on every
  // CALL. The sp_params system table is the source of truth: it is written at
  // CREATE PROCEDURE time and reloaded from disk on server restart.
  //
  // TypeContexts are in-memory only (not persisted). They are created on first
  // use from the TypeDescriptor (which is registered when the extension loads).
  // Once created they live in the victionary's type_contexts cache for the
  // lifetime of the server (or until the extension is uninstalled).
  //
  // Both passes below read one snapshot, through one guard, without a lock:
  //   First pass: look up sp_params and collect the matching fields.
  //   Second pass: attach each TypeContext.
  //     Hot path — cached (every CALL after the first post-restart call):
  //       found in the snapshot, no writes needed.
  //     Cold path — missing (first CALL after server start or extension
  //       reload): get_or_create_type_context creates it, as a writer, to
  //       populate the cache. After this, the hot path is always taken.
  struct Match {
    const SpParamEntry *param_entry;
    uint field_idx;
    TypeDescriptorKey type_descriptor_key;
    TypeContextKey type_context_key;
  };
  std::vector<Match> matches;

  auto guard = vclient.get_read_guard();
  // The generation of the entries read below, through the same guard.
  generation = guard.generation();

  auto sp_params =
      guard.GetCustomSpParamsForSP(std::string(db_name), std::string(sp_name));
  if (sp_params.empty()) {
    *had_custom_params = false;
    return false;
  }

  // Iterate over all SP variable definitions (params + DECLARE vars from all
  // contexts) and collect those with a matching custom param entry.
  List<Create_field> field_def_lst;
  pctx->retrieve_field_definitions(&field_def_lst);

  List_iterator_fast<Create_field> it(field_def_lst);
  Create_field *cdef;
  uint field_idx = 0;
  while ((cdef = it++)) {
    // Nameless fields are return-value placeholders added by MySQL for stored
    // functions (index 0). Skip them but keep field_idx in sync.
    if (!cdef->field_name) {
      field_idx++;
      continue;
    }

    // Find the matching sp_params entry for this field by name. Most fields
    // are plain SQL types with no entry — only custom-typed ones match.
    const SpParamEntry *param_entry = nullptr;
    for (const SpParamEntry *entry : sp_params) {
      if (column_names_equal(cdef->field_name, entry->param_name())) {
        param_entry = entry;
        break;
      }
    }

    if (param_entry == nullptr) {
      field_idx++;
      continue;
    }

    TypeDescriptorKey tdk(param_entry->type_name, param_entry->extension_name,
                          param_entry->extension_version);
    // A missing descriptor is reported when the TypeContext is injected.
    const TypeDescriptor *td = guard.type_descriptors().get_committed(tdk);
    TypeParameters parameters = TypeParameters::from_json(
        param_entry->type_parameters,
        td != nullptr ? td->extension_protocol() : VEF_PROTOCOL_CURRENT);
    const std::string validation_error = parameters.validation_error();
    if (!validation_error.empty()) {
      villagesql_error("Invalid stored routine type parameters: %s", MYF(0),
                       validation_error.c_str());
      return true;
    }
    TypeContextKey tck(tdk, std::move(parameters));

    matches.push_back({param_entry, field_idx, std::move(tdk), std::move(tck)});
    field_idx++;
  }

  // sp_params was non-empty but no fields matched. This means custom_sp_params
  // has entries for params that don't exist in the SP's field definitions —
  // a bug in the CREATE PROCEDURE path.
  assert(!matches.empty());

  *had_custom_params = true;

  // Second pass: inject TypeContexts into fields and items (see above).
  for (auto &m : matches) {
    const TypeDescriptor *type_descriptor =
        guard.type_descriptors().get_committed(m.type_descriptor_key);
    if (should_assert_if_null(type_descriptor)) {
      LogVSQL(ERROR_LEVEL,
              "Failed to find type %s in extension %s, version %s for SP "
              "variable %s in %s.%s",
              m.param_entry->type_name.c_str(),
              m.param_entry->extension_name.c_str(),
              m.param_entry->extension_version.c_str(),
              m.param_entry->param_name().c_str(), db_name, sp_name);
      return true;
    }

    std::shared_ptr<const TypeContext> tc_ref =
        guard.get_or_create_type_context(m.type_context_key, type_descriptor);
    if (!tc_ref) {
      my_error(ER_OUTOFMEMORY, MYF(ME_FATALERROR), sizeof(TypeContext));
      return true;
    }

    // fields[i] can be null for unused variable slots in the var table.
    if (fields[m.field_idx]) {
      fields[m.field_idx]->set_type_context(tc_ref.get());
    }

    // Sync TypeContext into the Item wrapper so SP body statements
    // (e.g. INSERT INTO t VALUES (in_param)) see the correct custom type.
    // The Item_field delegates has_type_context() to its field pointer, but
    // set_type_context() on the Item base caches it for non-field items
    // (Item_sp_variable) that call get_type_context() on this_item().
    // TODO(villagesql-general): Once Item_field delegates set_type_context()
    // to its underlying Field, this call can be dropped for field-backed
    // items.
    if (var_items.array() && var_items[m.field_idx]) {
      var_items[m.field_idx]->set_type_context(tc_ref.get());
    }

    // Transfer ownership to caller. sp_rcontext holds these shared_ptrs in
    // m_custom_type_refs to keep the TypeContext alive for the duration of
    // the CALL — without this the victionary could drop the refcount to zero
    // and free the TypeContext while the fields still point to it.
    type_refs.push_back(std::move(tc_ref));
    injected_field_idx.push_back(m.field_idx);
  }
  return false;
}
}  // namespace

bool CustomSpParamsCache::Reattach(
    Field **fields, Bounds_checked_array<Item *> var_items,
    std::vector<std::shared_ptr<const TypeContext>> &type_refs) const {
  if (m_refs.empty() || m_generation != VictionaryGeneration()) return true;
  const size_t refs_before = type_refs.size();
  type_refs.reserve(refs_before + m_refs.size());
  for (const Ref &ref : m_refs) {
    std::shared_ptr<const TypeContext> tc_ref = ref.type_context.lock();
    if (!tc_ref) {
      type_refs.resize(refs_before);
      return true;
    }
    type_refs.push_back(std::move(tc_ref));
  }
  // Every TypeContext is held by type_refs now; attach them in the same way
  // InjectCustomSpParams does.
  for (size_t i = 0; i < m_refs.size(); i++) {
    const TypeContext *tc = type_refs[refs_before + i].get();
    const uint idx = m_refs[i].field_idx;
    if (fields[idx]) fields[idx]->set_type_context(tc);
    if (var_items.array() && var_items[idx]) {
      var_items[idx]->set_type_context(tc);
    }
  }
  return false;
}

bool InjectCustomSpParams(
    const char *db_name, const char *sp_name, const sp_pcontext *pctx,
    Field **fields, Bounds_checked_array<Item *> var_items,
    std::vector<std::shared_ptr<const TypeContext>> &type_refs,
    bool *had_custom_params, std::unique_ptr<CustomSpParamsCache> &cache) {
  const size_t refs_before = type_refs.size();
  std::vector<uint> injected_field_idx;
  uint64_t generation = 0;
  if (InjectCustomSpParamsImpl(db_name, sp_name, pctx, fields, var_items,
                               type_refs, had_custom_params, injected_field_idx,
                               generation)) {
    return true;
  }
  if (!*had_custom_params ||
      injected_field_idx.size() != type_refs.size() - refs_before) {
    if (cache) {
      cache->m_refs.clear();
      cache->m_generation = 0;
    }
    return false;
  }
  if (!cache) cache = std::make_unique<CustomSpParamsCache>();
  cache->m_refs.clear();
  cache->m_refs.reserve(injected_field_idx.size());
  for (size_t i = 0; i < injected_field_idx.size(); i++) {
    cache->m_refs.push_back(
        {injected_field_idx[i], type_refs[refs_before + i]});
  }
  cache->m_generation = generation;
  return false;
}

SpVarTableCache::~SpVarTableCache() { Drop(); }

SpVarTableCache *SpVarTableCache::Get(std::unique_ptr<SpVarTableCache> *slot) {
  if (slot == nullptr) return nullptr;
  if (!*slot) *slot = std::make_unique<SpVarTableCache>();
  return slot->get();
}

TABLE *SpVarTableCache::Acquire(THD *thd, const sp_pcontext *ctx) {
  if (m_table != nullptr) {
    if (!m_in_use && m_generation == VictionaryGeneration()) {
      m_table->in_use = thd;
      for (Field **f = m_table->field; *f != nullptr; f++) (*f)->set_null();
      m_in_use = true;
      return m_table;
    }
    // In use (defensive): this call gets a plain table. Stale: drop it, so
    // that a new one is kept.
    if (m_in_use) return Create(thd, ctx, /*keep=*/false);
    Drop();
  }
  return Create(thd, ctx, /*keep=*/true);
}

TABLE *SpVarTableCache::Create(THD *thd, const sp_pcontext *ctx, bool keep) {
  List<Create_field> field_def_lst;
  ctx->retrieve_field_definitions(&field_def_lst);
  assert(field_def_lst.elements == ctx->max_var_index());

  TABLE *table = nullptr;
  if (keep) {
    // Read the generation first, so that a change during creation makes the
    // table stale.
    if (!m_root) {
      m_root = std::make_unique<MEM_ROOT>(key_memory_sp_head_main_root,
                                          MEM_ROOT_BLOCK_SIZE);
    }
    const uint64_t generation = VictionaryGeneration();
    MEM_ROOT *const saved_root = thd->mem_root;
    thd->mem_root = m_root.get();
    table = create_tmp_table_from_fields(thd, field_def_lst);
    thd->mem_root = saved_root;
    if (table == nullptr) {
      m_root->Clear();
      return nullptr;
    }
    m_table = table;
    m_generation = generation;
    m_in_use = true;
  } else {
    table = create_tmp_table_from_fields(thd, field_def_lst);
    if (table == nullptr) return nullptr;
  }
  table->copy_blobs = true;
  table->alias = "";
  return table;
}

bool SpVarTableCache::Release(TABLE *table) {
  if (table == nullptr || table != m_table) return false;
  if (m_generation == VictionaryGeneration()) {
    free_blobs(table);
    m_in_use = false;
  } else {
    Drop();
  }
  return true;
}

void SpVarTableCache::Drop() {
  if (m_table != nullptr) {
    free_blobs(m_table);
    ::destroy_at(m_table);
    m_table = nullptr;
  }
  if (m_root) m_root->Clear();
  m_generation = 0;
  m_in_use = false;
}

void BuildQualifiedParamsString(THD *thd, enum_sp_type sp_type,
                                const sp_pcontext *root_ctx, LEX_STRING *out) {
  if (!root_ctx) return;

  bool has_custom = false;
  for (uint i = 0; i < root_ctx->context_var_count(); i++) {
    if (root_ctx->find_variable(i)->field_def.custom_type_context != nullptr) {
      has_custom = true;
      break;
    }
  }
  if (!has_custom) return;

  String buf;
  buf.set_charset(system_charset_info);

  bool first = true;
  for (uint i = 0; i < root_ctx->context_var_count(); i++) {
    sp_variable *spvar = root_ctx->find_variable(i);
    if (!first) buf.append(STRING_WITH_LEN(", "));
    first = false;

    if (sp_type == enum_sp_type::PROCEDURE) {
      switch (spvar->mode) {
        case sp_variable::MODE_IN:
          buf.append(STRING_WITH_LEN("IN "));
          break;
        case sp_variable::MODE_OUT:
          buf.append(STRING_WITH_LEN("OUT "));
          break;
        case sp_variable::MODE_INOUT:
          buf.append(STRING_WITH_LEN("INOUT "));
          break;
      }
    }

    append_identifier(thd, &buf, spvar->name.str, spvar->name.length);
    buf.append(' ');

    const TypeContext *tc = spvar->field_def.custom_type_context;
    if (tc != nullptr) {
      AppendFullyQualifiedName(*tc, &buf);
    } else {
      TABLE table;
      TABLE_SHARE share;
      table.in_use = thd;
      table.s = &share;
      Field *field = make_field(spvar->field_def, &share);
      field->init(&table);
      field->sql_type(buf);
      ::destroy_at(field);
    }
  }

  out->length = buf.length();
  out->str = thd->strmake(buf.ptr(), buf.length());
}

}  // namespace villagesql
