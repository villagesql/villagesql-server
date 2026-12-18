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

#include "villagesql/sql/parse_tree_items.h"

#include <string>
#include <string_view>
#include <vector>

#include "lex_string.h"
#include "sql/item_create.h"
#include "sql/parse_tree_nodes.h"
#include "sql/sp.h"
#include "sql/sql_class.h"
#include "sql/sql_udf.h"
#include "villagesql/include/bounded_message.h"
#include "villagesql/include/error.h"
#include "villagesql/schema/descriptor/func_descriptor.h"
#include "villagesql/schema/descriptor/type_descriptor.h"
#include "villagesql/schema/victionary_client.h"
#include "villagesql/sql/custom_vdf.h"
#include "villagesql/sql/func_lookup.h"

// Emit a targeted error when a '::' function name fails lookup.
// Checks whether the type prefix is unknown, the method suffix is invalid,
// or the type/method combination simply has no '::' VDF registered.
static void emit_type_method_error(std::string_view ext_name,
                                   const LEX_STRING &func) {
  std::string_view func_sv{func.str, func.length};
  size_t sep = func_sv.find("::");
  if (sep == std::string_view::npos) {
    return;
  }

  std::string type_name{func_sv.substr(0, sep)};
  std::string method_name{func_sv.substr(sep + 2)};

  villagesql::VictionaryClient &victionary =
      villagesql::VictionaryClient::instance();
  if (!victionary.is_initialized()) {
    villagesql_error(
        "Type method '%s' unavailable: VillageSQL not yet initialized", MYF(0),
        func.str);
    return;
  }

  auto guard = victionary.get_read_guard();

  villagesql::TypeDescriptorKeyPrefix prefix =
      ext_name.empty() ? villagesql::TypeDescriptorKeyPrefix{type_name}
                       : villagesql::TypeDescriptorKeyPrefix{
                             type_name, std::string{ext_name}};
  auto results = guard.type_descriptors().get_prefix_committed(prefix);

  if (results.empty()) {
    villagesql_error("Unknown custom type '%s'", MYF(0), type_name.c_str());
    return;
  }

  static const char *valid_methods[] = {"from_string", "to_string", "compare",
                                        "hash"};
  bool is_valid_method = false;
  for (const char *m : valid_methods) {
    if (method_name == m) {
      is_valid_method = true;
      break;
    }
  }

  if (!is_valid_method) {
    villagesql_error(
        "Unknown method '%s' for type '%s'. Valid methods: from_string, "
        "to_string, compare, hash",
        MYF(0), method_name.c_str(), type_name.c_str());
    return;
  }

  villagesql_error(
      "Type '%s' method '%s' does not support '::' syntax "
      "(not registered with a '::' name)",
      MYF(0), type_name.c_str(), method_name.c_str());
}

// Intrinsic default function should not be callable. For a parameterized
// types, the parameters are needed to resolve the default value.
// The type's parameters are unknown during SQL call. Thus, SQL call is blocked.
static void emit_not_callable_error(std::string_view ext_name,
                                    const LEX_STRING &func) {
  villagesql_error(
      "Function '%.*s.%.*s' supplies the intrinsic default for a custom type "
      "and cannot be called directly",
      MYF(0), static_cast<int>(ext_name.length()), ext_name.data(),
      static_cast<int>(func.length), func.str);
}

bool try_itemize_custom_vdf(Parse_context *pc, const LEX_STRING &extension_name,
                            const LEX_STRING &func, PT_item_list *opt_expr_list,
                            Item **res, bool *error) {
  *error = false;

  // Look up function (reference tied to statement mem_root lifetime)
  const villagesql::FuncDescriptor *func_desc = villagesql::find_func(
      to_string_view(extension_name), to_string_view(func), *pc->thd->mem_root);
  if (func_desc == nullptr) {
    // If this looks like a '::' type method call, emit a targeted error.
    if (func.str && func.length >= 3) {
      std::string_view func_sv{func.str, func.length};
      if (func_sv.find("::") != std::string_view::npos) {
        emit_type_method_error(to_string_view(extension_name), func);
        *error = true;
        return true;
      }
    }
    return false;  // Not found - let caller try other resolution
  }

  if (!func_desc->is_callable_from_sql()) {
    emit_not_callable_error(to_string_view(extension_name), func);
    *error = true;
    return true;
  }

  // Add custom function to the list of used custom routines for MDL tracking.
  // The THD arena allocates on thd->mem_root, which holds the parsed LEX.
  custom_add_used_routine(pc->thd->lex, pc->thd, extension_name.str,
                          extension_name.length, func.str, func.length);

  // Create udf_func wrapper from FuncDescriptor (allocated on mem_root)
  udf_func *udf =
      villagesql::make_udf_func_from_vdf(func_desc, *pc->thd->mem_root);
  if (!udf) {
    *error = true;
    return true;  // Handled, but with allocation error
  }

  // Create UDF item using the wrapper
  *res = Create_udf_func::s_singleton.create(pc->thd, udf, opt_expr_list);
  if (*res == nullptr || (*res)->itemize(pc, res)) {
    *error = true;
    return true;  // Handled, but with error
  }

  return true;  // Successfully handled as VDF
}

bool try_itemize_unqualified_vdf(Parse_context *pc, const LEX_STRING &func,
                                 PT_item_list *opt_expr_list, Item **res,
                                 bool *error) {
  *error = false;

  // Resolve the stored-function namespace before acquiring a VDF reference.
  // A stored routine can retain its parsed statements in the routine cache;
  // an unused VDF reference there would prevent uninstalling the extension.
  THD *thd = pc->thd;
  if (thd->db().str != nullptr || thd->lex->sphead != nullptr) {
    // Ordinary names with no VDF candidate use MySQL's stored-function path.
    // A name containing :: still needs to distinguish a stored function from
    // an unknown type method before reporting the method-specific error.
    const auto name_view = to_string_view(func);
    if (name_view.find("::") == std::string_view::npos &&
        !villagesql::func_exists_unqualified(name_view))
      return false;

    LEX_CSTRING db;
    if (thd->lex->copy_db_to(&db.str, &db.length)) {
      *error = true;
      return true;
    }
    sp_name name(db, func, false);
    bool exists;
    if (sp_function_exists(thd, &name, &exists)) {
      *error = true;
      return true;
    }
    if (exists) return false;
  }

  std::vector<std::string> ambiguous_extensions;
  const villagesql::FuncDescriptor *vdf_desc =
      villagesql::find_func_unqualified(
          to_string_view(func), *pc->thd->mem_root, &ambiguous_extensions);

  if (vdf_desc == nullptr) {
    if (!ambiguous_extensions.empty()) {
      const std::string head = "Ambiguous VDF '" +
                               std::string(to_string_view(func)) +
                               "' - provided by multiple extensions: ";
      villagesql_error("%s", MYF(0),
                       villagesql::bounded_list_message(
                           head, ambiguous_extensions,
                           ". Use qualified name (extension.function).")
                           .c_str());
      *error = true;
      return true;
    }
    // If this looks like a '::' type method call, emit a targeted error.
    if (func.str && func.length >= 3) {
      std::string_view func_sv{func.str, func.length};
      if (func_sv.find("::") != std::string_view::npos) {
        emit_type_method_error(std::string_view{}, func);
        *error = true;
        return true;
      }
    }
    return false;  // Not found - let caller try other resolution
  }

  const std::string &ext_name = vdf_desc->extension_name();

  if (!vdf_desc->is_callable_from_sql()) {
    emit_not_callable_error(ext_name, func);
    *error = true;
    return true;
  }

  custom_add_used_routine(pc->thd->lex, pc->thd, ext_name.c_str(),
                          ext_name.length(), func.str, func.length);

  udf_func *udf =
      villagesql::make_udf_func_from_vdf(vdf_desc, *pc->thd->mem_root);
  if (udf == nullptr) {
    *error = true;
    return true;  // Handled, but with allocation error
  }

  *res = Create_udf_func::s_singleton.create(pc->thd, udf, opt_expr_list);
  if (*res == nullptr || (*res)->itemize(pc, res)) {
    *error = true;
    return true;  // Handled, but with error
  }

  return true;
}
