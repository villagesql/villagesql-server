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

#include "villagesql/sql/util.h"

#include <cstring>

#include "sql/handler.h"
#include "sql/sql_class.h"
#include "sql/sql_lex.h"
#include "sql/sql_parse.h"
#include "sql/table.h"
#include "villagesql/include/error.h"
#include "villagesql/schema/schema_manager.h"

namespace villagesql {

std::string make_udf_key(const LEX_STRING &extension_name,
                         const LEX_STRING &function_name) {
  if (extension_name.str && extension_name.length > 0) {
    return std::string(extension_name.str, extension_name.length) + "." +
           std::string(function_name.str, function_name.length);
  }
  return std::string(function_name.str, function_name.length);
}

std::string make_udf_key(const char *extension, size_t ext_len,
                         const char *function, size_t func_len) {
  std::string func_str =
      func_len ? std::string(function, func_len) : std::string(function);
  if (extension && *extension) {
    std::string ext_str =
        ext_len ? std::string(extension, ext_len) : std::string(extension);
    return ext_str + "." + func_str;
  }
  return func_str;
}

LEX_STRING make_type_method_lex_string(const LEX_STRING &type_name,
                                       const LEX_STRING &method_name,
                                       MEM_ROOT *mem_root) {
  // Allocate buffer for "type_name::method_name\0"
  size_t total_len = type_name.length + 2 + method_name.length;
  char *buf = static_cast<char *>(mem_root->Alloc(total_len + 1));
  if (!buf) {
    return {nullptr, 0};
  }
  memcpy(buf, type_name.str, type_name.length);
  buf[type_name.length] = ':';
  buf[type_name.length + 1] = ':';
  memcpy(buf + type_name.length + 2, method_name.str, method_name.length);
  buf[total_len] = '\0';
  return {buf, total_len};
}

bool RequireRowBinlogForCustomColumns(THD *thd, Table_ref *tables,
                                      ulonglong *flags_write_all_set) {
  bool uses_custom_columns = false;
  for (Table_ref *table = tables; table != nullptr && !uses_custom_columns;
       table = table->next_global) {
    if (table->is_placeholder()) continue;
    uses_custom_columns = table->table->s->has_custom_columns;
  }
  if (!uses_custom_columns) return false;

  if (thd->variables.binlog_format == BINLOG_FORMAT_STMT &&
      sqlcom_can_generate_row_events(thd->lex->sql_command)) {
    villagesql_error(
        "Cannot execute statement: binlog_format = STATEMENT and the "
        "statement uses a table with a custom type column. "
        "Use binlog_format = ROW or MIXED.",
        MYF(0));
    return true;
  }
  *flags_write_all_set &= ~HA_BINLOG_STMT_CAPABLE;
  return false;
}

}  // namespace villagesql
