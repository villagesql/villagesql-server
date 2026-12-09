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

#ifndef VILLAGESQL_SQL_RPL_CUSTOM_TYPES_H_
#define VILLAGESQL_SQL_RPL_CUSTOM_TYPES_H_

// The custom column types event of row-based replication. Row events carry a
// custom type column as its storage, a binary VARCHAR, so on its own a replica
// cannot tell which custom type a value has. Right after the table map of a
// table with custom type columns, the source writes this event, which names
// the custom type and parameters of each such column. A replica then refuses
// to apply rows to a column that does not have the same type.
//
// The event is an IGNORABLE_LOG_EVENT, a type every server and mysqlbinlog
// knows and skips, whose body is
//
//   "VSQL" | kind (1) | table id (6) | entries
//
// and each entry is
//
//   column (2) | type name length (2) | type name |
//   parameters length (2) | parameters
//
// with the type name qualified by its extension and the parameters in their
// canonical form. Integers are little-endian.

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>

#include "my_byteorder.h"
#include "my_inttypes.h"

class Relay_log_info;
class THD;
struct RPL_Table_ref;
struct TABLE;

namespace villagesql {

inline constexpr std::string_view kCustomTypesMagic{"VSQL", 4};
inline constexpr uint8_t kCustomTypesKindColumns = 1;
// Length of the magic, the kind and the table id.
inline constexpr size_t kCustomTypesHeaderLen = 4 + 1 + 6;

// Whether [body, body + len) is the body of a custom column types event.
inline bool IsCustomTypesBody(const char *body, size_t len) {
  return len >= kCustomTypesHeaderLen &&
         std::string_view(body, kCustomTypesMagic.size()) ==
             kCustomTypesMagic &&
         static_cast<uint8_t>(body[kCustomTypesMagic.size()]) ==
             kCustomTypesKindColumns;
}

// The table id in a custom column types event body.
inline uint64_t CustomTypesTableId(const char *body) {
  return uint6korr(reinterpret_cast<const uchar *>(body) +
                   kCustomTypesMagic.size() + 1);
}

struct CustomColumnType {
  unsigned column;
  std::string_view type_name;
  std::string_view parameters;
};

// Calls f(const CustomColumnType &) for each entry in [entries, entries + len).
// Returns false if the entries are malformed.
template <typename F>
bool ForEachCustomColumnType(const char *entries, size_t len, F &&f) {
  const auto *p = reinterpret_cast<const uchar *>(entries);
  const auto *end = p + len;
  while (p < end) {
    if (end - p < 4) return false;
    CustomColumnType entry;
    entry.column = uint2korr(p);
    size_t n = uint2korr(p + 2);
    p += 4;
    if (static_cast<size_t>(end - p) < n + 2) return false;
    entry.type_name = {reinterpret_cast<const char *>(p), n};
    p += n;
    n = uint2korr(p);
    p += 2;
    if (static_cast<size_t>(end - p) < n) return false;
    entry.parameters = {reinterpret_cast<const char *>(p), n};
    p += n;
    f(entry);
  }
  return true;
}

// The type as text: "ext.TYPE", or "ext.TYPE(parameters)".
inline std::string CustomTypeText(std::string_view type_name,
                                  std::string_view parameters) {
  std::string text(type_name);
  if (!parameters.empty()) {
    text += '(';
    text += parameters;
    text += ')';
  }
  return text;
}

#ifdef MYSQL_SERVER
// Writes the body of the custom column types event for table into body and
// returns true, or returns false if table has no custom type column.
bool CustomTypesEventBody(const TABLE *table, uint64_t table_id,
                          std::string *body);

// Checks each column the source sent with a custom type against ref's table.
// Returns true, with the error reported, if one does not have the same type.
bool CheckReplicatedCustomTypes(THD *thd, Relay_log_info *rli,
                                const RPL_Table_ref *ref);
#endif

}  // namespace villagesql

#endif  // VILLAGESQL_SQL_RPL_CUSTOM_TYPES_H_
