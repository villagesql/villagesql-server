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

#include "villagesql/system_views/custom_column_type.h"

#include <string>

#include "mysql/strings/m_ctype.h"
#include "villagesql/types/util.h"

namespace villagesql {

bool Item_func_internal_get_custom_column_type::resolve_type(THD *) {
  // The length is that of MEDIUMTEXT, the type of
  // mysql.columns.column_type_utf8 that the view falls back to. COALESCE takes
  // the larger length of the two, so anything larger would change the length
  // COLUMN_TYPE reports.
  constexpr uint32 kMediumTextLength = (1U << 24) - 1;
  set_data_type_string(kMediumTextLength, DTCollation(&my_charset_utf8mb4_bin,
                                                      DERIVATION_IMPLICIT));
  set_nullable(true);
  null_on_null = false;
  return false;
}

String *Item_func_internal_get_custom_column_type::val_str(String *str) {
  String buf[4];
  std::string values[4];
  for (int i = 0; i < 4; i++) {
    const String *value = args[i]->val_str(&buf[i]);
    if (value == nullptr) {
      null_value = true;
      return nullptr;
    }
    values[i].assign(value->ptr(), value->length());
  }

  std::string name;
  if (GetCustomTypeName(values[0], values[1], values[2], values[3], &name)) {
    null_value = true;
    return nullptr;
  }

  null_value = false;
  str->copy(name.c_str(), name.length(), &my_charset_utf8mb4_bin);
  return str;
}

}  // namespace villagesql
