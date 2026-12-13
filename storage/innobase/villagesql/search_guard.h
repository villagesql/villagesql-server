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

#ifndef STORAGE_INNOBASE_VILLAGESQL_SEARCH_GUARD_H_
#define STORAGE_INNOBASE_VILLAGESQL_SEARCH_GUARD_H_

#include "my_base.h"
#include "sql/table.h"
#include "storage/innobase/villagesql/custom_column.h"

struct dict_index_t;

namespace villagesql {
namespace innodb {

// Called on every index search, so the common case is one load and one test:
// only a table whose TABLE_SHARE MaybeInjectCustomType marked read-only can
// need refusing, and the rest of the check is out of line in
// Custom_column::reject_search.
// Returns true, with an error raised, if the search must be refused.
inline bool MaybeRejectSearch(const TABLE *table, const dict_index_t *index,
                              uint key_len) {
  if (table == nullptr ||
      !(table->s->db_options_in_use & HA_OPTION_READ_ONLY_DATA)) [[likely]] {
    return false;
  }
  return Custom_column::reject_search(table, index, key_len);
}

}  // namespace innodb
}  // namespace villagesql

#endif  // STORAGE_INNOBASE_VILLAGESQL_SEARCH_GUARD_H_
