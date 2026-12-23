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

#include "villagesql/system_views/custom_index_property.h"

#include <cstdint>
#include <cstring>
#include <memory>

#include "my_dbug.h"
#include "mysql/components/services/log_builtins.h"
#include "mysqld_error.h"
#include "sql/dd/properties.h"
#include "sql_string.h"
#include "villagesql/sdk/include/villagesql/abi/preview/storage.h"

namespace {

// InnoDB se_private_data keys locating the mapping index, see
// dd_index_key_strings in storage/innobase/include/dict0dd.h.
constexpr const char *kSpaceIdKey = "space_id";
constexpr const char *kRootKey = "root";

}  // namespace

longlong Item_func_internal_get_custom_index_property::val_int() {
  DBUG_TRACE;
  null_value = true;

  String options;
  String *options_ptr = args[0]->val_str(&options);
  if (options_ptr == nullptr) return 0;

  String key_buf;
  String *key_ptr = args[1]->val_str(&key_buf);
  if (key_ptr == nullptr) return 0;

  std::unique_ptr<dd::Properties> p(
      dd::Properties::parse_properties(options_ptr->c_ptr_safe()));

  // Warn if the property string is corrupt, like the sibling INTERNAL_*
  // functions do.
  if (!p.get()) {
    LogErr(WARNING_LEVEL, ER_WARN_PROPERTY_STRING_PARSE_FAILED,
           options_ptr->c_ptr_safe());
    assert(false);
    return 0;
  }

  const char *key = key_ptr->c_ptr_safe();

  // InnoDB writes space_id and root for every index, so neither tells by
  // itself whether a mapping index exists. A root of
  // VEF_STORAGE_PAGE_NUM_INVALID means there is none, and then both keys are
  // NULL.
  if (strcmp(key, kSpaceIdKey) == 0 || strcmp(key, kRootKey) == 0) {
    uint64_t root = VEF_STORAGE_PAGE_NUM_INVALID;
    if (!p->exists(kRootKey) || p->get(kRootKey, &root) ||
        root == VEF_STORAGE_PAGE_NUM_INVALID)
      return 0;
  }

  uint64_t value = 0;
  if (!p->exists(key) || p->get(key, &value)) return 0;

  null_value = false;
  return static_cast<longlong>(value);
}
