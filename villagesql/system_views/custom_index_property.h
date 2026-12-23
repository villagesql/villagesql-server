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

#ifndef VILLAGESQL_SYSTEM_VIEWS_CUSTOM_INDEX_PROPERTY_INCLUDED
#define VILLAGESQL_SYSTEM_VIEWS_CUSTOM_INDEX_PROPERTY_INCLUDED

#include "sql/item_func.h"

// INTERNAL_GET_CUSTOM_INDEX_PROPERTY(se_private_data, key), used by the
// INFORMATION_SCHEMA.CUSTOM_INDEXES view.
//
// Reads a uint64 key out of a custom index's se_private_data property string.
// Returns NULL when the key is absent. The mapping index keys, space_id and
// root, are also NULL when the index has no mapping index.
class Item_func_internal_get_custom_index_property : public Item_int_func {
 public:
  Item_func_internal_get_custom_index_property(const POS &pos, Item *a, Item *b)
      : Item_int_func(pos, a, b) {}
  longlong val_int() override;
  const char *func_name() const override {
    return "internal_get_custom_index_property";
  }
  bool resolve_type(THD *) override {
    unsigned_flag = true;
    set_nullable(true);
    null_on_null = false;
    return false;
  }
};

#endif  // VILLAGESQL_SYSTEM_VIEWS_CUSTOM_INDEX_PROPERTY_INCLUDED
