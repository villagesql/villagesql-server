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

#ifndef VILLAGESQL_SYSTEM_VIEWS_CUSTOM_COLUMN_TYPE_INCLUDED
#define VILLAGESQL_SYSTEM_VIEWS_CUSTOM_COLUMN_TYPE_INCLUDED

#include "sql/item_strfunc.h"

namespace villagesql {

// INTERNAL_GET_CUSTOM_COLUMN_TYPE(extension_name, type_name,
//                                 extension_version, type_parameters)
//
// Returns the type of a custom column in the same form as SHOW CREATE TABLE,
// e.g. "vsql_tvector.TVECTOR(3)", from the columns of its
// villagesql.custom_columns row. INFORMATION_SCHEMA.COLUMNS.COLUMN_TYPE uses
// it, so SHOW COLUMNS and DESCRIBE show the parameters too (they read from
// INFORMATION_SCHEMA.COLUMNS).
//
// Returns NULL for a column that is not custom (extension_name is NULL). It
// also returns NULL when the type is not loaded, the stored parameters do not
// parse, or the TypeContext cannot be created, so that the view falls back to
// the type text saved in the data dictionary.
class Item_func_internal_get_custom_column_type final : public Item_str_func {
 public:
  Item_func_internal_get_custom_column_type(const POS &pos, Item *a, Item *b,
                                            Item *c, Item *d)
      : Item_str_func(pos, a, b, c, d) {}

  enum Functype functype() const override { return DD_INTERNAL_FUNC; }
  bool resolve_type(THD *) override;

  const char *func_name() const override {
    return "internal_get_custom_column_type";
  }

  String *val_str(String *str) override;
};

}  // namespace villagesql

#endif  // VILLAGESQL_SYSTEM_VIEWS_CUSTOM_COLUMN_TYPE_INCLUDED
