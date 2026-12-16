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

#include "villagesql/sql/rpl_custom_types.h"

#include "mysqld_error.h"
#include "sql/derror.h"
#include "sql/field.h"
#include "sql/rpl_rli.h"
#include "sql/rpl_utility.h"
#include "sql/sql_class.h"
#include "sql/table.h"
#include "sql_string.h"
#include "villagesql/schema/descriptor/type_context.h"

namespace villagesql {

namespace {

void AppendUint2(std::string *out, size_t value) {
  uchar buf[2];
  int2store(buf, static_cast<uint16_t>(value));
  out->append(reinterpret_cast<const char *>(buf), sizeof(buf));
}

void AppendString(std::string *out, const std::string &value) {
  AppendUint2(out, value.size());
  out->append(value);
}

}  // namespace

bool CustomTypesEventBody(const TABLE *table, uint64_t table_id,
                          std::string *body) {
  std::string entries;
  for (uint i = 0; i < table->s->fields; ++i) {
    const Field *field = table->field[i];
    if (!field->has_type_context()) continue;
    const TypeContext *tc = field->get_type_context();
    AppendUint2(&entries, i);
    AppendString(&entries, tc->qualified_base_name());
    AppendString(&entries, tc->parameters().str());
  }
  if (entries.empty()) return false;

  body->assign(kCustomTypesMagic);
  body->push_back(static_cast<char>(kCustomTypesKindColumns));
  uchar id[6];
  int6store(id, table_id);
  body->append(reinterpret_cast<const char *>(id), sizeof(id));
  body->append(entries);
  return true;
}

bool CheckReplicatedCustomTypes(THD *thd, Relay_log_info *rli,
                                const RPL_Table_ref *ref) {
  if (ref->m_custom_types == nullptr) return false;
  const TABLE *table = ref->table;
  bool mismatch = false;
  const bool parsed = ForEachCustomColumnType(
      ref->m_custom_types, ref->m_custom_types_len,
      [&](const CustomColumnType &entry) {
        // A source column the replica table does not have is not applied.
        if (mismatch || entry.column >= table->s->fields) return;
        const Field *field = table->field[entry.column];
        const std::string source_type =
            CustomTypeText(entry.type_name, entry.parameters);
        std::string target_type;
        if (field->has_type_context()) {
          const TypeContext *tc = field->get_type_context();
          if (tc->qualified_base_name() == entry.type_name &&
              tc->parameters().str() == entry.parameters) {
            return;
          }
          target_type =
              CustomTypeText(tc->qualified_base_name(), tc->parameters().str());
        } else {
          char buf[MAX_FIELD_WIDTH];
          String type(buf, sizeof(buf), &my_charset_latin1);
          field->sql_type(type);
          target_type.assign(type.ptr(), type.length());
        }
        mismatch = true;
        thd->is_slave_error = true;
        rli->report(ERROR_LEVEL, ER_SERVER_REPLICA_CONVERSION_FAILED,
                    ER_THD(thd, ER_SERVER_REPLICA_CONVERSION_FAILED),
                    static_cast<int>(entry.column), table->s->db.str,
                    table->s->table_name.str, source_type.c_str(),
                    target_type.c_str());
      });
  if (!parsed && !mismatch) {
    thd->is_slave_error = true;
    rli->report(ERROR_LEVEL, ER_SERVER_REPLICA_CONVERSION_FAILED,
                ER_THD(thd, ER_SERVER_REPLICA_CONVERSION_FAILED), 0,
                table->s->db.str, table->s->table_name.str,
                "malformed custom column types event", "?");
    return true;
  }
  return mismatch;
}

}  // namespace villagesql
