// Copyright (c) 2026 VillageSQL Contributors
//
// This program is free software; you can redistribute it and/or
// modify it under the terms of the GNU General Public License
// as published by the Free Software Foundation; either version 2
// of the License, or (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with this program; if not, see <https://www.gnu.org/licenses/>.

#ifndef VILLAGESQL_VDF_VDF_HANDLER_H
#define VILLAGESQL_VDF_VDF_HANDLER_H

#include <cstddef>
#include <utility>

#include "my_inttypes.h"
#include "villagesql/sdk/include/villagesql/abi/types.h"

class Item;
class Item_param;
class Item_result_field;
class String;
class THD;
struct CHARSET_INFO;
struct udf_func;

namespace villagesql {
class TypeContext;
namespace vdf {

// Handler for VDF (VillageSQL Defined Function) calling convention.
// This class encapsulates all VDF-specific state and logic, keeping the
// core udf_handler class focused on classic MySQL UDF support.
class vdf_handler {
 public:
  explicit vdf_handler(udf_func *u_d);

  // Returns true if this VDF returns a string type
  bool returns_string() const;

  // Returns true if this VDF returns a real type
  bool returns_real() const;

  // Lifecycle methods
  // fix_fields: Allocate buffers and call prerun. Returns true on error.
  bool fix_fields(THD *thd, Item_result_field *func, uint arg_count,
                  Item **arguments, String *buffers);
  // cleanup: Call postrun and reset state
  void cleanup();

  // Aggregate methods - called by udf_handler for aggregate VDFs
  void clear();
  void accumulate(bool *null_value);

  // Value accessors - called by udf_handler when is_vdf() is true
  double val_real(bool *null_value);
  longlong val_int(bool *null_value);
  String *val_str(String *str, String *save_str, const char *func_name,
                  const CHARSET_INFO *charset);

 private:
  udf_func *m_udf;
  Item **m_args{nullptr};
  String *m_buffers{nullptr};
  uint m_arg_count{0};

  vef_context_t m_context{};
  vef_vdf_args_t m_vdf_args{};
  vef_invalue_v1_t *m_invalues_v1{nullptr};
  vef_invalue_t *m_invalues{nullptr};
  vef_invalue_t **m_invalues_ptrs{nullptr};
  char *m_result_buffer{nullptr};
  size_t m_result_buffer_size{0};
  // The result buffer as fix_fields left it, allocated with the statement.
  char *m_resolved_result_buffer{nullptr};
  size_t m_resolved_result_buffer_size{0};
  char *m_error_msg{nullptr};
  // True once this statement is ready to call the VDF, after its prerun if it
  // has one. cleanup() then runs postrun, if any.
  bool m_active{false};
  // True once fix_fields has run prerun, or the function has none. False only
  // when fix_fields deferred prerun, at a first PREPARE.
  bool m_prerun_ran{false};
  const villagesql::TypeContext *m_return_type_context{nullptr};

  // Marshal arguments into m_invalues array based on declared parameter types.
  // Returns true if an argument could not be converted; the error is already
  // reported.
  bool marshal_args();

  // Helper for VDF functions that return numeric types (double or longlong)
  // Returns true on success with value in out_value, false otherwise
  template <typename T>
  bool invoke_numeric(T *out_value, bool *null_value);

  // Process result string and return appropriate String pointer
  String *result_string(const char *res, size_t res_length, String *str,
                        String *save_str, const CHARSET_INFO *charset);

  // Grow m_result_buffer to hold at least `needed` bytes, rounding up to a
  // fixed quantum so a result that grows by a few bytes row-over-row does not
  // trigger a fresh allocation each time. No-op if already large enough.
  // Returns true on allocation failure.
  bool MaybeResizeBuffer(size_t needed);

  // Call the VDF's postrun function, if any, and clear user_data.
  void RunPostrun();

  // Call the VDF's prerun function and keep the user_data it returns. The
  // function must have a prerun. Returns {failed, needs_postrun}: failed is
  // true on error, and needs_postrun is true once prerun has succeeded, so
  // that its state gets a postrun even if a later step here fails.
  std::pair<bool, bool> RunPrerun(THD *thd);

  // A generated column, DEFAULT or CHECK constraint expression is resolved
  // once, when its table is opened, and the same handler is used by every
  // statement on the table. cleanup() ran postrun at the end of the previous
  // statement, so run prerun again before the first row of the current
  // statement. Returns true on error.
  bool MaybeRerunPrerun();
};

// A statement that calls a VDF can be prepared again at EXECUTE. Preparing
// again makes new `?` objects, and MySQL moves the bound values into them
// (swap_parameter_array) only after the statement is resolved. But resolving
// already needs them: a VDF deduces a custom type's params from a string, e.g.
// TVECTOR::from_string(?), and prerun gets each `?`'s value as a constant.
// So for a statement that calls a VDF, this lends the values to the new `?`
// objects while it lives, and gives them back when destroyed, before MySQL
// moves them. Lending swaps buffers, so nothing is copied, and the code that
// runs meanwhile only reads the values. Does nothing when `from` is nullptr,
// i.e. at a first PREPARE.
class PsParamValueLoan {
 public:
  PsParamValueLoan(Item *item_list, Item_param **to, Item_param **from,
                   uint count);
  ~PsParamValueLoan();
  PsParamValueLoan(const PsParamValueLoan &) = delete;
  PsParamValueLoan &operator=(const PsParamValueLoan &) = delete;

 private:
  Item_param **m_to{nullptr};
  Item_param **m_from{nullptr};
  uint m_count{0};
};

}  // namespace vdf
}  // namespace villagesql

#endif  // VILLAGESQL_VDF_VDF_HANDLER_H
