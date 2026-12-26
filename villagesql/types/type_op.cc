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

#include "villagesql/types/type_op.h"

#include <mutex>

#include "sql/current_thd.h"
#include "sql/log.h"
#include "sql/sql_class.h"

#include "villagesql/include/error.h"
#include "villagesql/schema/descriptor/type_context.h"
#include "villagesql/types/special_vdf_call.h"

namespace {

// Background threads have no client, and a bad stored value can fail on every
// comparison. Log the first failure per minute, plus a count of the rest.
// Error_log_throttle is not thread-safe, and purge runs several threads.
std::mutex vdf_error_throttle_mutex;
Error_log_throttle compare_error_throttle(
    Log_throttle::LOG_THROTTLE_WINDOW_SIZE, ERROR_LEVEL,
    ER_VILLAGESQL_GENERIC_MESSAGE, "villagesql",
    "VillageSQL: %lu compare VDF error(s) suppressed");
Error_log_throttle hash_error_throttle(
    Log_throttle::LOG_THROTTLE_WINDOW_SIZE, ERROR_LEVEL,
    ER_VILLAGESQL_GENERIC_MESSAGE, "villagesql",
    "VillageSQL: %lu hash VDF error(s) suppressed");

// Count of failed compare VDF calls on this thread.
thread_local uint64_t custom_type_compare_failures = 0;

// Reports a compare or hash VDF failure. A statement gets the error once, and
// its later failures are skipped since the statement already failed. With no
// client (no THD, a background THD whose diagnostics area nobody reads or
// clears, or a THD owned by another thread), it goes to the error log,
// throttled. 
void report_vdf_error(Error_log_throttle &throttle, const char *op,
                      const char *name, const char *msg) {
  THD *thd = current_thd;
  if (thd != nullptr && thd->system_thread != SYSTEM_THREAD_BACKGROUND &&
      my_thread_equal(thd->real_id, my_thread_self())) {
    if (!thd->is_error()) {
      villagesql_error("%s VDF '%s' returned error: %s", MYF(0), op, name, msg);
    }
    return;
  }
  std::lock_guard<std::mutex> lock(vdf_error_throttle_mutex);
  if (throttle.log()) return;
  LogVSQL(ERROR_LEVEL, "%s VDF '%s' returned error: %s", op, name, msg);
}

}  // namespace

namespace villagesql {

EncodeOp::EncodeOp(const EncodeFunction &func, const TypeParameters &params)
    : fn_(func.fn()), vdf_(func.vdf()), params_(params) {}

DecodeOp::DecodeOp(const DecodeFunction &func, const TypeParameters &params)
    : fn_(func.fn()), vdf_(func.vdf()), params_(params) {}

CompareOp::CompareOp(const CompareFunction &func, const TypeParameters &params)
    : fn_(func.fn()), vdf_(func.vdf()), params_(params) {}

int CompareOp::invoke(const unsigned char *data1, size_t len1,
                      const unsigned char *data2, size_t len2) const {
  if (fn_ != nullptr) {
    return fn_(data1, len1, data2, len2);
  }

  const TypeParameterSlice tp(params_.abi_params());
  SpecialVdfCall<IntResult, CustomArg, CustomArg> call(vdf_);
  call.init(NoInitData{}, tp, tp);
  auto result = call.invoke(BinarySlice{data1, len1}, BinarySlice{data2, len2});
  if (!result) {
    ++custom_type_compare_failures;
    report_vdf_error(compare_error_throttle, "compare", call.name(),
                     call.error_msg());
    return 0;
  }
  return static_cast<int>(*result);
}

uint64_t custom_type_compare_failures_on_thread() {
  return custom_type_compare_failures;
}

HashOp::HashOp(const HashFunction &func, const TypeParameters &params)
    : fn_(func.fn()), vdf_(func.vdf()), params_(params) {}

size_t HashOp::invoke(const unsigned char *data, size_t len) const {
  if (fn_ != nullptr) {
    return fn_(data, len);
  }

  SpecialVdfCall<IntResult, CustomArg> call(vdf_);
  call.init(NoInitData{}, TypeParameterSlice(params_.abi_params()));
  auto result = call.invoke(BinarySlice{data, len});
  if (!result) {
    report_vdf_error(hash_error_throttle, "hash", call.name(),
                     call.error_msg());
    return 0;
  }
  return static_cast<size_t>(*result);
}

}  // namespace villagesql
