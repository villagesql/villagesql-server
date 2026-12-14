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

#include "villagesql/types/type_encoder.h"

#include <cassert>
#include <cstdio>
#include <cstring>

#include "my_alloc.h"
#include "my_base.h"
#include "mysqld_error.h"
#include "sql_string.h"
#include "template_utils.h"
#include "villagesql/include/error.h"

namespace villagesql {

TypeEncoder::TypeEncoder(const TypeContext *tc, MEM_ROOT &mem_root)
    : type_context_(tc),
      mem_root_(&mem_root),
      // Fixed-length types encode into persisted_length bytes; variable-length
      // types encode into a buffer sized to the type's max_persisted_length
      // upper bound and set the actual length per value.
      buffer_size_(static_cast<size_t>(tc->field_buffer_length())) {
  assert(tc != nullptr);
  assert(buffer_size_ > 0);

  const EncodeOp &op = tc->encode_op();
  if (op.vdf() != nullptr) {
    vdf_call_.emplace(op.vdf());
    const auto &params = op.parameters();
    vdf_call_->init(TypeParameterSlice(params.count(), params.key_data(),
                                       params.value_data()),
                    NoInitData{});
  } else {
    fn_ = op.fn();
  }

  const std::optional<EncodeOp> &binary_op = tc->from_binary_op();
  if (binary_op.has_value()) {
    binary_call_.emplace(binary_op->vdf());
    const auto &params = binary_op->parameters();
    binary_call_->init(TypeParameterSlice(params.count(), params.key_data(),
                                          params.value_data()),
                       NoInitData{});
  }
}

bool TypeEncoder::validate_length(size_t length, EncodeOutcome &outcome) {
  const bool variable_length = type_context_->is_variable_length();
  if (variable_length ? (length <= buffer_size_) : (length == buffer_size_)) {
    return true;
  }

  snprintf(
      length_error_, sizeof(length_error_),
      "Encode for custom type '%s' returned %zu bytes; expected %s%zu bytes",
      type_context_->qualified_name().c_str(), length,
      variable_length ? "0.." : "", buffer_size_);
  outcome.result_type = VEF_RESULT_ERROR;
  outcome.message = length_error_;
  outcome.invalid_length = true;
  return false;
}

bool TypeEncoder::Init() {
  buffer_ = new (mem_root_) char[buffer_size_];
  if (should_assert_if_null(buffer_)) {
    my_error(ER_OUTOFMEMORY, MYF(ME_FATALERROR), buffer_size_);
    return true;
  }
  return false;
}

template <typename Call>
String *TypeEncoder::vdf_result(Call &call, std::optional<size_t> r,
                                EncodeOutcome &outcome) {
  if (!r) {
    outcome.result_type = call.result_type();
    outcome.message = call.error_msg();
    return nullptr;
  }

  if (call.alt_bin_buf() != nullptr) {
    // TODO(villagesql-beta): support the extension returning alternate
    // buffers
    return nullptr;
  }

  if (!validate_length(*r, outcome)) return nullptr;

  result_.set(buffer_, *r, &my_charset_bin);
  return &result_;
}

String *TypeEncoder::encode_binary(const String &from, EncodeOutcome &outcome) {
  assert(binary_call_.has_value());
  outcome = EncodeOutcome{};
  auto r =
      binary_call_->invoke(from, pointer_cast<uchar *>(buffer_), buffer_size_);
  return vdf_result(*binary_call_, r, outcome);
}

String *TypeEncoder::encode(const String &from, EncodeOutcome &outcome) {
  outcome = EncodeOutcome{};

  if (vdf_call_.has_value()) {
    auto r =
        vdf_call_->invoke(from, pointer_cast<uchar *>(buffer_), buffer_size_);
    return vdf_result(*vdf_call_, r, outcome);
  } else {
    // TODO(villagesql-beta): Remove suport for these raw functions
    assert(fn_ != nullptr);
    size_t actual_length = 0;
    if (fn_(pointer_cast<uchar *>(buffer_), buffer_size_, from.ptr(),
            from.length(), &actual_length)) {
      return nullptr;
    }
    if (!validate_length(actual_length, outcome)) return nullptr;
    result_.set(buffer_, actual_length, &my_charset_bin);
  }

  return &result_;
}

}  // namespace villagesql
