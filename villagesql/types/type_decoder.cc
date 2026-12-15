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

#include "villagesql/types/type_decoder.h"

#include <cassert>
#include <cstring>

#include "my_alloc.h"
#include "my_base.h"
#include "my_inttypes.h"
#include "mysqld_error.h"
#include "sql_string.h"
#include "template_utils.h"
#include "villagesql/include/error.h"

namespace villagesql {

const CHARSET_INFO *PrimaryFormCharset(const TypeContext &tc) {
  return tc.descriptor()->binary_primary() ? &my_charset_bin
                                           : &my_charset_utf8mb4_bin;
}

TypeDecoder::TypeDecoder(const TypeContext &tc, MEM_ROOT &mem_root)
    : mem_root_(&mem_root),
      buffer_size_(static_cast<size_t>(tc.max_decode_buffer_length())),
      charset_(PrimaryFormCharset(tc)) {
  assert(buffer_size_ > 0);

  if (tc.descriptor()->binary_primary()) {
    // Registration requires to_binary for a binary_primary type.
    const std::optional<DecodeOp> &binary_op = tc.to_binary_op();
    assert(binary_op.has_value());
    binary_call_.emplace(binary_op->vdf());
    const auto &params = binary_op->parameters();
    binary_call_->init(NoInitData{},
                       TypeParameterSlice(params.count(), params.key_data(),
                                          params.value_data()));
    return;
  }

  const DecodeOp &op = tc.decode_op();
  if (op.vdf() != nullptr) {
    vdf_call_.emplace(op.vdf());
    const auto &params = op.parameters();
    vdf_call_->init(TypeParameterSlice{},
                    TypeParameterSlice(params.count(), params.key_data(),
                                       params.value_data()));
  } else {
    fn_ = op.fn();
  }
}

bool TypeDecoder::Init() {
  buffer_ = new (mem_root_) char[buffer_size_];
  if (!buffer_) {
    my_error(ER_OUTOFMEMORY, MYF(ME_FATALERROR), buffer_size_);
    return true;
  }
  return false;
}

bool TypeDecoder::Grow(size_t size, size_t max_length) {
  if (size > max_length) {
    last_error_msg_ = "decoded length exceeds max_allowed_packet";
    return true;
  }
  char *buffer = new (mem_root_) char[size];
  if (buffer == nullptr) {
    last_error_msg_ = "out of memory for the decoded value";
    return true;
  }
  buffer_ = buffer;
  buffer_size_ = size;
  return false;
}

DecodeResult TypeDecoder::decode(const uchar *data, size_t len, String *out,
                                 size_t max_length) {
  if (binary_call_.has_value())
    return decode_binary(data, len, out, max_length);
  if (vdf_call_.has_value()) {
    auto r = vdf_call_->invoke(BinarySlice{data, len}, buffer_, buffer_size_);
    // A longer result than the buffer holds gives its length: grow the buffer
    // and decode again.
    if (r && *r > buffer_size_) {
      if (Grow(*r, max_length)) return DecodeResult::kExtensionError;
      r = vdf_call_->invoke(BinarySlice{data, len}, buffer_, buffer_size_);
    }
    if (!r) {
      last_error_msg_ = vdf_call_->error_msg();
      return DecodeResult::kInvalidData;
    }

    if (vdf_call_->alt_str_buf() != nullptr) {
      // TODO(villagesql-general): support caller supplied buffers.
      last_error_msg_ = "VDF provided unsupported alternate output buffer";
      return DecodeResult::kExtensionError;
    }

    if (*r > buffer_size_) {
      last_error_msg_ = "decoded length exceeds the length it reported";
      return DecodeResult::kExtensionError;
    }

    out->set(buffer_, *r, charset_);
  } else {
    // TODO(villagesql-beta): remove raw func pointer
    assert(fn_ != nullptr);
    size_t decoded_length = 0;
    if (fn_(data, len, buffer_, buffer_size_, &decoded_length)) {
      last_error_msg_ = "decode function reported invalid data";
      return DecodeResult::kInvalidData;
    }

    if (should_assert_if_false(decoded_length <= buffer_size_)) {
      last_error_msg_ = "decoded length exceeds buffer";
      return DecodeResult::kExtensionError;
    }

    out->set(buffer_, decoded_length, charset_);
  }

  return DecodeResult::kSuccess;
}

DecodeResult TypeDecoder::decode_binary(const uchar *data, size_t len,
                                        String *out, size_t max_length) {
  auto r = binary_call_->invoke(BinarySlice{data, len},
                                pointer_cast<uchar *>(buffer_), buffer_size_);
  // A longer result than the buffer holds gives its length: grow the buffer
  // and decode again.
  if (r && *r > buffer_size_) {
    if (Grow(*r, max_length)) return DecodeResult::kExtensionError;
    r = binary_call_->invoke(BinarySlice{data, len},
                             pointer_cast<uchar *>(buffer_), buffer_size_);
  }
  if (!r) {
    last_error_msg_ = binary_call_->error_msg();
    return DecodeResult::kInvalidData;
  }

  if (binary_call_->alt_binary_buf() != nullptr) {
    // TODO(villagesql-general): support caller supplied buffers.
    last_error_msg_ = "VDF provided unsupported alternate output buffer";
    return DecodeResult::kExtensionError;
  }

  if (*r > buffer_size_) {
    last_error_msg_ = "binary form exceeds the length it reported";
    return DecodeResult::kExtensionError;
  }

  out->set(buffer_, *r, charset_);
  return DecodeResult::kSuccess;
}

}  // namespace villagesql
