// Copyright (c) 2026 VillageSQL Contributors
//
// This program is free software; you can redistribute it and/or modify
// it under the terms of the GNU General Public License, version 2.0,
// as published by the Free Software Foundation.
//
// This program is designed to work with certain software (including
// but not limited to OpenSSL) that is licensed under separate terms,
// as designated in a particular file or component or in included license
// documentation.  The authors of MySQL hereby grant you an additional
// permission to link the program and your derivative works with the
// separately licensed software that they have either included with
// the program or referenced in the documentation.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU General Public License, version 2.0, for more details.
//
// You should have received a copy of the GNU General Public License
// along with this program; if not, write to the Free Software
// Foundation, Inc., 51 Franklin St, Fifth Floor, Boston, MA 02110-1301  USA

// vsql_test_only extension: internal test types for exercising error/edge-case
// code paths that are difficult to reach with normal data.
//
// NOTE: This is an internal testing tool, not an example of how to write a
// VillageSQL extension.  For guidance on writing extensions, see the examples
// under villagesql/examples/ and the SDK documentation.
//
// Types provided:
//
//   FAULT_BLOB  - A fixed 16-byte type whose behaviour is controlled by a
//                 magic prefix in the input string:
//
//                   "OK <payload>"      Encodes and decodes successfully.
//                                       The full string is stored and returned
//                                       verbatim on decode.
//
//                   "DECODE_FAIL"       Encodes successfully (the string is
//                                       stored as-is), but decode detects the
//                                       magic string at read time and returns
//                                       an error.  Exercises the server's
//                                       decode-failure path.
//
//                   "ENCODE_FAIL"       Encode returns an error immediately,
//                                       so the value is never stored.
//                                       Exercises the server's encode-failure
//                                       path.
//
//                 Any other input is rejected by encode with an assert-style
//                 error, so tests cannot silently pass unexpected values.
//
//   NO_DEFAULT_TYPE
//              - A fixed 4-byte type with no intrinsic default. Its
//                from_string accepts only "(N)" and rejects empty string.
//
//   NO_DEFAULT_PARAM_TYPE(N)
//              - Parameterized version of NO_DEFAULT_TYPE for exercising
//                parameterized intrinsic-default failures.
//
//   NO_DEFAULT_VAR_PARAM_TYPE(N)
//              - Variable-length version of NO_DEFAULT_PARAM_TYPE (declared
//                .variable_length_type()). Same from_string that rejects the
//                empty string, so it has no intrinsic default; exercises the
//                fatal no-default path through the variable-length branch.
//
//   LARGE_DECODE_TYPE(N)
//              - Parameterized 8-byte type whose decoded string is N 'X'
//                characters.  Used to exercise the server's result-buffer
//                sizing for SQL-callable decode VDFs (e.g. T::to_string),
//                where the output size scales with the input column's
//                max_decode_buffer_length.
//
//   LARGE_BINARY_TYPE(N)
//              - Parameterized N-byte type whose to_binary writes the stored
//                bytes straight into the result buffer, without asking the
//                server to grow it.  Used to exercise the server's
//                result-buffer sizing for T::to_binary, where the output size
//                is the input column's stored size.
//
//   LARGE_VAR_BINARY_TYPE
//              - Variable-length type, up to 4096 bytes, with the same
//                to_binary.  Its result buffer is sized by
//                max_persisted_length.
//
//   Parameter-validation edge-case types (see block comment further down):
//     BAD_LEN_PARAM_TYPE(N), EMPTY_PARAMS_TYPE(N), LENIENT_PARAM_TYPE(N),
//     STRICT_PARAM_TYPE(N), EXTRA_KEY_PARAM_TYPE(N).
//
//   Intrinsic-default test types (see block comment further down):
//     DEFAULT_STR_TYPE, DEFAULT_VDF_TYPE, DEFAULT_PARAM_TYPE(N),
//     BAD_DEFAULT_LEN_TYPE, LONG_DEFAULT_TYPE.
//
//   Parameter-bound and rewrite test types (see block comment further down):
//     OVERSIZED_PARAM_TYPE(N), ADD_PARAM_TYPE(N), DROP_PARAM_TYPE(N).
//
//   Storage-size boundary test type (see block comment further down):
//     MAX_WIDTH_FIELD.
//
//   VAR_SETS_PERSISTED(N) - variable-length type whose resolve_params wrongly
//     reports a positive persisted_length (rejected at DDL time).
//   BAD_DECODE_BUF(N) - resolve_params resolves a non-positive
//     max_decode_buffer_length (rejected at DDL time).

#include <villagesql/vsql.h>

#include <cassert>
#include <cinttypes>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <map>
#include <stdexcept>
#include <string>
#include <string_view>

// Storage layout: 16 bytes, zero-padded.
// The input string is stored verbatim (up to 16 bytes); trailing zero bytes
// are stripped on decode to reconstruct the original string.  Decode then
// checks the reconstructed string against the known sentinels to determine
// whether to succeed or fail.

constexpr int64_t kFaultBlobSize = 16;

constexpr std::string_view kPrefixOk = "OK ";
constexpr std::string_view kDecodeFail = "DECODE_FAIL";
constexpr std::string_view kDecodeThrow = "DECODE_THROW";
constexpr std::string_view kEncodeFail = "ENCODE_FAIL";
constexpr std::string_view kEncodeThrow = "ENCODE_THROW";
constexpr std::string_view kCompareThrow = "COMPARE_THROW";
constexpr std::string_view kHashThrow = "HASH_THROW";

// The value stored for a NOT NULL column that takes the intrinsic default.
// Deliberately not the empty string, so a test can tell the default apart from
// a stored empty value: both would otherwise be all-zero bytes.
constexpr std::string_view kIntrinsicDefault = "OK default";

// Sentinels for the three non-VALUE results an encode VDF can return. Each
// exercises a distinct outcome the server is meant to tell apart: SQL NULL,
// a warning carrying the extension's own text, and an error carrying it.
constexpr std::string_view kEncodeNull = "ENCODE_NULL";
constexpr std::string_view kEncodeWarn = "ENCODE_WARN";
constexpr std::string_view kEncodeError = "ENCODE_ERROR";

// Numbers passed from mysql tests to trigger throw operation.
// Need several different numbers to differentiate which function
// should throw when not using strings as trigger.
constexpr int64_t kThrowToStringsLength = 20;
constexpr int64_t kThrowStrictIntToParamsValue = 86;
constexpr int64_t kThrowParseLength = 100;

void fault_blob_encode(std::string_view from, vsql::CustomResult out) {
  if (from == kEncodeFail) {
    return;  // encode failure - wrapper default warning surfaces
  }

  if (from == kEncodeThrow) {
    throw std::runtime_error("fault_blob_encode throw");
  }

  if (from == kEncodeNull) {
    out.set_null();  // the value is SQL NULL, not a failure
    return;
  }

  if (from == kEncodeWarn) {
    out.warning("fault_blob: encode warning sentinel");
    return;
  }

  if (from == kEncodeError) {
    out.error("fault_blob: encode error sentinel");
    return;
  }

  auto buf = out.buffer();
  if (from.substr(0, kPrefixOk.size()) == kPrefixOk || from == kDecodeFail ||
      from == kDecodeThrow || from == kCompareThrow || from == kHashThrow) {
    if (from.size() > buf.size()) return;  // input too long
    memset(buf.data(), 0, buf.size());
    memcpy(buf.data(), from.data(), from.size());
    out.set_length(kFaultBlobSize);
    return;
  }

  // Empty string encodes as all-zeros (used as intrinsic default).
  if (from.empty()) {
    memset(buf.data(), 0, buf.size());
    out.set_length(kFaultBlobSize);
    return;
  }

  // Unrecognised prefix - crash loudly so tests cannot silently pass bad input.
  assert(false &&
         "fault_blob_encode: unrecognised prefix (expected 'OK ', "
         "'DECODE_FAIL', 'DECODE_THROW', 'ENCODE_FAIL', 'ENCODE_THROW', "
         "'ENCODE_NULL', 'ENCODE_WARN', 'ENCODE_ERROR', 'HASH_THROW', or "
         "'COMPARE_THROW')");
  abort();
}

void fault_blob_decode(vsql::CustomArg in, vsql::StringResult out) {
  auto data = in.value();
  if (data.size() < static_cast<size_t>(kFaultBlobSize)) {
    return;  // error: truncated value (wrapper default ERROR)
  }

  // Reconstruct the string by stripping trailing zero padding.
  size_t len = kFaultBlobSize;
  while (len > 0 && data[len - 1] == 0) --len;

  std::string_view stored(reinterpret_cast<const char *>(data.data()), len);

  if (stored == kDecodeFail) {
    return;  // decode failure - this is the path under test
  }

  if (stored == kDecodeThrow) {
    throw std::runtime_error("fault_blob_decode throw");
  }

  auto buf = out.buffer();
  if (buf.size() < len) {
    return;  // error: output buffer too small
  }

  memcpy(buf.data(), data.data(), len);
  out.set_length(len);
}

int fault_blob_compare(vsql::CustomArg a, vsql::CustomArg b) {
  auto va = a.value();
  auto vb = b.value();

  if (kCompareThrow.size() <= va.size() &&
      0 == memcmp(va.data(), kCompareThrow.data(), kCompareThrow.size())) {
    throw std::runtime_error("fault_blob_compare throw");
  }

  if (kCompareThrow.size() <= vb.size() &&
      0 == memcmp(vb.data(), kCompareThrow.data(), kCompareThrow.size())) {
    throw std::runtime_error("fault_blob_compare throw");
  }

  size_t cmp_len = va.size() < vb.size() ? va.size() : vb.size();
  int r = memcmp(va.data(), vb.data(), cmp_len);
  if (r != 0) return r;
  if (va.size() < vb.size()) return -1;
  if (va.size() > vb.size()) return 1;
  return 0;
}

// Not a real hash, but sufficient for the throw test.
size_t fault_blob_hash(vsql::CustomArg in) {
  auto va = in.value();
  if (kHashThrow.size() <= va.size() &&
      0 == memcmp(va.data(), kHashThrow.data(), kHashThrow.size())) {
    throw std::runtime_error("fault_blob_hash throw");
  }

  return static_cast<size_t>(*va.data());
}

constexpr int64_t kNoDefaultSize = 4;

void no_default_encode(std::string_view from, vsql::CustomResult out) {
  unsigned int nn = 0;
  char tmp[64];
  size_t copy = from.size() < sizeof(tmp) - 1 ? from.size() : sizeof(tmp) - 1;
  memcpy(tmp, from.data(), copy);
  tmp[copy] = '\0';
  if (sscanf(tmp, "(%u)", &nn) != 1) return;
  auto buffer = out.buffer();
  if (buffer.size() < static_cast<size_t>(kNoDefaultSize)) return;
  buffer[0] = static_cast<unsigned char>(nn);
  buffer[1] = buffer[2] = buffer[3] = 0;
  out.set_length(static_cast<size_t>(kNoDefaultSize));
}

void no_default_decode(vsql::CustomArg in, vsql::StringResult out) {
  auto buffer = in.value();
  if (buffer.size() < static_cast<size_t>(kNoDefaultSize)) return;
  auto buf = out.buffer();
  int written = snprintf(buf.data(), buf.size(), "(%u)", buffer[0]);
  if (written < 0) return;
  out.set_length(static_cast<size_t>(written));
}

int no_default_compare(vsql::CustomArg, vsql::CustomArg) { return 0; }

struct NoDefaultParams {
  int64_t length;

  static NoDefaultParams parse(
      const std::map<std::string, std::string> &params) {
    auto it = params.find("length");
    return NoDefaultParams{std::strtoll(it->second.c_str(), nullptr, 0)};
  }

  static void to_strings(const NoDefaultParams &p,
                         std::map<std::string, std::string> &out) {
    out["length"] = std::to_string(p.length);
  }
};

bool no_default_int_to_params(int64_t value,
                              std::map<std::string, std::string> &params,
                              char *error_msg) {
  if (value <= 0) {
    snprintf(error_msg, VEF_MAX_ERROR_LEN,
             "NO_DEFAULT_PARAM_TYPE length must be positive");
    return true;
  }
  params["length"] = std::to_string(value);
  return false;
}

bool no_default_resolve_params(const std::map<std::string, std::string> &params,
                               vsql::ResolvedTypeParams *result,
                               char *error_msg) {
  auto it = params.find("length");
  if (it == params.end()) {
    snprintf(error_msg, VEF_MAX_ERROR_LEN,
             "NO_DEFAULT_PARAM_TYPE length is required");
    return true;
  }
  int64_t length = std::strtoll(it->second.c_str(), nullptr, 0);
  if (length <= 0) {
    snprintf(error_msg, VEF_MAX_ERROR_LEN,
             "NO_DEFAULT_PARAM_TYPE length must be positive");
    return true;
  }
  result->persisted_length = length;
  result->max_decode_buffer_length = 16;
  return false;
}

void no_default_param_encode(vsql::MaybeParams<NoDefaultParams> &params,
                             std::string_view from, vsql::CustomResult out) {
  if (!params.is_known()) params.set(NoDefaultParams{kNoDefaultSize});
  no_default_encode(from, out);
}

// resolve_params for the variable-length no-default type.
bool no_default_var_resolve_params(
    const std::map<std::string, std::string> &params,
    vsql::ResolvedTypeParams *result, char *error_msg) {
  auto it = params.find("length");
  if (it == params.end()) {
    snprintf(error_msg, VEF_MAX_ERROR_LEN,
             "NO_DEFAULT_VAR_PARAM_TYPE length is required");
    return true;
  }
  int64_t length = std::strtoll(it->second.c_str(), nullptr, 0);
  if (length <= 0) {
    snprintf(error_msg, VEF_MAX_ERROR_LEN,
             "NO_DEFAULT_VAR_PARAM_TYPE length must be positive");
    return true;
  }
  assert(result->persisted_length <= 0);
  result->max_decode_buffer_length = 16;
  return false;
}

void no_default_param_decode(vsql::CustomArgWith<NoDefaultParams> in,
                             vsql::StringResult out) {
  auto buffer = in.value();
  if (buffer.size() < static_cast<size_t>(kNoDefaultSize)) return;
  auto buf = out.buffer();
  int written = snprintf(buf.data(), buf.size(), "(%u)", buffer[0]);
  if (written < 0) return;
  out.set_length(static_cast<size_t>(written));
}

int no_default_param_compare(vsql::CustomArgWith<NoDefaultParams>,
                             vsql::CustomArgWith<NoDefaultParams>) {
  return 0;
}

// LARGE_DECODE_TYPE(length): parameterized 8-byte type whose decoded string
// is `length` copies of 'X'.  The persisted value is opaque; only the type
// parameter controls the decoded size.  Used to exercise the server's
// result-buffer sizing for STRING-returning VDFs (T::to_string), where the
// output can exceed the historical 256-byte default and must instead be
// sized from the input's max_decode_buffer_length.

constexpr int64_t kLargeDecodePersistedLen = 8;

struct LargeDecodeParams {
  int64_t length;

  static LargeDecodeParams parse(
      const std::map<std::string, std::string> &params) {
    auto it = params.find("length");
    return LargeDecodeParams{std::strtoll(it->second.c_str(), nullptr, 0)};
  }

  static void to_strings(const LargeDecodeParams &p,
                         std::map<std::string, std::string> &out) {
    out["length"] = std::to_string(p.length);
  }
};

bool large_decode_int_to_params(int64_t value,
                                std::map<std::string, std::string> &params,
                                char *error_msg) {
  if (value <= 0) {
    snprintf(error_msg, VEF_MAX_ERROR_LEN,
             "LARGE_DECODE_TYPE length must be positive");
    return true;
  }
  params["length"] = std::to_string(value);
  return false;
}

bool large_decode_resolve_params(
    const std::map<std::string, std::string> &params,
    vsql::ResolvedTypeParams *result, char *error_msg) {
  auto it = params.find("length");
  if (it == params.end()) {
    snprintf(error_msg, VEF_MAX_ERROR_LEN,
             "LARGE_DECODE_TYPE length is required");
    return true;
  }
  int64_t length = std::strtoll(it->second.c_str(), nullptr, 0);
  if (length <= 0) {
    snprintf(error_msg, VEF_MAX_ERROR_LEN,
             "LARGE_DECODE_TYPE length must be positive");
    return true;
  }
  result->persisted_length = kLargeDecodePersistedLen;
  result->max_decode_buffer_length = length;
  return false;
}

void large_decode_encode(vsql::MaybeParams<LargeDecodeParams> &params,
                         std::string_view /*from*/, vsql::CustomResult out) {
  // Input is ignored; we just need a valid-sized blob so INSERT works.
  if (!params.is_known()) params.set(LargeDecodeParams{1});
  auto buf = out.buffer();
  if (buf.size() < static_cast<size_t>(kLargeDecodePersistedLen)) return;
  memset(buf.data(), 0, kLargeDecodePersistedLen);
  out.set_length(static_cast<size_t>(kLargeDecodePersistedLen));
}

void large_decode_decode(vsql::CustomArgWith<LargeDecodeParams> in,
                         vsql::StringResult out) {
  int64_t length = in.params().length;
  auto buf = out.buffer();
  if (length < 0 || buf.size() < static_cast<size_t>(length)) {
    // Wrapper-default failure surfaces: result buffer too small.
    return;
  }
  memset(buf.data(), 'X', static_cast<size_t>(length));
  out.set_length(static_cast<size_t>(length));
}

int large_decode_compare(vsql::CustomArgWith<LargeDecodeParams>,
                         vsql::CustomArgWith<LargeDecodeParams>) {
  return 0;
}

// LARGE_BINARY_TYPE(length): parameterized type storing `length` bytes of
// 0xAB.  Its to_binary writes the stored bytes straight into the result
// buffer and fails if they do not fit, instead of calling BinaryResult::set,
// which would report the full size and have the server grow the buffer and
// re-invoke.  An SDK without that retry behaves the same way, so the result
// buffer must already be the size of the input column's stored value.

constexpr int64_t kLargeBinaryMaxLen = 4096;

struct LargeBinaryParams {
  int64_t length;

  static LargeBinaryParams parse(
      const std::map<std::string, std::string> &params) {
    auto it = params.find("length");
    return LargeBinaryParams{std::strtoll(it->second.c_str(), nullptr, 0)};
  }

  static void to_strings(const LargeBinaryParams &p,
                         std::map<std::string, std::string> &out) {
    out["length"] = std::to_string(p.length);
  }
};

bool large_binary_int_to_params(int64_t value,
                                std::map<std::string, std::string> &params,
                                char *error_msg) {
  if (value <= 0 || value > kLargeBinaryMaxLen) {
    snprintf(error_msg, VEF_MAX_ERROR_LEN,
             "LARGE_BINARY_TYPE length must be 1..%" PRId64,
             kLargeBinaryMaxLen);
    return true;
  }
  params["length"] = std::to_string(value);
  return false;
}

bool large_binary_resolve_params(
    const std::map<std::string, std::string> &params,
    vsql::ResolvedTypeParams *result, char *error_msg) {
  auto it = params.find("length");
  if (it == params.end()) {
    snprintf(error_msg, VEF_MAX_ERROR_LEN,
             "LARGE_BINARY_TYPE length is required");
    return true;
  }
  int64_t length = std::strtoll(it->second.c_str(), nullptr, 0);
  if (length <= 0 || length > kLargeBinaryMaxLen) {
    snprintf(error_msg, VEF_MAX_ERROR_LEN,
             "LARGE_BINARY_TYPE length must be 1..%" PRId64,
             kLargeBinaryMaxLen);
    return true;
  }
  result->persisted_length = length;
  result->max_decode_buffer_length = 16;
  return false;
}

void large_binary_encode(vsql::MaybeParams<LargeBinaryParams> &params,
                         std::string_view from, vsql::CustomResult out) {
  // The column's length is the value. A bare value takes its length from the
  // input, e.g. from_string('2048'), and is 1 byte if that is not a valid
  // length.
  if (!params.is_known()) {
    int64_t length = std::strtoll(std::string(from).c_str(), nullptr, 10);
    if (length <= 0 || length > kLargeBinaryMaxLen) length = 1;
    params.set(LargeBinaryParams{length});
  }
  const auto length = static_cast<size_t>(params.value().length);
  auto buf = out.buffer();
  if (buf.size() < length) return;
  memset(buf.data(), 0xAB, length);
  out.set_length(length);
}

void large_binary_decode(vsql::CustomArgWith<LargeBinaryParams>,
                         vsql::StringResult out) {
  out.set("B");
}

void large_binary_to_binary(vsql::CustomArgWith<LargeBinaryParams> in,
                            vsql::BinaryResult out) {
  auto data = in.value();
  auto buf = out.buffer();
  if (buf.size() < data.size()) {
    out.error("LARGE_BINARY_TYPE::to_binary: result buffer too small");
    return;
  }
  memcpy(buf.data(), data.data(), data.size());
  out.set_length(data.size());
}

int large_binary_compare(vsql::CustomArgWith<LargeBinaryParams>,
                         vsql::CustomArgWith<LargeBinaryParams>) {
  return 0;
}

// LARGE_VAR_BINARY_TYPE: variable-length type, up to kLargeBinaryMaxLen bytes,
// storing the input bytes.  Its to_binary fails, like LARGE_BINARY_TYPE's,
// when the value does not fit the result buffer, whose size for a
// variable-length type comes from max_persisted_length.

void large_var_binary_encode(std::string_view from, vsql::CustomResult out) {
  auto buf = out.buffer();
  if (from.size() > buf.size() || buf.size() == 0) return;
  // A value is at least 1 byte, so the empty default is a single zero byte.
  if (from.empty()) {
    buf.data()[0] = 0;
    out.set_length(1);
    return;
  }
  memcpy(buf.data(), from.data(), from.size());
  out.set_length(from.size());
}

void large_var_binary_decode(vsql::CustomArg, vsql::StringResult out) {
  out.set("B");
}

void large_var_binary_to_binary(vsql::CustomArg in, vsql::BinaryResult out) {
  auto data = in.value();
  auto buf = out.buffer();
  if (buf.size() < data.size()) {
    out.error("LARGE_VAR_BINARY_TYPE::to_binary: result buffer too small");
    return;
  }
  memcpy(buf.data(), data.data(), data.size());
  out.set_length(data.size());
}

int large_var_binary_compare(vsql::CustomArg, vsql::CustomArg) { return 0; }

// test_result_kind: exercises VEF_RESULT_WARNING vs VEF_RESULT_ERROR.
//
// Input string controls the outcome:
//
//   "WARN <msg>"   Returns VEF_RESULT_WARNING with <msg>: NULL is returned for
//                  this row, a warning is added, and execution continues.
//
//   "ERROR <msg>"  Returns VEF_RESULT_ERROR with <msg>: the statement is
//                  aborted immediately.
//
//   anything else  Returns 42 (success).
//
static void test_result_kind(vsql::StringArg input, vsql::IntResult out) {
  if (input.is_null()) {
    out.set_null();
    return;
  }
  auto sv = input.value();
  constexpr std::string_view kWarnPrefix = "WARN ";
  constexpr std::string_view kErrorPrefix = "ERROR ";
  if (sv.size() > kWarnPrefix.size() &&
      sv.substr(0, kWarnPrefix.size()) == kWarnPrefix) {
    out.warning(sv.substr(kWarnPrefix.size()));
    return;
  }
  if (sv.size() > kErrorPrefix.size() &&
      sv.substr(0, kErrorPrefix.size()) == kErrorPrefix) {
    out.error(sv.substr(kErrorPrefix.size()));
    return;
  }
  out.set(42);
}

static constexpr const char kFaultBlobTypeName[] = "FAULT_BLOB";
static constexpr const char kNoDefaultTypeName[] = "NO_DEFAULT_TYPE";
static constexpr const char kNoDefaultParamTypeName[] = "NO_DEFAULT_PARAM_TYPE";
static constexpr const char kNoDefaultVarParamTypeName[] =
    "NO_DEFAULT_VAR_PARAM_TYPE";
static constexpr const char kLargeDecodeTypeName[] = "LARGE_DECODE_TYPE";
static constexpr const char kLargeBinaryTypeName[] = "LARGE_BINARY_TYPE";
static constexpr const char kLargeVarBinaryTypeName[] = "LARGE_VAR_BINARY_TYPE";

constexpr auto FAULT_BLOB = vsql::make_type<kFaultBlobTypeName>()
                                .persisted_length(kFaultBlobSize)
                                .max_decode_buffer_length(kFaultBlobSize)
                                .from_string<&fault_blob_encode>()
                                .to_string<&fault_blob_decode>()
                                .compare<&fault_blob_compare>()
                                .hash<&fault_blob_hash>()
                                .intrinsic_default_str(kIntrinsicDefault.data())
                                .build();

// Register an uppercase type with lowercase method prefixes. Reuse the byte
// storage callbacks; this fixture tests identifier matching, not a new format.
static constexpr const char kCafeTypeName[] = "CAFÉ";
constexpr auto CAFE = [] {
  auto type = vsql::make_type<kCafeTypeName>()
                  .persisted_length(kFaultBlobSize)
                  .max_decode_buffer_length(kFaultBlobSize)
                  .from_string<&fault_blob_encode>()
                  .to_string<&fault_blob_decode>()
                  .compare<&fault_blob_compare>()
                  .intrinsic_default_str(kIntrinsicDefault.data())
                  .build();
  type.descriptor.vef_desc.encode_vdf_name = "café::from_string";
  type.descriptor.vef_desc.decode_vdf_name = "café::to_string";
  type.descriptor.vef_desc.compare_vdf_name = "café::compare";
  // embedded_funcs follows builder order: from_string, to_string, compare.
  std::get<0>(type.embedded_funcs).name_ = "café::from_string";
  std::get<1>(type.embedded_funcs).name_ = "café::to_string";
  std::get<2>(type.embedded_funcs).name_ = "café::compare";
  return type;
}();

constexpr auto NO_DEFAULT_TYPE = vsql::make_type<kNoDefaultTypeName>()
                                     .persisted_length(kNoDefaultSize)
                                     .max_decode_buffer_length(16)
                                     .from_string<&no_default_encode>()
                                     .to_string<&no_default_decode>()
                                     .compare<&no_default_compare>()
                                     .build();

constexpr auto NO_DEFAULT_PARAM_TYPE =
    vsql::make_type<kNoDefaultParamTypeName>()
        .persisted_length(-1)
        .max_decode_buffer_length(16)
        .max_persisted_length(kNoDefaultSize)
        .params<NoDefaultParams>()
        .int_to_params<&no_default_int_to_params>()
        .resolve_params<&no_default_resolve_params>()
        .from_string<&no_default_param_encode>()
        .to_string<&no_default_param_decode>()
        .compare<&no_default_param_compare>()
        .build();

// A variable-length version of NO_DEFAULT_PARAM_TYPE: same parameterized
// int_to_params/from_string (from_string only accepts "(N)" and rejects the
// empty string), but declared .variable_length_type() so it is classified as
// variable-length. Exercises the fatal "no intrinsic default" path through the
// variable-length branch of TypeContext::init_intrinsic_default (a variable
// type that cannot encode a default is unusable, same as a fixed-length type).
constexpr auto NO_DEFAULT_VAR_PARAM_TYPE =
    vsql::make_type<kNoDefaultVarParamTypeName>()
        .variable_length_type()
        .max_decode_buffer_length(16)
        .max_persisted_length(kNoDefaultSize)
        .params<NoDefaultParams>()
        .int_to_params<&no_default_int_to_params>()
        .resolve_params<&no_default_var_resolve_params>()
        .from_string<&no_default_param_encode>()
        .to_string<&no_default_param_decode>()
        .compare<&no_default_param_compare>()
        .build();

constexpr auto LARGE_DECODE_TYPE =
    vsql::make_type<kLargeDecodeTypeName>()
        .persisted_length(-1)
        .max_decode_buffer_length(1)
        .max_persisted_length(kLargeDecodePersistedLen)
        .params<LargeDecodeParams>()
        .int_to_params<&large_decode_int_to_params>()
        .resolve_params<&large_decode_resolve_params>()
        .from_string<&large_decode_encode>()
        .to_string<&large_decode_decode>()
        .compare<&large_decode_compare>()
        .build();

constexpr auto LARGE_BINARY_TYPE =
    vsql::make_type<kLargeBinaryTypeName>()
        .persisted_length(-1)
        .max_decode_buffer_length(16)
        .max_persisted_length(kLargeBinaryMaxLen)
        .params<LargeBinaryParams>()
        .int_to_params<&large_binary_int_to_params>()
        .resolve_params<&large_binary_resolve_params>()
        .from_string<&large_binary_encode>()
        .to_string<&large_binary_decode>()
        .to_binary<&large_binary_to_binary>()
        .compare<&large_binary_compare>()
        .build();

constexpr auto LARGE_VAR_BINARY_TYPE =
    vsql::make_type<kLargeVarBinaryTypeName>()
        .variable_length_type()
        .max_persisted_length(kLargeBinaryMaxLen)
        .max_decode_buffer_length(16)
        .from_string<&large_var_binary_encode>()
        .to_string<&large_var_binary_decode>()
        .to_binary<&large_var_binary_to_binary>()
        .compare<&large_var_binary_compare>()
        .build();

// ---- PVEC type: parameterized vector of N int16 values ------------------
//
// Exercises parameterized types, varargs VDFs, and aggregate VDFs together.
//
// PVEC(N) stores N*2 bytes, little-endian int16. Text format: "[v1,...,vN]".
// int_sum_all(INT, ...) -> INT  sums non-NULL INT varargs.
// pvec_norm_sq(PVEC)    -> INT  aggregate: sum of element squares per group.

constexpr int64_t kPVecMaxDim = 256;
constexpr int64_t kPVecMaxPersistedLen = kPVecMaxDim * 2;

struct PVecParams {
  int64_t dimension;

  static PVecParams parse(const std::map<std::string, std::string> &params) {
    auto it = params.find("dimension");
    return PVecParams{std::strtoll(it->second.c_str(), nullptr, 0)};
  }

  static void to_strings(const PVecParams &p,
                         std::map<std::string, std::string> &out) {
    out["dimension"] = std::to_string(p.dimension);
  }
};

bool pvec_int_to_params(int64_t value,
                        std::map<std::string, std::string> &params, char *err) {
  if (value <= 0 || value > kPVecMaxDim) {
    snprintf(err, VEF_MAX_ERROR_LEN,
             "PVEC dimension must be 1..%" PRId64 ", got %" PRId64, kPVecMaxDim,
             value);
    return true;
  }
  params["dimension"] = std::to_string(value);
  return false;
}

bool pvec_resolve_params(const std::map<std::string, std::string> &params,
                         vsql::ResolvedTypeParams *result, char *err) {
  auto it = params.find("dimension");
  if (it == params.end()) {
    snprintf(err, VEF_MAX_ERROR_LEN, "PVEC requires dimension parameter");
    return true;
  }
  int64_t dim = std::strtoll(it->second.c_str(), nullptr, 0);
  if (dim <= 0 || dim > kPVecMaxDim) {
    snprintf(err, VEF_MAX_ERROR_LEN, "PVEC dimension must be 1..%" PRId64,
             kPVecMaxDim);
    return true;
  }
  result->persisted_length = dim * 2;
  result->max_decode_buffer_length = dim * 8;  // "-32768," max per int16
  return false;
}

static void store_i16(unsigned char *buf, int16_t v) {
  buf[0] = static_cast<unsigned char>(v & 0xFF);
  buf[1] = static_cast<unsigned char>((v >> 8) & 0xFF);
}

static int16_t load_i16(const unsigned char *buf) {
  return static_cast<int16_t>(static_cast<uint16_t>(buf[0]) |
                              (static_cast<uint16_t>(buf[1]) << 8));
}

void pvec_from_string(vsql::MaybeParams<PVecParams> &p, std::string_view from,
                      vsql::CustomResult out) {
  // Empty string → zero vector. The server calls from_string('') as an
  // intrinsic-default probe when initializing a column of this type.
  if (from.empty()) {
    if (!p.is_known()) {
      out.warning("PVEC: cannot infer dimension from empty string");
      return;
    }
    auto buf = out.buffer();
    size_t byte_len = static_cast<size_t>(p.value().dimension) * 2;
    memset(buf.data(), 0, byte_len);
    out.set_length(byte_len);
    return;
  }

  std::string input(from);
  const char *s = input.c_str();
  while (*s == ' ') s++;
  if (*s != '[') {
    out.warning("PVEC: expected '['");
    return;
  }
  s++;

  auto buf = out.buffer();
  const size_t max_elem = buf.size() / 2;
  size_t count = 0;

  while (*s != '\0') {
    while (*s == ' ') s++;
    if (*s == ']') break;
    if (count >= max_elem) {
      out.warning("PVEC: too many elements");
      return;
    }
    char *endptr = nullptr;
    long val = strtol(s, &endptr, 10);
    if (endptr == s) {
      out.warning("PVEC: parse error");
      return;
    }
    store_i16(buf.data() + count * 2, static_cast<int16_t>(val));
    count++;
    s = endptr;
    while (*s == ' ') s++;
    if (*s == ',') s++;
  }
  if (*s != ']') {
    out.warning("PVEC: missing ']'");
    return;
  }

  if (p.is_known()) {
    if (count != static_cast<size_t>(p.value().dimension)) {
      out.warning("PVEC: dimension mismatch");
      return;
    }
  } else {
    p.set(PVecParams{static_cast<int64_t>(count)});
  }
  out.set_length(count * 2);
}

void pvec_to_string(vsql::CustomArgWith<PVecParams> in,
                    vsql::StringResult out) {
  const PVecParams &p = in.params();
  auto data = in.value();
  auto buf = out.buffer();
  size_t pos = 0;
  if (pos >= buf.size()) return;
  buf[pos++] = '[';
  for (int64_t i = 0; i < p.dimension; i++) {
    if (i > 0) {
      if (pos >= buf.size()) return;
      buf[pos++] = ',';
    }
    int16_t v = load_i16(data.data() + i * 2);
    int written =
        snprintf(buf.data() + pos, buf.size() - pos, "%d", static_cast<int>(v));
    if (written < 0 || pos + static_cast<size_t>(written) >= buf.size()) return;
    pos += static_cast<size_t>(written);
  }
  if (pos >= buf.size()) return;
  buf[pos++] = ']';
  out.set_length(pos);
}

int pvec_compare(vsql::CustomArgWith<PVecParams> a,
                 vsql::CustomArgWith<PVecParams> b) {
  const PVecParams &pa = a.params();
  for (int64_t i = 0; i < pa.dimension; i++) {
    int16_t va = load_i16(a.value().data() + i * 2);
    int16_t vb = load_i16(b.value().data() + i * 2);
    if (va < vb) return -1;
    if (va > vb) return 1;
  }
  return 0;
}

void int_sum_all_prerun(vsql::PrerunArgs args, vsql::PrerunResult result) {
  if (args.size() == 0) {
    result.error("int_sum_all requires at least one argument");
    return;
  }
  for (size_t i = 0; i < args.size(); i++) {
    if (!args.type_at(i).is_int() && !args.is_const_null(i)) {
      result.error("int_sum_all: argument " + std::to_string(i) +
                   " must be either INT or NULL");
      return;
    }
  }
}

void int_sum_all_impl(vsql::VarArgs args, vsql::IntResult out) {
  long long total = 0;
  for (auto a : args) {
    if (!a.is_null() && a.is_int()) total += a.as_int();
  }
  out.set(total);
}

using NormSqState = int64_t;

void pvec_norm_sq_clear(NormSqState &state) { state = 0; }

void pvec_norm_sq_accumulate(NormSqState &state,
                             vsql::CustomArgWith<PVecParams> v) {
  if (v.is_null()) return;
  const PVecParams &p = v.params();
  auto data = v.value();
  for (int64_t i = 0; i < p.dimension; i++) {
    int16_t elem = load_i16(data.data() + i * 2);
    state += static_cast<int64_t>(elem) * static_cast<int64_t>(elem);
  }
}

void pvec_norm_sq_result(const NormSqState &state, vsql::IntResult out) {
  out.set(state);
}

// real_sqrt / real_half_pi / real_avg pin down the result scale of a
// REAL-returning VDF. Each produces a value with a fraction from arguments
// that carry no scale of their own -- an INT parameter, or none at all -- so a
// result that rounds to a whole number means the scale came from the
// arguments rather than from the declared REAL return type.

static void real_sqrt_impl(vsql::IntArg n, vsql::RealResult out) {
  if (n.is_null()) {
    out.set_null();
    return;
  }
  out.set(std::sqrt(static_cast<double>(n.value())));
}

static void real_half_pi_impl(vsql::RealResult out) {
  out.set(1.5707963267948966);
}

struct RealAvgState {
  double sum;
  int64_t count;
};

void real_avg_clear(RealAvgState &state) {
  state.sum = 0;
  state.count = 0;
}

void real_avg_accumulate(RealAvgState &state, vsql::IntArg n) {
  if (n.is_null()) return;
  state.sum += static_cast<double>(n.value());
  state.count++;
}

void real_avg_result(const RealAvgState &state, vsql::RealResult out) {
  if (state.count == 0) {
    out.set_null();
    return;
  }
  out.set(state.sum / static_cast<double>(state.count));
}

// PVEC has no binary form. Its from_binary returns without setting an
// outcome, so that a call shows the SDK's default encode warning.
void pvec_from_binary(vsql::MaybeParams<PVecParams> &,
                      vsql::Span<const unsigned char>, vsql::CustomResult) {}

// Likewise its to_binary, for the SDK's default decode error.
void pvec_to_binary(vsql::CustomArgWith<PVecParams>, vsql::BinaryResult) {}

static constexpr const char kPVecTypeName[] = "PVEC";

constexpr auto PVEC = vsql::make_type<kPVecTypeName>()
                          .persisted_length(-1)
                          .max_decode_buffer_length(16)
                          .max_persisted_length(kPVecMaxPersistedLen)
                          .params<PVecParams>()
                          .int_to_params<&pvec_int_to_params>()
                          .resolve_params<&pvec_resolve_params>()
                          .from_string<&pvec_from_string>()
                          .from_binary<&pvec_from_binary>()
                          .to_string<&pvec_to_string>()
                          .to_binary<&pvec_to_binary>()
                          .compare<&pvec_compare>()
                          .build();

// ---- Parameter-validation edge-case types -------------------------------
//
// The following fixed-length parameterized types exist solely to drive the
// error/edge branches of PT_custom_type's parameter-resolution gates. They
// share a 4-byte storage layout and a single 'length' parameter; each varies
// only in how its int_to_params/resolve_params callbacks (mis)behave.
//
//   BAD_LEN_PARAM_TYPE(N)   - resolve_params returns persisted_length = -1 for
//                             a fixed-length type; every DDL use is rejected.
//   EMPTY_PARAMS_TYPE(N)    - int_to_params reports success but adds no params;
//                             the (N) form resolves to an empty parameter
//                             string.
//   LENIENT_PARAM_TYPE(N)   - resolve_params ignores unrecognized keys, so an
//                             extra key in the parameter string is accepted.
//   STRICT_PARAM_TYPE(N)    - resolve_params rejects any unrecognized key.
//   EXTRA_KEY_PARAM_TYPE(N) - int_to_params emits an extra key alongside the
//                             real one; used to check the (N) round-trip.

constexpr int64_t kParamTestSize = 4;
constexpr int64_t kSupplementaryParamLength = 65536;

struct LenParam {
  int64_t length;

  // Only the bind-hook fixtures near the bottom of this file set this, to make
  // to_strings emit more than the server's parameter buffer can hold. Left at
  // 0 the serialized form is exactly what it was, so the types sharing
  // LenParam are unaffected.
  int64_t pad_len = 0;
  std::string label{};

  static LenParam parse(const std::map<std::string, std::string> &params) {
    auto it = params.find("length");
    auto pad = params.find("pad");
    LenParam lp{
        it == params.end() ? 0 : std::strtoll(it->second.c_str(), nullptr, 0),
        pad == params.end() ? 0 : static_cast<int64_t>(pad->second.size())};
    if (kThrowParseLength == lp.length) {
      throw std::runtime_error("LenParam.length throw");
    }

    return lp;
  }

  static void to_strings(const LenParam &p,
                         std::map<std::string, std::string> &out) {
    if (kThrowToStringsLength == p.length) {
      throw std::runtime_error("LenParam.to_strings throw");
    }
    out["length"] = std::to_string(p.length);
    if (!p.label.empty()) out["label"] = p.label;
    if (p.pad_len > 0) {
      out["pad"] = std::string(static_cast<size_t>(p.pad_len), 'x');
    }
  }
};

// Working 4-byte codec shared by the parameter-validation types. Text form is
// "(N)"; the empty string encodes to all-zeros so the types have a usable
// intrinsic default and their columns can be created.
void param_test_encode(vsql::MaybeParams<LenParam> &params,
                       std::string_view from, vsql::CustomResult out) {
  if (!params.is_known()) {
    params.set(LenParam{kParamTestSize, 0,
                        from == "supplementary_params" ? "😀" : ""});
  }
  auto buf = out.buffer();
  if (buf.size() < static_cast<size_t>(kParamTestSize)) return;
  memset(buf.data(), 0, kParamTestSize);
  unsigned int nn = 0;
  if (!from.empty() && from != "supplementary_params") {
    char tmp[64];
    size_t copy = from.size() < sizeof(tmp) - 1 ? from.size() : sizeof(tmp) - 1;
    memcpy(tmp, from.data(), copy);
    tmp[copy] = '\0';
    if (sscanf(tmp, "(%u)", &nn) != 1) return;  // encode failure
  }
  buf[0] = static_cast<unsigned char>(nn);
  out.set_length(static_cast<size_t>(kParamTestSize));
}

void param_test_decode(vsql::CustomArgWith<LenParam> in,
                       vsql::StringResult out) {
  auto data = in.value();
  if (data.size() < static_cast<size_t>(kParamTestSize)) return;
  auto buf = out.buffer();
  int written = snprintf(buf.data(), buf.size(), "(%u)", data[0]);
  if (written < 0) return;
  out.set_length(static_cast<size_t>(written));
}

int param_test_compare(vsql::CustomArgWith<LenParam>,
                       vsql::CustomArgWith<LenParam>) {
  return 0;
}

// BAD_LEN_PARAM_TYPE: resolve_params deliberately reports an invalid
// persisted_length (-1) for a fixed-length type.
bool bad_len_int_to_params(int64_t value,
                           std::map<std::string, std::string> &params, char *) {
  params["length"] = std::to_string(value);
  return false;
}

bool bad_len_resolve_params(const std::map<std::string, std::string> &,
                            vsql::ResolvedTypeParams *result, char *) {
  result->persisted_length = -1;  // invalid for a fixed-length type
  result->max_decode_buffer_length = 16;
  return false;
}

// EMPTY_PARAMS_TYPE: int_to_params succeeds but adds nothing to the map.
bool empty_int_to_params(int64_t, std::map<std::string, std::string> &,
                         char *) {
  return false;  // success, but params stays empty
}

bool empty_resolve_params(const std::map<std::string, std::string> &params,
                          vsql::ResolvedTypeParams *result, char *error_msg) {
  auto it = params.find("length");
  if (it == params.end()) {
    snprintf(error_msg, VEF_MAX_ERROR_LEN, "EMPTY_PARAMS_TYPE requires length");
    return true;
  }
  result->persisted_length = kParamTestSize;
  result->max_decode_buffer_length = 16;
  return false;
}

// LENIENT_PARAM_TYPE: resolve_params reads only 'length' and silently ignores
// any other key.
bool lenient_int_to_params(int64_t value,
                           std::map<std::string, std::string> &params, char *) {
  params["length"] = std::to_string(value);
  if (value == kSupplementaryParamLength) params["label"] = "😀";
  return false;
}

bool lenient_resolve_params(const std::map<std::string, std::string> &params,
                            vsql::ResolvedTypeParams *result, char *error_msg) {
  auto it = params.find("length");
  if (it == params.end()) {
    snprintf(error_msg, VEF_MAX_ERROR_LEN,
             "LENIENT_PARAM_TYPE requires length");
    return true;
  }
  result->persisted_length = kParamTestSize;
  result->max_decode_buffer_length = 16;
  return false;
}

// STRICT_PARAM_TYPE: resolve_params rejects any key other than 'length'.
bool strict_int_to_params(int64_t value,
                          std::map<std::string, std::string> &params, char *) {
  params["length"] = std::to_string(value);
  if (kThrowStrictIntToParamsValue == value) {
    throw std::runtime_error("strict_int_to_params throw");
  }
  return false;
}

bool strict_resolve_params(const std::map<std::string, std::string> &params,
                           vsql::ResolvedTypeParams *result, char *error_msg) {
  for (const auto &kv : params) {
    if (kv.first == "throw") {
      throw std::runtime_error("strict_resolve_params throw");
    }

    if (kv.first != "length") {
      snprintf(error_msg, VEF_MAX_ERROR_LEN,
               "STRICT_PARAM_TYPE: unknown parameter '%s'", kv.first.c_str());
      return true;
    }
  }
  if (params.find("length") == params.end()) {
    snprintf(error_msg, VEF_MAX_ERROR_LEN, "STRICT_PARAM_TYPE requires length");
    return true;
  }
  result->persisted_length = kParamTestSize;
  result->max_decode_buffer_length = 16;
  return false;
}

// EXTRA_KEY_PARAM_TYPE: int_to_params emits an extra 'bogus' key alongside the
// real 'length' key.
bool extra_key_int_to_params(int64_t value,
                             std::map<std::string, std::string> &params,
                             char *) {
  params["length"] = std::to_string(value);
  params["bogus"] = "1";
  return false;
}

bool extra_key_resolve_params(const std::map<std::string, std::string> &params,
                              vsql::ResolvedTypeParams *result,
                              char *error_msg) {
  auto it = params.find("length");
  if (it == params.end()) {
    snprintf(error_msg, VEF_MAX_ERROR_LEN,
             "EXTRA_KEY_PARAM_TYPE requires length");
    return true;
  }
  result->persisted_length = kParamTestSize;
  result->max_decode_buffer_length = 16;
  return false;
}

static constexpr const char kBadLenParamTypeName[] = "BAD_LEN_PARAM_TYPE";
static constexpr const char kEmptyParamsTypeName[] = "EMPTY_PARAMS_TYPE";
static constexpr const char kLenientParamTypeName[] = "LENIENT_PARAM_TYPE";
static constexpr const char kStrictParamTypeName[] = "STRICT_PARAM_TYPE";
static constexpr const char kExtraKeyParamTypeName[] = "EXTRA_KEY_PARAM_TYPE";

constexpr auto BAD_LEN_PARAM_TYPE =
    vsql::make_type<kBadLenParamTypeName>()
        .persisted_length(-1)
        .max_decode_buffer_length(16)
        .max_persisted_length(kParamTestSize)
        .params<LenParam>()
        .int_to_params<&bad_len_int_to_params>()
        .resolve_params<&bad_len_resolve_params>()
        .from_string<&param_test_encode>()
        .to_string<&param_test_decode>()
        .compare<&param_test_compare>()
        .build();

constexpr auto EMPTY_PARAMS_TYPE = vsql::make_type<kEmptyParamsTypeName>()
                                       .persisted_length(-1)
                                       .max_decode_buffer_length(16)
                                       .max_persisted_length(kParamTestSize)
                                       .params<LenParam>()
                                       .int_to_params<&empty_int_to_params>()
                                       .resolve_params<&empty_resolve_params>()
                                       .from_string<&param_test_encode>()
                                       .to_string<&param_test_decode>()
                                       .compare<&param_test_compare>()
                                       .build();

constexpr auto LENIENT_PARAM_TYPE =
    vsql::make_type<kLenientParamTypeName>()
        .persisted_length(-1)
        .max_decode_buffer_length(16)
        .max_persisted_length(kParamTestSize)
        .params<LenParam>()
        .int_to_params<&lenient_int_to_params>()
        .resolve_params<&lenient_resolve_params>()
        .from_string<&param_test_encode>()
        .to_string<&param_test_decode>()
        .compare<&param_test_compare>()
        .build();

constexpr auto STRICT_PARAM_TYPE = vsql::make_type<kStrictParamTypeName>()
                                       .persisted_length(-1)
                                       .max_decode_buffer_length(16)
                                       .max_persisted_length(kParamTestSize)
                                       .params<LenParam>()
                                       .int_to_params<&strict_int_to_params>()
                                       .resolve_params<&strict_resolve_params>()
                                       .from_string<&param_test_encode>()
                                       .to_string<&param_test_decode>()
                                       .compare<&param_test_compare>()
                                       .build();

constexpr auto EXTRA_KEY_PARAM_TYPE =
    vsql::make_type<kExtraKeyParamTypeName>()
        .persisted_length(-1)
        .max_decode_buffer_length(16)
        .max_persisted_length(kParamTestSize)
        .params<LenParam>()
        .int_to_params<&extra_key_int_to_params>()
        .resolve_params<&extra_key_resolve_params>()
        .from_string<&param_test_encode>()
        .to_string<&param_test_decode>()
        .compare<&param_test_compare>()
        .build();

// ---- Intrinsic-default test types ---------------------------------------
//
//   DEFAULT_STR_TYPE     - fixed non-parameterized type with a valid
//                          intrinsic_default_str.
//   DEFAULT_VDF_TYPE     - fixed non-parameterized type whose default is
//                          computed by an intrinsic_default VDF.
//   DEFAULT_PARAM_TYPE(N)- parameterized type with an intrinsic_default_str,
//                          exercising per-TypeContext default pre-encoding.
//   BAD_DEFAULT_LEN_TYPE - intrinsic_default_str that encodes to the wrong
//                          length, hitting the length-mismatch error.
//   LONG_DEFAULT_TYPE    - 600-byte intrinsic_default_str that fails to
//                          encode, so the error must shorten the input it
//                          shows.

constexpr int64_t kDefaultTestSize = 4;

// Non-parameterized 4-byte codec: "(N)" text form; empty string -> zero.
void default_test_encode(std::string_view from, vsql::CustomResult out) {
  auto buf = out.buffer();
  if (buf.size() < static_cast<size_t>(kDefaultTestSize)) return;
  memset(buf.data(), 0, kDefaultTestSize);
  unsigned int nn = 0;
  if (!from.empty()) {
    char tmp[64];
    size_t copy = from.size() < sizeof(tmp) - 1 ? from.size() : sizeof(tmp) - 1;
    memcpy(tmp, from.data(), copy);
    tmp[copy] = '\0';
    if (sscanf(tmp, "(%u)", &nn) != 1) return;
  }
  buf[0] = static_cast<unsigned char>(nn);
  out.set_length(static_cast<size_t>(kDefaultTestSize));
}

void default_test_decode(vsql::CustomArg in, vsql::StringResult out) {
  auto data = in.value();
  if (data.size() < static_cast<size_t>(kDefaultTestSize)) return;
  auto buf = out.buffer();
  int written = snprintf(buf.data(), buf.size(), "(%u)", data[0]);
  if (written < 0) return;
  out.set_length(static_cast<size_t>(written));
}

int default_test_compare(vsql::CustomArg a, vsql::CustomArg b) {
  auto va = a.value();
  auto vb = b.value();
  size_t n = va.size() < vb.size() ? va.size() : vb.size();
  return memcmp(va.data(), vb.data(), n);
}

// BAD_DEFAULT_LEN_TYPE encode: the magic default string "SHORT" encodes to
// only 2 bytes, which does not match persisted_length (4).
void bad_default_len_encode(std::string_view from, vsql::CustomResult out) {
  auto buf = out.buffer();
  if (from == "SHORT") {
    if (buf.size() < 2) return;
    buf[0] = buf[1] = 0;
    out.set_length(2);  // wrong: expected persisted_length (4)
    return;
  }
  default_test_encode(from, out);
}

// intrinsic_default VDF for DEFAULT_VDF_TYPE: computes the text form "(9)".
std::string default_vdf_default(char * /*error_msg*/) { return "(9)"; }
std::string default_vdf_err_default(char *error_msg) {
  snprintf(error_msg, VEF_MAX_ERROR_LEN, "default_vdf_err_default error");
  return std::string();
}
std::string default_vdf_throw_default(char * /*error_msg*/) {
  throw std::runtime_error("default_vdf_throw_default throw");
}

static constexpr const char kDefaultStrTypeName[] = "DEFAULT_STR_TYPE";
static constexpr const char kDefaultVdfTypeName[] = "DEFAULT_VDF_TYPE";
static constexpr const char kDefaultVdfErrTypeName[] = "DEFAULT_VDF_ERR_TYPE";
static constexpr const char kDefaultVdfThrowTypeName[] =
    "DEFAULT_VDF_THROW_TYPE";
static constexpr const char kDefaultParamTypeName[] = "DEFAULT_PARAM_TYPE";
static constexpr const char kBadDefaultLenTypeName[] = "BAD_DEFAULT_LEN_TYPE";
static constexpr const char kLongDefaultTypeName[] = "LONG_DEFAULT_TYPE";

// 600 bytes, longer than an error message can hold. default_test_encode()
// rejects it, because it is not of the form "(N)".
static constexpr const char kLongDefault[] =
    "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"
    "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"
    "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"
    "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"
    "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"
    "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"
    "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"
    "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"
    "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"
    "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx";

constexpr auto DEFAULT_STR_TYPE = vsql::make_type<kDefaultStrTypeName>()
                                      .persisted_length(kDefaultTestSize)
                                      .max_decode_buffer_length(16)
                                      .from_string<&default_test_encode>()
                                      .to_string<&default_test_decode>()
                                      .compare<&default_test_compare>()
                                      .intrinsic_default_str("(7)")
                                      .build();

constexpr auto DEFAULT_VDF_TYPE =
    vsql::make_type<kDefaultVdfTypeName>()
        .persisted_length(kDefaultTestSize)
        .max_decode_buffer_length(16)
        .from_string<&default_test_encode>()
        .to_string<&default_test_decode>()
        .compare<&default_test_compare>()
        .intrinsic_default_vdf("default_vdf_type_default")
        .build();

constexpr auto DEFAULT_VDF_ERR_TYPE =
    vsql::make_type<kDefaultVdfErrTypeName>()
        .persisted_length(kDefaultTestSize)
        .max_decode_buffer_length(16)
        .from_string<&default_test_encode>()
        .to_string<&default_test_decode>()
        .compare<&default_test_compare>()
        .intrinsic_default_vdf("default_vdf_err_type_default")
        .build();

constexpr auto DEFAULT_VDF_THROW_TYPE =
    vsql::make_type<kDefaultVdfThrowTypeName>()
        .persisted_length(kDefaultTestSize)
        .max_decode_buffer_length(16)
        .from_string<&default_test_encode>()
        .to_string<&default_test_decode>()
        .compare<&default_test_compare>()
        .intrinsic_default_vdf("default_vdf_throw_type_default")
        .build();

constexpr auto DEFAULT_PARAM_TYPE =
    vsql::make_type<kDefaultParamTypeName>()
        .persisted_length(-1)
        .max_decode_buffer_length(16)
        .max_persisted_length(kParamTestSize)
        .params<LenParam>()
        .int_to_params<&lenient_int_to_params>()
        .resolve_params<&lenient_resolve_params>()
        .from_string<&param_test_encode>()
        .to_string<&param_test_decode>()
        .compare<&param_test_compare>()
        .intrinsic_default_str("(5)")
        .build();

constexpr auto BAD_DEFAULT_LEN_TYPE =
    vsql::make_type<kBadDefaultLenTypeName>()
        .persisted_length(kDefaultTestSize)
        .max_decode_buffer_length(16)
        .from_string<&bad_default_len_encode>()
        .to_string<&default_test_decode>()
        .compare<&default_test_compare>()
        .intrinsic_default_str("SHORT")
        .build();

constexpr auto LONG_DEFAULT_TYPE = vsql::make_type<kLongDefaultTypeName>()
                                       .persisted_length(kDefaultTestSize)
                                       .max_decode_buffer_length(16)
                                       .from_string<&default_test_encode>()
                                       .to_string<&default_test_decode>()
                                       .compare<&default_test_compare>()
                                       .intrinsic_default_str(kLongDefault)
                                       .build();

// ---- Parameter-bound and rewrite test types -----------------------------
//
//   OVERSIZED_PARAM_TYPE(N) - resolve_params resolves a persisted_length larger
//                             than max_persisted_length; exercises the DDL-time
//                             upper-bound check.
//   ADD_PARAM_TYPE(N)       - uses the MUTATING resolve_params overload to fill
//                             in a missing 'mode' default, so the server adopts
//                             the enlarged set as canonical. Adding keys is
//                             accepted.
//   DROP_PARAM_TYPE(N)      - uses the MUTATING overload to erase every key
//                             other than 'length'. Removing a parameter is
//                             rejected at DDL time, so this type only works
//                             when there is nothing to erase.

// OVERSIZED_PARAM_TYPE: resolves to twice its max_persisted_length.
constexpr int64_t kOversizedResolved = kParamTestSize * 2;

bool oversized_int_to_params(int64_t value,
                             std::map<std::string, std::string> &params,
                             char *) {
  params["length"] = std::to_string(value);
  return false;
}

bool oversized_resolve_params(const std::map<std::string, std::string> &params,
                              vsql::ResolvedTypeParams *result,
                              char *error_msg) {
  if (params.find("length") == params.end()) {
    snprintf(error_msg, VEF_MAX_ERROR_LEN,
             "OVERSIZED_PARAM_TYPE requires length");
    return true;
  }
  result->persisted_length =
      kOversizedResolved;  // exceeds max_persisted_length
  result->max_decode_buffer_length = 16;
  return false;
}

// ADD_PARAM_TYPE: mutating resolve_params that fills in a 'mode' default when
// the user did not supply one. The enlarged map is what the server adopts as
// canonical.
bool add_int_to_params(int64_t value,
                       std::map<std::string, std::string> &params, char *) {
  params["length"] = std::to_string(value);
  return false;
}

bool add_resolve_params(std::map<std::string, std::string> &params,
                        vsql::ResolvedTypeParams *result, char *error_msg) {
  if (params.find("length") == params.end()) {
    snprintf(error_msg, VEF_MAX_ERROR_LEN, "ADD_PARAM_TYPE requires length");
    return true;
  }
  if (params.find("mode") == params.end()) params["mode"] = "fast";
  if (params["mode"] == "supplementary_params") params["mode"] = "😀";
  result->persisted_length = kParamTestSize;
  result->max_decode_buffer_length = 16;
  return false;
}

// DROP_PARAM_TYPE: mutating resolve_params that erases any key other than
// 'length'. Erasing one the user wrote is rejected by the server.
bool drop_int_to_params(int64_t value,
                        std::map<std::string, std::string> &params, char *) {
  params["length"] = std::to_string(value);
  return false;
}

bool drop_resolve_params(std::map<std::string, std::string> &params,
                         vsql::ResolvedTypeParams *result, char *error_msg) {
  if (params.find("length") == params.end()) {
    snprintf(error_msg, VEF_MAX_ERROR_LEN, "DROP_PARAM_TYPE requires length");
    return true;
  }
  for (auto it = params.begin(); it != params.end();) {
    if (it->first != "length")
      it = params.erase(it);
    else
      ++it;
  }
  result->persisted_length = kParamTestSize;
  result->max_decode_buffer_length = 16;
  return false;
}

static constexpr const char kOversizedParamTypeName[] = "OVERSIZED_PARAM_TYPE";
static constexpr const char kAddParamTypeName[] = "ADD_PARAM_TYPE";
static constexpr const char kDropParamTypeName[] = "DROP_PARAM_TYPE";

constexpr auto OVERSIZED_PARAM_TYPE =
    vsql::make_type<kOversizedParamTypeName>()
        .persisted_length(-1)
        .max_decode_buffer_length(16)
        .max_persisted_length(kParamTestSize)
        .params<LenParam>()
        .int_to_params<&oversized_int_to_params>()
        .resolve_params<&oversized_resolve_params>()
        .from_string<&param_test_encode>()
        .to_string<&param_test_decode>()
        .compare<&param_test_compare>()
        .build();

constexpr auto ADD_PARAM_TYPE = vsql::make_type<kAddParamTypeName>()
                                    .persisted_length(-1)
                                    .max_decode_buffer_length(16)
                                    .max_persisted_length(kParamTestSize)
                                    .params<LenParam>()
                                    .int_to_params<&add_int_to_params>()
                                    .resolve_params<&add_resolve_params>()
                                    .from_string<&param_test_encode>()
                                    .to_string<&param_test_decode>()
                                    .compare<&param_test_compare>()
                                    .build();

constexpr auto DROP_PARAM_TYPE = vsql::make_type<kDropParamTypeName>()
                                     .persisted_length(-1)
                                     .max_decode_buffer_length(16)
                                     .max_persisted_length(kParamTestSize)
                                     .params<LenParam>()
                                     .int_to_params<&drop_int_to_params>()
                                     .resolve_params<&drop_resolve_params>()
                                     .from_string<&param_test_encode>()
                                     .to_string<&param_test_decode>()
                                     .compare<&param_test_compare>()
                                     .build();

// ---- Storage-size boundary test type -------------------------------------
//
// A custom column is backed by a VARBINARY field, so a type may declare at most
// 65532 bytes of storage per value.
//
// MAX_WIDTH_FIELD sits exactly on that boundary, pinning the check as "greater
// than" rather than "greater or equal": if the cap ever became exclusive, this
// extension would stop installing and every test using vsql_test_only would
// fail.
//
// None of this is custom-type specific -- a plain VARBINARY behaves identically
// at every width. 65532 is the widest that works whether or not the column is
// nullable, which is why the cap sits here rather than at 65533 (NOT NULL only)
// or 65535 (never usable).

constexpr int64_t kMaxWidthFieldLen = 65532;  // exactly the supported maximum

void max_width_encode(std::string_view /*from*/, vsql::CustomResult out) {
  auto buf = out.buffer();
  memset(buf.data(), 0, buf.size());
  out.set_length(buf.size());
}

static constexpr const char kMaxWidthFieldTypeName[] = "MAX_WIDTH_FIELD";

constexpr auto MAX_WIDTH_FIELD = vsql::make_type<kMaxWidthFieldTypeName>()
                                     .persisted_length(kMaxWidthFieldLen)
                                     .max_decode_buffer_length(16)
                                     .from_string<&max_width_encode>()
                                     .to_string<&default_test_decode>()
                                     .compare<&default_test_compare>()
                                     .build();

// VAR_SETS_PERSISTED: a variable-length type whose resolve_params wrongly
// reports a positive persisted_length.
bool var_sets_int_to_params(int64_t value,
                            std::map<std::string, std::string> &params,
                            char *) {
  params["length"] = std::to_string(value);
  return false;
}

bool var_sets_resolve_params(const std::map<std::string, std::string> &params,
                             vsql::ResolvedTypeParams *result,
                             char *error_msg) {
  if (params.find("length") == params.end()) {
    snprintf(error_msg, VEF_MAX_ERROR_LEN,
             "VAR_SETS_PERSISTED requires length");
    return true;
  }
  result->persisted_length = kParamTestSize;  // wrong: must stay <= 0 here
  result->max_decode_buffer_length = 16;
  return false;
}

// BAD_DECODE_BUF: resolve_params resolves a valid persisted_length but a
// non-positive max_decode_buffer_length, which must be > 0. Exercises the
// post-resolve_params max_decode_buffer_length check.
bool bad_decode_buf_int_to_params(int64_t value,
                                  std::map<std::string, std::string> &params,
                                  char *) {
  params["length"] = std::to_string(value);
  return false;
}

bool bad_decode_buf_resolve_params(
    const std::map<std::string, std::string> &params,
    vsql::ResolvedTypeParams *result, char *error_msg) {
  if (params.find("length") == params.end()) {
    snprintf(error_msg, VEF_MAX_ERROR_LEN, "BAD_DECODE_BUF requires length");
    return true;
  }
  result->persisted_length = kParamTestSize;  // valid
  result->max_decode_buffer_length = 0;       // invalid: must be > 0
  return false;
}

static constexpr const char kVarSetsPersistedTypeName[] = "VAR_SETS_PERSISTED";
static constexpr const char kBadDecodeBufTypeName[] = "BAD_DECODE_BUF";

constexpr auto VAR_SETS_PERSISTED =
    vsql::make_type<kVarSetsPersistedTypeName>()
        .variable_length_type()
        .max_persisted_length(kParamTestSize)
        .max_decode_buffer_length(16)
        .params<LenParam>()
        .int_to_params<&var_sets_int_to_params>()
        .resolve_params<&var_sets_resolve_params>()
        .from_string<&param_test_encode>()
        .to_string<&param_test_decode>()
        .compare<&param_test_compare>()
        .build();

constexpr auto BAD_DECODE_BUF =
    vsql::make_type<kBadDecodeBufTypeName>()
        .persisted_length(-1)
        .max_decode_buffer_length(16)
        .max_persisted_length(kParamTestSize)
        .params<LenParam>()
        .int_to_params<&bad_decode_buf_int_to_params>()
        .resolve_params<&bad_decode_buf_resolve_params>()
        .from_string<&param_test_encode>()
        .to_string<&param_test_decode>()
        .compare<&param_test_compare>()
        .build();

// Misbehaving bind_and_check_types hooks.
//
// The server cannot trust what a hook hands back, since the answers come from
// an extension, so it validates them. These functions each break one of those
// rules:
//
//   bad_bind_return_overflow   return parameters longer than the server's
//                              buffer
//   bad_bind_arg_overflow      the same for an argument's parameters
//   bad_bind_return_utf8mb3    return parameters outside utf8mb3
//   bad_bind_arg_utf8mb3       the same for an argument's parameters
//   bad_bind_name_too_long     a type name longer than the server's buffer
//   bad_bind_unknown_type      a type name that no type in this extension has
//   bad_bind_params_no_type    parameters for an argument whose type the hook
//                              never named, which a variadic call has no
//                              signature to supply
//
// These hooks are variadic. The last three have to be: the server only offers a
// hook the chance to name argument types when there is no signature to take
// them from.
//
// Each hook misbehaves on the LAST argument rather than the first, so the
// "argument N" in each message is something the test can actually check.
//
// None of the function bodies ever run: every one of these hooks fails the
// statement while it is still being resolved.

constexpr int64_t kBindPadOverflow = VEF_MAX_TYPE_PARAMS_STRING_LEN + 1;

void bad_bind_unreachable(vsql::VarArgs, vsql::IntResult out) {
  out.set(0);  // unreachable: the hook always rejects the statement
}

void bad_bind_return_overflow_impl(vsql::VarArgs,
                                   vsql::CustomResultWith<LenParam> out) {
  auto buf = out.buffer();  // unreachable, as above
  if (!buf.empty()) buf[0] = 0;
  out.set_length(0);
}

// Binding and inference use the raw parameter buffer, bypassing the
// resolve_params/int_to_params serializer. The server must validate it too.
void bad_bind_return_utf8mb3_bind(vsql::BindArgs, vsql::BindResult out) {
  out.set_return(LenParam{4, 0, "😀"});
}

void bad_bind_arg_utf8mb3_bind(vsql::BindArgs args, vsql::BindResult out) {
  if (args.size() != 0)
    out.set_arg(args.size() - 1, LENIENT_PARAM_TYPE, LenParam{4, 0, "😀"});
}

void bad_bind_return_overflow_bind(vsql::BindArgs, vsql::BindResult out) {
  out.set_return(LenParam{4, kBindPadOverflow});
}

void bad_bind_arg_overflow_bind(vsql::BindArgs args, vsql::BindResult out) {
  if (args.size() == 0) return;
  // Names a real type as well, so the parameters are what is wrong with this
  // call and not the missing name.
  out.set_arg(args.size() - 1, LENIENT_PARAM_TYPE,
              LenParam{4, kBindPadOverflow});
}

void bad_bind_name_too_long_bind(vsql::BindArgs args, vsql::BindResult out) {
  if (args.size() == 0) return;
  // Longer than VEF_MAX_TYPE_NAME_LEN. No parameters are set, so the name is
  // the only thing wrong here.
  const std::string too_long(VEF_MAX_TYPE_NAME_LEN + 1, 'T');
  out.set_arg_type(args.size() - 1, too_long.c_str());
}

void bad_bind_unknown_type_bind(vsql::BindArgs args, vsql::BindResult out) {
  if (args.size() == 0) return;
  // Short enough to fit the buffer, so this reaches the name lookup.
  out.set_arg_type(args.size() - 1, "NO_SUCH_TYPE_XYZ");
}

void bad_bind_params_no_type_bind(vsql::BindArgs args, vsql::BindResult out) {
  if (args.size() == 0) return;
  // Parameters that fit, with no set_arg_type to say what they belong to.
  out.set_arg(args.size() - 1, LenParam{4, 0});
}

// lenparam_count: an aggregate over INT that returns LENIENT_PARAM_TYPE, the
// count of non-NULL rows in its 4-byte form. The built-in rules cannot give
// the result parameters (the argument is INT), so its bind hook sets
// length=7, and the result type carries that. Covers
// AggFuncBuilder::bind_and_check_types().
struct LenCountState {
  uint8_t count;
  bool saw_row;
};

void lenparam_count_clear(LenCountState &state) {
  state.count = 0;
  state.saw_row = false;
}

void lenparam_count_accumulate(LenCountState &state, vsql::IntArg n) {
  state.saw_row = true;
  if (!n.is_null()) state.count++;
}

void lenparam_count_result(const LenCountState &state,
                           vsql::CustomResultWith<LenParam> out) {
  if (!state.saw_row) {
    out.set_null();
    return;
  }
  auto buf = out.buffer();
  if (buf.size() < static_cast<size_t>(kParamTestSize)) return;
  memset(buf.data(), 0, kParamTestSize);
  buf[0] = state.count;
  out.set_length(static_cast<size_t>(kParamTestSize));
}

constexpr int64_t kLenCountBindLength = 7;

void lenparam_count_bind(vsql::BindArgs, vsql::BindResult out) {
  out.set_return(LenParam{kLenCountBindLength});
}

// pvec_count_lenparam and pvec_count_text: aggregates over PVEC that count
// non-NULL rows, with a result of another type. pvec_count_lenparam returns
// LENIENT_PARAM_TYPE, with the parameters of lenparam_count's bind hook, and
// pvec_count_text returns the count as STRING.
void pvec_count_accumulate(LenCountState &state,
                           vsql::CustomArgWith<PVecParams> v) {
  state.saw_row = true;
  if (!v.is_null()) state.count++;
}

void pvec_count_text_result(const LenCountState &state,
                            vsql::StringResult out) {
  if (!state.saw_row) {
    out.set_null();
    return;
  }
  auto buf = out.buffer();
  int written = snprintf(buf.data(), buf.size(), "%u", state.count);
  if (written < 0 || static_cast<size_t>(written) >= buf.size()) return;
  out.set_length(static_cast<size_t>(written));
}

using namespace vsql;

VEF_GENERATE_ENTRY_POINTS(
    make_extension()
        // FAULT_BLOB type: behaviour controlled by
        // "OK"/"DECODE_FAIL"/"ENCODE_FAIL" prefix
        .type(FAULT_BLOB)
        .type(CAFE)
        .type(NO_DEFAULT_TYPE)
        .type(NO_DEFAULT_PARAM_TYPE)
        .type(NO_DEFAULT_VAR_PARAM_TYPE)
        .type(LARGE_DECODE_TYPE)
        .type(LARGE_BINARY_TYPE)
        .type(LARGE_VAR_BINARY_TYPE)
        .type(PVEC)
        // Parameter-validation edge-case types
        .type(BAD_LEN_PARAM_TYPE)
        .type(EMPTY_PARAMS_TYPE)
        .type(LENIENT_PARAM_TYPE)
        .type(STRICT_PARAM_TYPE)
        .type(EXTRA_KEY_PARAM_TYPE)
        // Intrinsic-default test types
        .type(DEFAULT_STR_TYPE)
        .type(DEFAULT_VDF_TYPE)
        .type(DEFAULT_VDF_ERR_TYPE)
        .type(DEFAULT_VDF_THROW_TYPE)
        .type(DEFAULT_PARAM_TYPE)
        .type(BAD_DEFAULT_LEN_TYPE)
        .type(LONG_DEFAULT_TYPE)
        // Parameter-bound and rewrite test types
        .type(OVERSIZED_PARAM_TYPE)
        .type(ADD_PARAM_TYPE)
        .type(DROP_PARAM_TYPE)
        // Storage-size boundary test type
        .type(MAX_WIDTH_FIELD)
        .type(VAR_SETS_PERSISTED)
        .type(BAD_DECODE_BUF)
        .func(make_intrinsic_default<&default_vdf_default>(
            "default_vdf_type_default"))
        .func(make_intrinsic_default<&default_vdf_err_default>(
            "default_vdf_err_type_default"))
        .func(make_intrinsic_default<&default_vdf_throw_default>(
            "default_vdf_throw_type_default"))
        // Test VDF: exercises VEF_RESULT_WARNING vs VEF_RESULT_ERROR
        .func(make_func<&test_result_kind>("test_result_kind")
                  .returns(INT)
                  .param(STRING)
                  .build())
        .func(make_func<&int_sum_all_impl>("int_sum_all")
                  .returns(INT)
                  .varargs()
                  .prerun<&int_sum_all_prerun>()
                  .build())
        .func(make_aggregate_func<NormSqState, &pvec_norm_sq_result>(
                  "pvec_norm_sq")
                  .returns(INT)
                  .param(PVEC)
                  .clear<&pvec_norm_sq_clear>()
                  .accumulate<&pvec_norm_sq_accumulate>()
                  .build())
        .func(make_func<&real_sqrt_impl>("real_sqrt")
                  .returns(REAL)
                  .param(INT)
                  .build())
        .func(make_func<&real_half_pi_impl>("real_half_pi")
                  .returns(REAL)
                  .no_params()
                  .build())
        .func(make_aggregate_func<RealAvgState, &real_avg_result>("real_avg")
                  .returns(REAL)
                  .param(INT)
                  .clear<&real_avg_clear>()
                  .accumulate<&real_avg_accumulate>()
                  .build())
        .func(make_aggregate_func<LenCountState, &lenparam_count_result>(
                  "lenparam_count")
                  .returns(LENIENT_PARAM_TYPE)
                  .param(INT)
                  .clear<&lenparam_count_clear>()
                  .accumulate<&lenparam_count_accumulate>()
                  .bind_and_check_types<&lenparam_count_bind>()
                  .build())
        .func(make_aggregate_func<LenCountState, &lenparam_count_result>(
                  "pvec_count_lenparam")
                  .returns(LENIENT_PARAM_TYPE)
                  .param(PVEC)
                  .clear<&lenparam_count_clear>()
                  .accumulate<&pvec_count_accumulate>()
                  .bind_and_check_types<&lenparam_count_bind>()
                  .build())
        .func(make_aggregate_func<LenCountState, &pvec_count_text_result>(
                  "pvec_count_text")
                  .returns(STRING)
                  .param(PVEC)
                  .clear<&lenparam_count_clear>()
                  .accumulate<&pvec_count_accumulate>()
                  .build())
        // Hooks that break the rules the server checks. See the block comment
        // above their definitions.
        .func(make_func<&bad_bind_return_overflow_impl>(
                  "bad_bind_return_overflow")
                  .returns(LENIENT_PARAM_TYPE)
                  .varargs()
                  .bind_and_check_types<&bad_bind_return_overflow_bind>()
                  .build())
        .func(
            make_func<&bad_bind_return_overflow_impl>("bad_bind_return_utf8mb3")
                .returns(LENIENT_PARAM_TYPE)
                .varargs()
                .bind_and_check_types<&bad_bind_return_utf8mb3_bind>()
                .build())
        .func(make_func<&bad_bind_unreachable>("bad_bind_arg_utf8mb3")
                  .returns(INT)
                  .varargs()
                  .bind_and_check_types<&bad_bind_arg_utf8mb3_bind>()
                  .build())
        .func(make_func<&bad_bind_unreachable>("bad_bind_arg_overflow")
                  .returns(INT)
                  .varargs()
                  .bind_and_check_types<&bad_bind_arg_overflow_bind>()
                  .build())
        .func(make_func<&bad_bind_unreachable>("bad_bind_name_too_long")
                  .returns(INT)
                  .varargs()
                  .bind_and_check_types<&bad_bind_name_too_long_bind>()
                  .build())
        .func(make_func<&bad_bind_unreachable>("bad_bind_unknown_type")
                  .returns(INT)
                  .varargs()
                  .bind_and_check_types<&bad_bind_unknown_type_bind>()
                  .build())
        .func(make_func<&bad_bind_unreachable>("bad_bind_params_no_type")
                  .returns(INT)
                  .varargs()
                  .bind_and_check_types<&bad_bind_params_no_type_bind>()
                  .build()))
