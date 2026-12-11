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

// ABI v5 Test Extension
//
// The v3 test extension, plus a function or type for each protocol 5 feature,
// compiled against the stable_sdk/v5/ headers. Verifies that extensions built
// against v5 headers continue to load and run against the current server.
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
//   BYTES8     - Up to 8 bytes, zero padded, with from_binary and to_binary
//                (protocol 5).
//
//   VARTEXT    - A variable-length type of up to 32 bytes of text
//                (protocol 5).

#include <villagesql/vsql.h>

#include <cassert>
#include <cinttypes>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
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
constexpr std::string_view kEncodeFail = "ENCODE_FAIL";

void fault_blob_encode(std::string_view from, vsql::CustomResult out) {
  if (from == kEncodeFail) {
    return;  // encode failure - wrapper default warning surfaces
  }

  auto buf = out.buffer();
  if (from.substr(0, kPrefixOk.size()) == kPrefixOk || from == kDecodeFail) {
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
         "'DECODE_FAIL', or 'ENCODE_FAIL')");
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
  size_t cmp_len = va.size() < vb.size() ? va.size() : vb.size();
  int r = memcmp(va.data(), vb.data(), cmp_len);
  if (r != 0) return r;
  if (va.size() < vb.size()) return -1;
  if (va.size() > vb.size()) return 1;
  return 0;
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
    return NoDefaultParams{std::stoll(it->second)};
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
  int64_t length = std::stoll(it->second);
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

// PVEC(N): parameterized vector of N int16 values.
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
    return PVecParams{std::stoll(it->second)};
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
  int64_t dim = std::stoll(it->second);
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
  // Empty string -> zero vector. The server calls from_string('') as an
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
    if (!args.type_at(i).is_int()) {
      result.error("int_sum_all: argument " + std::to_string(i) +
                   " must be INT");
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

static constexpr const char kPVecTypeName[] = "PVEC";

constexpr auto PVEC =
    vsql::make_type<kPVecTypeName>()
        .persisted_length(-1)
        .max_decode_buffer_length(16)
        .max_persisted_length(kPVecMaxPersistedLen)
        .params<PVecParams, &PVecParams::parse, &PVecParams::to_strings>()
        .int_to_params<&pvec_int_to_params>()
        .resolve_params<&pvec_resolve_params>()
        .from_string<&pvec_from_string>()
        .to_string<&pvec_to_string>()
        .compare<&pvec_compare>()
        .build();

// fault_blob_hash: FNV-1a hash of the stored bytes. Covers TypeHashFunc and
// the .hash() type builder option.
static size_t fault_blob_hash(vsql::CustomArg in) {
  auto data = in.value();
  size_t h = 14695981039346656037ULL;
  for (auto b : data) {
    h ^= static_cast<size_t>(b);
    h *= 1099511628211ULL;
  }
  return h;
}

// real_double: doubles a REAL value; NULL input -> NULL output.
// Covers RealArg, RealResult, RealResult::set(), RealResult::set_null().
// Registered with .deterministic(true) to cover that builder option.
static void real_double(vsql::RealArg x, vsql::RealResult out) {
  if (x.is_null()) {
    out.set_null();
    return;
  }
  out.set(x.value() * 2.0);
}

// answer: zero-arity function. Covers the .no_params() builder method.
static void answer(vsql::IntResult out) { out.set(42); }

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

// Protocol 5 features.

// BINARY parameters and results. bin_echo returns its argument's bytes.
// str_hex returns the hex of a STRING argument's bytes, which arrive as
// utf8mb4 at protocol 5, converted from the caller's charset.
static void bin_echo(vsql::BinaryArg in, vsql::BinaryResult out) {
  if (in.is_null()) return out.set_null();
  out.set(in.value());
}

static void write_hex(const unsigned char *data, size_t len,
                      vsql::StringResult out) {
  static const char digits[] = "0123456789ABCDEF";
  auto buf = out.buffer();
  if (buf.size() < 2 * len) {
    // Report the full size, so the server grows the buffer and calls again.
    out.set_length(2 * len);
    return;
  }
  for (size_t i = 0; i < len; i++) {
    buf.data()[2 * i] = digits[data[i] >> 4];
    buf.data()[2 * i + 1] = digits[data[i] & 0xF];
  }
  out.set_length(2 * len);
}

static void str_hex(vsql::StringArg in, vsql::StringResult out) {
  if (in.is_null()) return out.set_null();
  std::string_view v = in.value();
  write_hex(reinterpret_cast<const unsigned char *>(v.data()), v.size(), out);
}

// bin_to_str returns its BINARY argument's bytes as a STRING result, valid
// utf8mb4 or not.
static void bin_to_str(vsql::BinaryArg in, vsql::StringResult out) {
  if (in.is_null()) return out.set_null();
  out.set(std::string_view(reinterpret_cast<const char *>(in.value().data()),
                           in.value().size()));
}

// const_args: the prerun admits a NULL literal, which is typed STRING,
// without admitting every STRING.
static void int_or_null_sum_prerun(vsql::PrerunArgs args,
                                   vsql::PrerunResult result) {
  for (size_t i = 0; i < args.size(); i++) {
    if (!args.type_at(i).is_int() && !args.is_const_null(i)) {
      result.error("int_or_null_sum: argument " + std::to_string(i) +
                   " must be INT or NULL");
      return;
    }
  }
}

static void int_or_null_sum(vsql::VarArgs args, vsql::IntResult out) {
  long long total = 0;
  for (auto a : args) {
    if (!a.is_null() && a.is_int()) total += a.as_int();
  }
  out.set(total);
}

// bind_and_check_types: the hook sees the text of a constant string argument
// and rejects it.
static void no_const_bind(vsql::BindArgs args, vsql::BindResult out) {
  if (args.at(0).has_const_value()) out.error("constant argument");
}

static void str_echo(vsql::StringArg in, vsql::StringResult out) {
  if (in.is_null()) return out.set_null();
  out.set(in.value());
}

// Exceptions: a VDF that throws returns an error to the statement.
static void throws(vsql::IntResult) { throw std::runtime_error("boom"); }

// on_init / on_deinit: the server calls them at load and unload.
static bool init_ran = false;
static void on_init_hook() { init_ran = true; }
static void on_deinit_hook() { init_ran = false; }
static void did_init(vsql::IntResult out) { out.set(init_ran ? 1 : 0); }

// BYTES8: up to 8 bytes, zero padded, with an encode from and a decode to its
// binary form.
constexpr size_t kBytes8Len = 8;

static void bytes8_store(const unsigned char *data, size_t len,
                         vsql::CustomResult out) {
  auto buf = out.buffer();
  if (len > kBytes8Len || buf.size() < kBytes8Len) {
    out.error("BYTES8: value longer than 8 bytes");
    return;
  }
  memset(buf.data(), 0, kBytes8Len);
  memcpy(buf.data(), data, len);
  out.set_length(kBytes8Len);
}

static void bytes8_from_string(std::string_view from, vsql::CustomResult out) {
  bytes8_store(reinterpret_cast<const unsigned char *>(from.data()),
               from.size(), out);
}

static void bytes8_from_binary(vsql::Span<const unsigned char> from,
                               vsql::CustomResult out) {
  bytes8_store(from.data(), from.size(), out);
}

static size_t bytes8_len(vsql::CustomArg in) {
  size_t n = 0;
  while (n < in.value().size() && in.value()[n] != 0) n++;
  return n;
}

static void bytes8_to_string(vsql::CustomArg in, vsql::StringResult out) {
  out.set(std::string_view(reinterpret_cast<const char *>(in.value().data()),
                           bytes8_len(in)));
}

static void bytes8_to_binary(vsql::CustomArg in, vsql::BinaryResult out) {
  out.set(vsql::Span<const unsigned char>(in.value().data(), bytes8_len(in)));
}

static int bytes8_compare(vsql::CustomArg a, vsql::CustomArg b) {
  return memcmp(a.value().data(), b.value().data(), kBytes8Len);
}

// VARTEXT: a variable-length type that stores its text as given. A
// variable-length value is at least 1 byte, so the intrinsic default is "-".
constexpr int64_t kVarTextMax = 32;

static void vartext_from_string(std::string_view from, vsql::CustomResult out) {
  auto buf = out.buffer();
  if (from.size() > static_cast<size_t>(kVarTextMax) ||
      buf.size() < from.size()) {
    out.error("VARTEXT: value longer than 32 bytes");
    return;
  }
  memcpy(buf.data(), from.data(), from.size());
  out.set_length(from.size());
}

static void vartext_to_string(vsql::CustomArg in, vsql::StringResult out) {
  out.set(std::string_view(reinterpret_cast<const char *>(in.value().data()),
                           in.value().size()));
}

static int vartext_compare(vsql::CustomArg a, vsql::CustomArg b) {
  std::string_view x(reinterpret_cast<const char *>(a.value().data()),
                     a.value().size());
  std::string_view y(reinterpret_cast<const char *>(b.value().data()),
                     b.value().size());
  return x.compare(y);
}

static void vartext_len(vsql::CustomArg in, vsql::IntResult out) {
  if (in.is_null()) return out.set_null();
  out.set(static_cast<long long>(in.value().size()));
}

static constexpr const char kFaultBlobTypeName[] = "FAULT_BLOB";
static constexpr const char kNoDefaultTypeName[] = "NO_DEFAULT_TYPE";
static constexpr const char kNoDefaultParamTypeName[] = "NO_DEFAULT_PARAM_TYPE";

constexpr auto FAULT_BLOB = vsql::make_type<kFaultBlobTypeName>()
                                .persisted_length(kFaultBlobSize)
                                .max_decode_buffer_length(kFaultBlobSize)
                                .from_string<&fault_blob_encode>()
                                .to_string<&fault_blob_decode>()
                                .compare<&fault_blob_compare>()
                                .hash<&fault_blob_hash>()
                                .build();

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
        .params<NoDefaultParams, &NoDefaultParams::parse,
                &NoDefaultParams::to_strings>()
        .int_to_params<&no_default_int_to_params>()
        .resolve_params<&no_default_resolve_params>()
        .from_string<&no_default_param_encode>()
        .to_string<&no_default_param_decode>()
        .compare<&no_default_param_compare>()
        .build();

static constexpr const char kBytes8TypeName[] = "BYTES8";
static constexpr const char kVarTextTypeName[] = "VARTEXT";

constexpr auto BYTES8 = vsql::make_type<kBytes8TypeName>()
                            .persisted_length(kBytes8Len)
                            .max_decode_buffer_length(kBytes8Len)
                            .from_string<&bytes8_from_string>()
                            .to_string<&bytes8_to_string>()
                            .from_binary<&bytes8_from_binary>()
                            .to_binary<&bytes8_to_binary>()
                            .compare<&bytes8_compare>()
                            .build();

constexpr auto VARTEXT = vsql::make_type<kVarTextTypeName>()
                             .variable_length_type()
                             .max_persisted_length(kVarTextMax)
                             .max_decode_buffer_length(kVarTextMax)
                             .from_string<&vartext_from_string>()
                             .to_string<&vartext_to_string>()
                             .compare<&vartext_compare>()
                             .intrinsic_default_str("-")
                             .build();

using namespace vsql;

VEF_GENERATE_ENTRY_POINTS(
    make_extension()
        // FAULT_BLOB type: behaviour controlled by
        // "OK"/"DECODE_FAIL"/"ENCODE_FAIL" prefix
        .type(FAULT_BLOB)
        .type(NO_DEFAULT_TYPE)
        .type(NO_DEFAULT_PARAM_TYPE)
        .type(PVEC)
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
        // real_double: covers RealArg, RealResult, and .deterministic()
        .func(make_func<&real_double>("real_double")
                  .returns(REAL)
                  .param(REAL)
                  .deterministic(true)
                  .build())
        // answer: covers .no_params() zero-arity function
        .func(make_func<&answer>("answer").returns(INT).no_params().build())
        // Protocol 5 features
        .on_init<&on_init_hook>()
        .on_deinit<&on_deinit_hook>()
        .type(BYTES8)
        .type(VARTEXT)
        .func(make_func<&bin_echo>("bin_echo")
                  .returns(BINARY)
                  .param(BINARY)
                  .max_result_length(64)
                  .build())
        .func(make_func<&str_hex>("str_hex")
                  .returns(STRING)
                  .param(STRING)
                  .build())
        .func(make_func<&bin_to_str>("bin_to_str")
                  .returns(STRING)
                  .param(BINARY)
                  .max_result_length(64)
                  .build())
        .func(make_func<&int_or_null_sum>("int_or_null_sum")
                  .returns(INT)
                  .varargs()
                  .prerun<&int_or_null_sum_prerun>()
                  .build())
        .func(make_func<&str_echo>("str_no_const")
                  .returns(STRING)
                  .param(STRING)
                  .bind_and_check_types<&no_const_bind>()
                  .build())
        .func(make_func<&throws>("throws").returns(INT).no_params().build())
        .func(make_func<&did_init>("did_init").returns(INT).no_params().build())
        .func(make_func<&vartext_len>("vartext_len")
                  .returns(INT)
                  .param(VARTEXT)
                  .build()))
