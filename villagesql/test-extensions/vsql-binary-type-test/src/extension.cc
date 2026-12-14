// Copyright (c) 2026 VillageSQL Contributors
//
// This program is free software; you can redistribute it and/or modify
// it under the terms of the GNU General Public License, version 2.0,
// as published by the Free Software Foundation.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU General Public License, version 2.0, for more details.
//
// You should have received a copy of the GNU General Public License
// along with this program; if not, write to the Free Software
// Foundation, Inc., 51 Franklin St, Fifth Floor, Boston, MA 02110-1301  USA

// Test extension: BVECTOR(n), a vector of n float32 whose binary form is its
// primary form (binary_primary), as for MySQL's VECTOR. The dimension n is
// required and goes up to 16383, as for VECTOR.
//
//   text form:   "[f0,f1,...]"
//   binary form: the n little-endian float32, 4n bytes
//   stored:      the n big-endian float32, so that what a client gets
//                tells the binary form from the stored bytes
//
// bvector_l2(a, b) returns the L2 distance between two values of the same
// dimension, so a value can be passed as a function argument, e.g. a
// prepared-statement parameter.

#include <villagesql/vsql.h>

#include <cinttypes>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <map>
#include <string>
#include <string_view>
#include <vector>

namespace {

constexpr int64_t kMaxDim = 16383;
constexpr size_t kFloatBytes = sizeof(float);

// Longest "%g" text of a float ("-1.17549e-38") plus its separator.
constexpr int64_t kMaxElemChars = 13;

struct BVectorParams {
  int64_t dim;

  static BVectorParams parse(const std::map<std::string, std::string> &params) {
    // Params that were never resolved may lack a dimension; 0 makes every
    // function fail cleanly.
    auto it = params.find("dim");
    return BVectorParams{.dim = it == params.end()
                                    ? 0
                                    : strtoll(it->second.c_str(), nullptr, 10)};
  }

  static void to_strings(const BVectorParams &p,
                         std::map<std::string, std::string> &out) {
    out["dim"] = std::to_string(p.dim);
  }
};

float load_float_le(const unsigned char *p) {
  uint32_t u = static_cast<uint32_t>(p[0]) | static_cast<uint32_t>(p[1]) << 8 |
               static_cast<uint32_t>(p[2]) << 16 |
               static_cast<uint32_t>(p[3]) << 24;
  float f;
  memcpy(&f, &u, sizeof(f));
  return f;
}

void store_float_le(unsigned char *p, float f) {
  uint32_t u;
  memcpy(&u, &f, sizeof(u));
  p[0] = static_cast<unsigned char>(u);
  p[1] = static_cast<unsigned char>(u >> 8);
  p[2] = static_cast<unsigned char>(u >> 16);
  p[3] = static_cast<unsigned char>(u >> 24);
}

// The stored form: big-endian.
float load_float_be(const unsigned char *p) {
  const unsigned char le[4] = {p[3], p[2], p[1], p[0]};
  return load_float_le(le);
}

void store_float_be(unsigned char *p, float f) {
  unsigned char le[4];
  store_float_le(le, f);
  p[0] = le[3];
  p[1] = le[2];
  p[2] = le[1];
  p[3] = le[0];
}

// Copy n float32 between the binary form and the stored form, which differ
// only in byte order.
void swap_floats(unsigned char *to, const unsigned char *from, size_t n) {
  for (size_t i = 0; i < n; ++i) {
    for (size_t b = 0; b < 4; ++b) to[i * 4 + b] = from[i * 4 + 3 - b];
  }
}

// The number of floats in a value, or 0 if its length does not fit its type.
// A value whose dimension is known only when it is computed, such as
// BVECTOR::from_binary() of an expression, has no dim parameter; its length
// gives the dimension.
size_t dim_of(const BVectorParams &p, vsql::Span<const unsigned char> data) {
  if (data.size() == 0 || data.size() % kFloatBytes != 0) return 0;
  const size_t n = data.size() / kFloatBytes;
  return p.dim == 0 || static_cast<size_t>(p.dim) == n ? n : 0;
}

}  // namespace

static bool bvector_int_to_params(int64_t value,
                                  std::map<std::string, std::string> &params,
                                  char *error_msg) {
  if (value <= 0 || value > kMaxDim) {
    snprintf(error_msg, VEF_MAX_ERROR_LEN,
             "BVECTOR dimension must be in 1..%" PRId64 ", got %" PRId64,
             kMaxDim, value);
    return true;
  }
  params["dim"] = std::to_string(value);
  return false;
}

static bool bvector_resolve_params(std::map<std::string, std::string> &params,
                                   vsql::ResolvedTypeParams *result,
                                   char *error_msg) {
  auto it = params.find("dim");
  if (it == params.end()) {
    snprintf(error_msg, VEF_MAX_ERROR_LEN, "BVECTOR requires a dimension");
    return true;
  }
  char *end = nullptr;
  const int64_t dim = strtoll(it->second.c_str(), &end, 10);
  if (end == it->second.c_str() || *end != '\0' || dim <= 0 || dim > kMaxDim) {
    snprintf(error_msg, VEF_MAX_ERROR_LEN,
             "BVECTOR dimension must be in 1..%" PRId64 ", got '%s'", kMaxDim,
             it->second.c_str());
    return true;
  }
  result->persisted_length = dim * static_cast<int64_t>(kFloatBytes);
  result->max_decode_buffer_length = dim * kMaxElemChars + 2;
  return false;
}

// With the dimension unknown, as for BVECTOR::from_string(), the number of
// elements sets it.
static void bvector_from_string(vsql::MaybeParams<BVectorParams> &p,
                                std::string_view from, vsql::CustomResult out) {
  // strtod needs a terminated string.
  const std::string text(from);
  const char *s = text.c_str();
  while (*s == ' ') ++s;
  if (*s != '[') {
    out.warning("bvector: expected '['");
    return;
  }
  ++s;
  while (*s == ' ') ++s;
  std::vector<float> values;
  while (*s != ']') {
    if (!values.empty()) {
      if (*s != ',') {
        out.warning("bvector: expected ',' or ']'");
        return;
      }
      ++s;
    }
    char *end = nullptr;
    const double v = strtod(s, &end);
    if (end == s) {
      out.warning("bvector: expected a number");
      return;
    }
    if (values.size() == static_cast<size_t>(kMaxDim)) {
      out.warning("bvector: too many elements");
      return;
    }
    values.push_back(static_cast<float>(v));
    s = end;
    while (*s == ' ') ++s;
  }
  ++s;
  while (*s == ' ') ++s;
  if (*s != '\0') {
    out.warning("bvector: unexpected text after ']'");
    return;
  }
  const size_t count = values.size();
  if (count == 0) {
    out.warning("bvector: no elements");
    return;
  }
  if (p.is_known()) {
    if (count != static_cast<size_t>(p.value().dim)) {
      out.warning("bvector: dimension mismatch");
      return;
    }
  } else {
    p.set(BVectorParams{.dim = static_cast<int64_t>(count)});
  }
  // A length past the buffer makes the server call again with a larger one.
  vsql::Span<unsigned char> buf = out.buffer();
  if (buf.size() >= count * kFloatBytes) {
    for (size_t i = 0; i < count; ++i)
      store_float_be(buf.data() + i * kFloatBytes, values[i]);
  }
  out.set_length(count * kFloatBytes);
}

static void bvector_to_string(vsql::CustomArgWith<BVectorParams> in,
                              vsql::StringResult out) {
  auto data = in.value();
  const size_t dim = dim_of(in.params(), data);
  if (dim == 0) {
    out.error("bvector: value does not match its dimension");
    return;
  }
  std::string text = "[";
  char elem[32];
  for (size_t i = 0; i < dim; ++i) {
    snprintf(elem, sizeof(elem), "%s%g", i == 0 ? "" : ",",
             static_cast<double>(load_float_be(data.data() + i * 4)));
    text += elem;
  }
  text += "]";
  out.set(text);
}

// With the dimension unknown, the length sets it.
static void bvector_from_binary(vsql::MaybeParams<BVectorParams> &p,
                                vsql::Span<const unsigned char> from,
                                vsql::CustomResult out) {
  if (from.size() == 0 || from.size() % kFloatBytes != 0) {
    out.warning("bvector: binary form must be a multiple of 4 bytes");
    return;
  }
  const size_t count = from.size() / kFloatBytes;
  if (count > static_cast<size_t>(kMaxDim)) {
    out.warning("bvector: too many elements");
    return;
  }
  if (p.is_known()) {
    if (count != static_cast<size_t>(p.value().dim)) {
      out.warning("bvector: dimension mismatch");
      return;
    }
  } else {
    p.set(BVectorParams{.dim = static_cast<int64_t>(count)});
  }
  // A length past the buffer makes the server call again with a larger one.
  vsql::Span<unsigned char> buf = out.buffer();
  if (buf.size() >= from.size()) swap_floats(buf.data(), from.data(), count);
  out.set_length(from.size());
}

static void bvector_to_binary(vsql::CustomArgWith<BVectorParams> in,
                              vsql::BinaryResult out) {
  auto data = in.value();
  const size_t dim = dim_of(in.params(), data);
  if (dim == 0) {
    out.error("bvector: value does not match its dimension");
    return;
  }
  // A length past the buffer makes the server call again with a larger one.
  vsql::Span<unsigned char> buf = out.buffer();
  if (buf.size() >= data.size()) swap_floats(buf.data(), data.data(), dim);
  out.set_length(data.size());
}

static int bvector_compare(vsql::CustomArgWith<BVectorParams> a,
                           vsql::CustomArgWith<BVectorParams> b) {
  auto va = a.value();
  auto vb = b.value();
  const size_t n = va.size() < vb.size() ? va.size() : vb.size();
  const int c = memcmp(va.data(), vb.data(), n);
  if (c != 0) return c;
  return va.size() < vb.size() ? -1 : (va.size() > vb.size() ? 1 : 0);
}

// The default value: dim zeros.
static std::string bvector_default(const BVectorParams &p,
                                   char * /*error_msg*/) {
  std::string text = "[";
  for (int64_t i = 0; i < p.dim; ++i) text += i == 0 ? "0" : ",0";
  text += "]";
  return text;
}

static void bvector_l2(vsql::CustomArgWith<BVectorParams> a,
                       vsql::CustomArgWith<BVectorParams> b,
                       vsql::RealResult out) {
  auto va = a.value();
  auto vb = b.value();
  const size_t dim = dim_of(a.params(), va);
  const size_t dim_b = dim_of(b.params(), vb);
  if (dim == 0 || dim_b == 0) {
    out.error("bvector_l2: value does not match its dimension");
    return;
  }
  if (dim != dim_b) {
    out.error("bvector_l2: dimensions differ");
    return;
  }
  double sum = 0;
  for (size_t i = 0; i < dim; ++i) {
    const double d = static_cast<double>(load_float_be(va.data() + i * 4)) -
                     static_cast<double>(load_float_be(vb.data() + i * 4));
    sum += d * d;
  }
  out.set(std::sqrt(sum));
}

static constexpr const char kTypeName[] = "BVECTOR";

constexpr auto BVECTOR =
    vsql::make_type<kTypeName>()
        .persisted_length(-1)
        .max_decode_buffer_length(kMaxElemChars + 2)
        .max_persisted_length(kMaxDim * static_cast<int64_t>(kFloatBytes))
        .params<BVectorParams, &BVectorParams::parse,
                &BVectorParams::to_strings>()
        .int_to_params<&bvector_int_to_params>()
        .resolve_params<&bvector_resolve_params>()
        .from_string<&bvector_from_string>()
        .from_binary<&bvector_from_binary>()
        .to_string<&bvector_to_string>()
        .to_binary<&bvector_to_binary>()
        .compare<&bvector_compare>()
        .intrinsic_default_vdf("bvector_intrinsic_default")
        .binary_primary()
        .build();

static constexpr auto BVECTOR_L2 = vsql::make_func<&bvector_l2>("bvector_l2")
                                       .returns(vsql::REAL)
                                       .param(BVECTOR)
                                       .param(BVECTOR)
                                       .deterministic()
                                       .build();

using namespace vsql;

VEF_GENERATE_ENTRY_POINTS(make_extension()
                              .type(BVECTOR)
                              .func(make_intrinsic_default<&bvector_default>(
                                  "bvector_intrinsic_default"))
                              .func(BVECTOR_L2))
