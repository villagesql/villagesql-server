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

// Test extension: BVECTOR, a vector of four float32 whose binary form is its
// primary form (binary_primary), as for MySQL's VECTOR.
//
//   text form:   "[f0,f1,f2,f3]"
//   binary form: the four little-endian float32, 16 bytes
//   stored:      the four big-endian float32, so that what a client gets
//                tells the binary form from the stored bytes
//
// bvector_l2(a, b) returns the L2 distance between two values, so a value can
// be passed as a function argument, e.g. a prepared-statement parameter.

#include <villagesql/vsql.h>

#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string_view>

namespace {

constexpr size_t kDim = 4;
constexpr size_t kBytes = kDim * sizeof(float);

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

// Copy four float32 between the binary form and the stored form, which differ
// only in byte order.
void swap_floats(unsigned char *to, const unsigned char *from) {
  for (size_t i = 0; i < kDim; ++i) {
    for (size_t b = 0; b < 4; ++b) to[i * 4 + b] = from[i * 4 + 3 - b];
  }
}

}  // namespace

static void bvector_from_string(std::string_view from, vsql::CustomResult out) {
  vsql::Span<unsigned char> buf = out.buffer();
  if (buf.size() < kBytes) {
    out.error("bvector: buffer too small");
    return;
  }
  // strtod needs a terminated string.
  char text[256];
  if (from.size() >= sizeof(text)) {
    out.warning("bvector: value too long");
    return;
  }
  memcpy(text, from.data(), from.size());
  text[from.size()] = '\0';
  const char *p = text;
  while (*p == ' ') ++p;
  if (*p != '[') {
    out.warning("bvector: expected '['");
    return;
  }
  ++p;
  for (size_t i = 0; i < kDim; ++i) {
    char *end = nullptr;
    const double v = strtod(p, &end);
    if (end == p) {
      out.warning("bvector: expected a number");
      return;
    }
    store_float_be(buf.data() + i * sizeof(float), static_cast<float>(v));
    p = end;
    while (*p == ' ') ++p;
    if (*p != (i + 1 < kDim ? ',' : ']')) {
      out.warning("bvector: expected exactly 4 elements");
      return;
    }
    ++p;
  }
  while (*p == ' ') ++p;
  if (*p != '\0') {
    out.warning("bvector: unexpected text after ']'");
    return;
  }
  out.set_length(kBytes);
}

static void bvector_to_string(vsql::CustomArg in, vsql::StringResult out) {
  auto data = in.value();
  if (data.size() < kBytes) return;
  char text[128];
  int pos = snprintf(text, sizeof(text), "[");
  for (size_t i = 0; i < kDim; ++i) {
    pos += snprintf(text + pos, sizeof(text) - pos, "%s%g", i == 0 ? "" : ",",
                    static_cast<double>(load_float_be(data.data() + i * 4)));
  }
  pos += snprintf(text + pos, sizeof(text) - pos, "]");
  out.set(std::string_view(text, static_cast<size_t>(pos)));
}

static void bvector_from_binary(vsql::Span<const unsigned char> from,
                                vsql::CustomResult out) {
  if (from.size() != kBytes) {
    out.warning("bvector: binary form must be 16 bytes");
    return;
  }
  vsql::Span<unsigned char> buf = out.buffer();
  if (buf.size() < kBytes) {
    out.error("bvector: buffer too small");
    return;
  }
  swap_floats(buf.data(), from.data());
  out.set_length(kBytes);
}

static void bvector_to_binary(vsql::CustomArg in, vsql::BinaryResult out) {
  auto data = in.value();
  if (data.size() < kBytes) return;
  vsql::Span<unsigned char> buf = out.buffer();
  if (buf.size() < kBytes) {
    out.error("bvector: buffer too small");
    return;
  }
  swap_floats(buf.data(), data.data());
  out.set_length(kBytes);
}

static int bvector_compare(vsql::CustomArg a, vsql::CustomArg b) {
  auto va = a.value();
  auto vb = b.value();
  if (va.size() < kBytes || vb.size() < kBytes) return 0;
  return memcmp(va.data(), vb.data(), kBytes);
}

static void bvector_l2(vsql::CustomArg a, vsql::CustomArg b,
                       vsql::RealResult out) {
  auto va = a.value();
  auto vb = b.value();
  if (va.size() < kBytes || vb.size() < kBytes) {
    out.error("bvector_l2: operand too short");
    return;
  }
  double sum = 0;
  for (size_t i = 0; i < kDim; ++i) {
    const double d = static_cast<double>(load_float_be(va.data() + i * 4)) -
                     static_cast<double>(load_float_be(vb.data() + i * 4));
    sum += d * d;
  }
  out.set(std::sqrt(sum));
}

static constexpr const char kTypeName[] = "BVECTOR";

constexpr auto BVECTOR = vsql::make_type<kTypeName>()
                             .persisted_length(kBytes)
                             .max_decode_buffer_length(128)
                             .intrinsic_default_str("[0,0,0,0]")
                             .from_string<&bvector_from_string>()
                             .from_binary<&bvector_from_binary>()
                             .to_string<&bvector_to_string>()
                             .to_binary<&bvector_to_binary>()
                             .compare<&bvector_compare>()
                             .binary_primary()
                             .build();

static constexpr auto BVECTOR_L2 = vsql::make_func<&bvector_l2>("bvector_l2")
                                       .returns(vsql::REAL)
                                       .param(BVECTOR)
                                       .param(BVECTOR)
                                       .deterministic()
                                       .build();

using namespace vsql;

VEF_GENERATE_ENTRY_POINTS(make_extension().type(BVECTOR).func(BVECTOR_L2))
