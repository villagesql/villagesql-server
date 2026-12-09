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

#ifndef UPDATE_BINARY_PRIMARY_TEST_H_
#define UPDATE_BINARY_PRIMARY_TEST_H_

// The update_binary_primary_test series, built by precheck_binary_primary in
// three versions from update_binary_primary_test_1_0.cc, _1_1.cc and _1_2.cc.
// BPTYPE is a 4-byte unsigned integer: its text form is the decimal number and
// its binary form the four stored bytes. The versions set:
//   BPTYPE_BINARY_PRIMARY - whether BPTYPE sets binary_primary.
// Every version keeps all other descriptor fields.

#include <villagesql/vsql.h>

#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string_view>

void bptype_from_string(std::string_view from, vsql::CustomResult out) {
  vsql::Span<unsigned char> buf = out.buffer();
  char text[16];
  if (buf.size() < 4 || from.empty() || from.size() >= sizeof(text)) {
    out.warning("bptype: expected a number");
    return;
  }
  memcpy(text, from.data(), from.size());
  text[from.size()] = '\0';
  char *end = nullptr;
  const unsigned long v = strtoul(text, &end, 10);
  if (*end != '\0' || v > UINT32_MAX) {
    out.warning("bptype: expected a number");
    return;
  }
  const uint32_t u = static_cast<uint32_t>(v);
  memcpy(buf.data(), &u, 4);
  out.set_length(4);
}

void bptype_to_string(vsql::CustomArg in, vsql::StringResult out) {
  auto data = in.value();
  if (data.size() < 4) return;
  uint32_t u;
  memcpy(&u, data.data(), 4);
  char text[16];
  const int n = snprintf(text, sizeof(text), "%u", u);
  out.set(std::string_view(text, static_cast<size_t>(n)));
}

void bptype_from_binary(vsql::Span<const unsigned char> from,
                        vsql::CustomResult out) {
  vsql::Span<unsigned char> buf = out.buffer();
  if (from.size() != 4 || buf.size() < 4) {
    out.warning("bptype: binary form must be 4 bytes");
    return;
  }
  memcpy(buf.data(), from.data(), 4);
  out.set_length(4);
}

void bptype_to_binary(vsql::CustomArg in, vsql::BinaryResult out) {
  auto data = in.value();
  if (data.size() < 4) return;
  out.set({data.data(), 4});
}

int bptype_compare(vsql::CustomArg a, vsql::CustomArg b) {
  auto va = a.value();
  auto vb = b.value();
  if (va.size() < 4 || vb.size() < 4) return 0;
  return memcmp(va.data(), vb.data(), 4);
}

static constexpr const char kTypeName[] = "BPTYPE";

constexpr auto BPTYPE_BASE = vsql::make_type<kTypeName>()
                                 .persisted_length(4)
                                 .max_decode_buffer_length(16)
                                 .intrinsic_default_str("0")
                                 .from_string<&bptype_from_string>()
                                 .from_binary<&bptype_from_binary>()
                                 .to_string<&bptype_to_string>()
                                 .to_binary<&bptype_to_binary>()
                                 .compare<&bptype_compare>();

#if BPTYPE_BINARY_PRIMARY
constexpr auto BPTYPE = BPTYPE_BASE.binary_primary().build();
#else
constexpr auto BPTYPE = BPTYPE_BASE.build();
#endif

using namespace vsql;

VEF_GENERATE_ENTRY_POINTS(make_extension().type(BPTYPE))

#endif  // UPDATE_BINARY_PRIMARY_TEST_H_
