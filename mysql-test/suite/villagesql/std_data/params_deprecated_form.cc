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

// Test extension: a parameterized type registered with the deprecated
// .params<P, &P::parse, &P::to_strings>().

#include <villagesql/vsql.h>

#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <map>
#include <string>
#include <string_view>

constexpr int64_t kMaxPersisted = 64;

struct DimsParams {
  int64_t dims = 0;

  static DimsParams parse(const std::map<std::string, std::string> &m) {
    auto it = m.find("dims");
    return DimsParams{it == m.end() ? 0
                                    : strtoll(it->second.c_str(), nullptr, 10)};
  }
  static void to_strings(const DimsParams &p,
                         std::map<std::string, std::string> &out) {
    out["dims"] = std::to_string(p.dims);
  }
};

bool dims_resolve_params(const std::map<std::string, std::string> &params,
                         vsql::ResolvedTypeParams *result, char *error_msg) {
  const int64_t dims = DimsParams::parse(params).dims;
  if (dims <= 0 || dims > kMaxPersisted) {
    snprintf(error_msg, VEF_MAX_ERROR_LEN, "'dims' must be 1 to %lld",
             static_cast<long long>(kMaxPersisted));
    return true;
  }
  result->persisted_length = dims;
  result->max_decode_buffer_length = kMaxPersisted;
  return false;
}

// Stores the text's bytes, zero-padded to the column's width.
void dims_from_string(vsql::MaybeParams<DimsParams> &, std::string_view from,
                      vsql::CustomResult out) {
  auto buf = out.buffer();
  memset(buf.data(), 0, buf.size());
  size_t n = from.size() < buf.size() ? from.size() : buf.size();
  memcpy(buf.data(), from.data(), n);
  out.set_length(buf.size());
}

void dims_to_string(vsql::CustomArgWith<DimsParams> in,
                    vsql::StringResult out) {
  auto data = in.value();
  size_t n = strnlen(reinterpret_cast<const char *>(data.data()), data.size());
  out.set(std::string(reinterpret_cast<const char *>(data.data()), n));
}

int dims_compare(vsql::CustomArgWith<DimsParams> a,
                 vsql::CustomArgWith<DimsParams> b) {
  auto va = a.value();
  auto vb = b.value();
  size_t n = std::min(va.size(), vb.size());
  int c = memcmp(va.data(), vb.data(), n);
  if (c != 0) return c;
  return va.size() == vb.size() ? 0 : (va.size() < vb.size() ? -1 : 1);
}

static constexpr const char kDimsName[] = "DEPRECATED_DIMS";

// The deprecated spelling, with its warning switched off.
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wdeprecated-declarations"
constexpr auto DEPRECATED_DIMS =
    vsql::make_type<kDimsName>()
        .persisted_length(-1)
        .max_persisted_length(kMaxPersisted)
        .max_decode_buffer_length(kMaxPersisted)
        .params<DimsParams, &DimsParams::parse, &DimsParams::to_strings>()
        .resolve_params<&dims_resolve_params>()
        .from_string<&dims_from_string>()
        .to_string<&dims_to_string>()
        .compare<&dims_compare>()
        .build();
#pragma GCC diagnostic pop

// Returns the dims that DimsParams::parse read from the column's parameters.
void dims_of(vsql::CustomArgWith<DimsParams> in, vsql::IntResult out) {
  out.set(in.params().dims);
}

using namespace vsql;

VEF_GENERATE_ENTRY_POINTS(make_extension()
                              .type(DEPRECATED_DIMS)
                              .func(make_func<&dims_of>("dims_of")
                                        .returns(INT)
                                        .param(DEPRECATED_DIMS)
                                        .build()))
